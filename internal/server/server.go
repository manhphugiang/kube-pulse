package server

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/manhphugiang/kube-pulse/internal/config"
	"github.com/manhphugiang/kube-pulse/internal/metrics"
	"github.com/manhphugiang/kube-pulse/internal/remediator"
	"github.com/manhphugiang/kube-pulse/internal/watcher"
)

// Dependencies groups the subsystems exposed by the HTTP server.
type Dependencies struct {
	Config     config.Config
	Watcher    *watcher.Watcher
	Remediator *remediator.Remediator
	Metrics    *metrics.Collector
	Logger     *slog.Logger
	StartTime  time.Time
}

// Server serves the Kube-Pulse HTTP API, Prometheus metrics, and status UI.
type Server struct {
	deps Dependencies
	mux  *http.ServeMux
}

// New constructs a Server with all API and metrics routes registered.
func New(deps Dependencies) *Server {
	if deps.Logger == nil {
		deps.Logger = slog.Default()
	}
	if deps.StartTime.IsZero() {
		deps.StartTime = time.Now().UTC()
	}
	s := &Server{
		deps: deps,
		mux:  http.NewServeMux(),
	}
	s.registerRoutes()
	return s
}

// Handler returns the root http.Handler.
func (s *Server) Handler() http.Handler {
	return s.mux
}

func (s *Server) registerRoutes() {
	s.mux.HandleFunc("GET /healthz", s.handleHealthz)
	s.mux.HandleFunc("GET /api/v1/status", s.handleStatus)
	s.mux.HandleFunc("GET /api/v1/events", s.handleEvents)
	s.mux.HandleFunc("POST /api/v1/heal", s.handleManualHeal)
	if s.deps.Metrics != nil {
		s.mux.Handle("GET /metrics", s.deps.Metrics.Handler())
	}
	s.mux.Handle("GET /", uiHandler())
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"status":         "ok",
		"uptime_seconds": int64(time.Since(s.deps.StartTime).Seconds()),
	})
}

func (s *Server) handleStatus(w http.ResponseWriter, _ *http.Request) {
	var stats map[remediator.Status]int
	var healCount int
	if s.deps.Remediator != nil {
		stats = s.deps.Remediator.Stats()
		healCount = len(s.deps.Remediator.RecentHealings(200))
	}
	var incCount int
	if s.deps.Watcher != nil {
		incCount = len(s.deps.Watcher.RecentIncidents(200))
	}

	ns := s.deps.Config.Namespace
	if ns == "" {
		ns = "all"
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"service":           "kube-pulse",
		"namespace":         ns,
		"dry_run":           s.deps.Config.DryRun,
		"heal_cooldown":     s.deps.Config.HealCooldown.String(),
		"restart_threshold": s.deps.Config.RestartThreshold,
		"uptime_seconds":    int64(time.Since(s.deps.StartTime).Seconds()),
		"incidents_tracked": incCount,
		"healings_tracked":  healCount,
		"healing_stats":     stats,
	})
}

func (s *Server) handleEvents(w http.ResponseWriter, r *http.Request) {
	limit := 50
	if raw := r.URL.Query().Get("limit"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= 200 {
			limit = n
		}
	}

	var incidents []watcher.Incident
	if s.deps.Watcher != nil {
		incidents = s.deps.Watcher.RecentIncidents(limit)
	}
	var healings []remediator.HealingRecord
	if s.deps.Remediator != nil {
		healings = s.deps.Remediator.RecentHealings(limit)
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"incidents": incidents,
		"healings":  healings,
	})
}

type manualHealRequest struct {
	Namespace string `json:"namespace"`
	PodName   string `json:"pod_name"`
	Reason    string `json:"reason"`
}

func (s *Server) handleManualHeal(w http.ResponseWriter, r *http.Request) {
	if s.deps.Remediator == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "remediator unavailable"})
		return
	}

	var req manualHealRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON payload"})
		return
	}
	if req.PodName == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "pod_name is required"})
		return
	}

	rec := s.deps.Remediator.ManualHeal(r.Context(), req.Namespace, req.PodName, req.Reason)
	if s.deps.Metrics != nil {
		s.deps.Metrics.ObserveHealing(rec)
	}
	writeJSON(w, http.StatusOK, rec)
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}
