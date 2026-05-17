package server

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/manhphugiang/kube-pulse/internal/config"
	"github.com/manhphugiang/kube-pulse/internal/metrics"
	"github.com/manhphugiang/kube-pulse/internal/remediator"
	"github.com/manhphugiang/kube-pulse/internal/watcher"
)

func newTestServer(t *testing.T) *Server {
	t.Helper()
	client := fake.NewSimpleClientset(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "api-0", Namespace: "default"},
	})
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := config.Default()
	w := watcher.New(client, watcher.Options{}, log, nil)
	r := remediator.New(client, remediator.Options{DryRun: false}, log)
	m := metrics.New()

	return New(Dependencies{
		Config:     cfg,
		Watcher:    w,
		Remediator: r,
		Metrics:    m,
		Logger:     log,
		StartTime:  time.Now().Add(-10 * time.Second),
	})
}

func TestHealthzAndStatus(t *testing.T) {
	srv := newTestServer(t)

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for /healthz, got %d", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/api/v1/status", nil)
	rec = httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for /api/v1/status, got %d", rec.Code)
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("invalid status JSON: %v", err)
	}
	if body["service"] != "kube-pulse" || body["namespace"] != "all" {
		t.Fatalf("unexpected status payload: %+v", body)
	}
}

func TestManualHealAndEvents(t *testing.T) {
	srv := newTestServer(t)

	// Missing pod_name returns 400.
	badReq := httptest.NewRequest(http.MethodPost, "/api/v1/heal", bytes.NewBufferString(`{"namespace":"default"}`))
	badRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(badRec, badReq)
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for missing pod_name, got %d", badRec.Code)
	}

	// Valid manual heal returns 200 and updates events & metrics.
	healReq := httptest.NewRequest(http.MethodPost, "/api/v1/heal", bytes.NewBufferString(`{"namespace":"default","pod_name":"api-0","reason":"test"}`))
	healRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(healRec, healReq)
	if healRec.Code != http.StatusOK {
		t.Fatalf("expected 200 for /api/v1/heal, got %d: %s", healRec.Code, healRec.Body.String())
	}

	evReq := httptest.NewRequest(http.MethodGet, "/api/v1/events?limit=5", nil)
	evRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(evRec, evReq)
	if evRec.Code != http.StatusOK {
		t.Fatalf("expected 200 for /api/v1/events, got %d", evRec.Code)
	}
	var evBody struct {
		Healings []remediator.HealingRecord `json:"healings"`
	}
	if err := json.Unmarshal(evRec.Body.Bytes(), &evBody); err != nil {
		t.Fatalf("invalid events JSON: %v", err)
	}
	if len(evBody.Healings) != 1 || evBody.Healings[0].PodName != "api-0" {
		t.Fatalf("expected 1 healing for api-0, got %+v", evBody.Healings)
	}

	mReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	mRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(mRec, mReq)
	if mRec.Code != http.StatusOK {
		t.Fatalf("expected 200 for /metrics, got %d", mRec.Code)
	}

	uiReq := httptest.NewRequest(http.MethodGet, "/", nil)
	uiRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(uiRec, uiReq)
	if uiRec.Code != http.StatusOK || !bytes.Contains(uiRec.Body.Bytes(), []byte("Kube-Pulse")) {
		t.Fatalf("expected 200 HTML dashboard for /, got %d", uiRec.Code)
	}
}
