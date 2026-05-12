package metrics

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/manhphugiang/kube-pulse/internal/remediator"
	"github.com/manhphugiang/kube-pulse/internal/watcher"
)

// Collector holds Prometheus metrics for Kube-Pulse.
type Collector struct {
	registry            *prometheus.Registry
	incidentsTotal      *prometheus.CounterVec
	healingsTotal       *prometheus.CounterVec
	remediationDuration *prometheus.HistogramVec
	up                  prometheus.Gauge
}

// New creates a Collector with an isolated Prometheus registry.
func New() *Collector {
	reg := prometheus.NewRegistry()

	incidents := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "kube_pulse_incidents_total",
		Help: "Total number of cluster incidents detected by the watcher.",
	}, []string{"signal", "namespace"})

	healings := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "kube_pulse_healings_total",
		Help: "Total number of remediation attempts executed by the remediator.",
	}, []string{"action", "status", "namespace"})

	duration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "kube_pulse_remediation_duration_seconds",
		Help:    "Duration of remediation executions in seconds.",
		Buckets: prometheus.DefBuckets,
	}, []string{"action"})

	up := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "kube_pulse_up",
		Help: "Indicates whether the Kube-Pulse bot is running (1 = up).",
	})
	up.Set(1)

	reg.MustRegister(incidents, healings, duration, up)

	return &Collector{
		registry:            reg,
		incidentsTotal:      incidents,
		healingsTotal:       healings,
		remediationDuration: duration,
		up:                  up,
	}
}

// ObserveIncident increments the incident counter for the detected signal.
func (c *Collector) ObserveIncident(inc watcher.Incident) {
	ns := inc.Namespace
	if ns == "" {
		ns = "cluster"
	}
	c.incidentsTotal.WithLabelValues(string(inc.Signal), ns).Inc()
}

// ObserveHealing records the outcome and latency of a remediation attempt.
func (c *Collector) ObserveHealing(rec remediator.HealingRecord) {
	ns := rec.Namespace
	if ns == "" {
		ns = "cluster"
	}
	c.healingsTotal.WithLabelValues(string(rec.Action), string(rec.Status), ns).Inc()
	c.remediationDuration.WithLabelValues(string(rec.Action)).Observe(float64(rec.DurationMs) / 1000.0)
}

// Handler returns an http.Handler serving Prometheus metrics.
func (c *Collector) Handler() http.Handler {
	return promhttp.HandlerFor(c.registry, promhttp.HandlerOpts{})
}
