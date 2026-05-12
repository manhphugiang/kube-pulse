package metrics

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/manhphugiang/kube-pulse/internal/remediator"
	"github.com/manhphugiang/kube-pulse/internal/watcher"
)

func TestCollector(t *testing.T) {
	c := New()
	c.ObserveIncident(watcher.Incident{
		Namespace: "prod",
		PodName:   "api-0",
		Signal:    watcher.SignalChaosInjected,
	})
	c.ObserveHealing(remediator.HealingRecord{
		Namespace:  "prod",
		PodName:    "api-0",
		Action:     remediator.ActionStripChaosAnnotation,
		Status:     remediator.StatusHealed,
		DurationMs: 25,
	})

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	c.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		`kube_pulse_up 1`,
		`kube_pulse_incidents_total{namespace="prod",signal="ChaosInjected"} 1`,
		`kube_pulse_healings_total{action="strip-chaos-annotation",namespace="prod",status="healed"} 1`,
		`kube_pulse_remediation_duration_seconds_count{action="strip-chaos-annotation"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("expected metrics output to contain %q\ngot:\n%s", want, body)
		}
	}
}
