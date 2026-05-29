package server_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/manhphugiang/kube-pulse/internal/config"
	"github.com/manhphugiang/kube-pulse/internal/metrics"
	"github.com/manhphugiang/kube-pulse/internal/remediator"
	"github.com/manhphugiang/kube-pulse/internal/server"
	"github.com/manhphugiang/kube-pulse/internal/watcher"
)

func TestEndToEnd_WatcherRemediatorMetricsHTTP(t *testing.T) {
	chaosPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "checkout-chaos",
			Namespace:   "shop",
			Annotations: map[string]string{"chaos-mesh.org/inject": "pod-failure"},
		},
	}
	crashPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "worker-crash",
			Namespace: "shop",
		},
		Status: corev1.PodStatus{
			ContainerStatuses: []corev1.ContainerStatus{
				{
					Name:         "worker",
					RestartCount: 5,
					State: corev1.ContainerState{
						Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"},
					},
				},
			},
		},
	}

	client := fake.NewSimpleClientset(chaosPod, crashPod)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := config.Default()
	cfg.Namespace = "shop"

	col := metrics.New()
	rem := remediator.New(client, remediator.Options{
		Cooldown:         time.Minute,
		ChaosAnnotations: cfg.ChaosAnnotations,
	}, log)
	rem.SetResultHook(col.ObserveHealing)

	w := watcher.New(client, watcher.Options{
		Namespace:        cfg.Namespace,
		ResyncPeriod:     time.Second,
		RestartThreshold: cfg.RestartThreshold,
		ChaosAnnotations: cfg.ChaosAnnotations,
	}, log, func(ctx context.Context, inc watcher.Incident) {
		col.ObserveIncident(inc)
		rem.Remediate(ctx, inc)
	})

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if err := w.Run(ctx); err != nil {
		t.Fatalf("watcher.Run failed: %v", err)
	}

	srv := server.New(server.Dependencies{
		Config:     cfg,
		Watcher:    w,
		Remediator: rem,
		Metrics:    col,
		Logger:     log,
	})

	// Verify /api/v1/status reflects tracked incidents and healings.
	statusReq := httptest.NewRequest(http.MethodGet, "/api/v1/status", nil)
	statusRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(statusRec, statusReq)
	if statusRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /api/v1/status, got %d", statusRec.Code)
	}
	var statusPayload map[string]any
	if err := json.Unmarshal(statusRec.Body.Bytes(), &statusPayload); err != nil {
		t.Fatalf("invalid status JSON: %v", err)
	}
	if statusPayload["incidents_tracked"].(float64) < 2 {
		t.Fatalf("expected >= 2 incidents tracked, got %v", statusPayload["incidents_tracked"])
	}

	// Verify /metrics exposes Prometheus counters.
	mReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	mRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(mRec, mReq)
	if mRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /metrics, got %d", mRec.Code)
	}
	mBody := mRec.Body.String()
	if !strings.Contains(mBody, `kube_pulse_incidents_total{namespace="shop",signal="ChaosInjected"}`) {
		t.Fatalf("expected ChaosInjected metric in /metrics output:\n%s", mBody)
	}
	if !strings.Contains(mBody, `kube_pulse_healings_total{action="delete-pod",namespace="shop",status="healed"}`) {
		t.Fatalf("expected delete-pod healed metric in /metrics output:\n%s", mBody)
	}
}
