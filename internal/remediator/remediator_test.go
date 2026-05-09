package remediator

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/manhphugiang/kube-pulse/internal/watcher"
)

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestRemediate_StripChaosAnnotation(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "web-chaos",
			Namespace: "default",
			Annotations: map[string]string{
				"chaos-mesh.org/inject": "network-loss",
				"app":                   "web",
			},
		},
	}
	client := fake.NewSimpleClientset(pod)
	rem := New(client, Options{Cooldown: time.Minute}, testLogger())

	rec := rem.Remediate(context.Background(), watcher.Incident{
		Namespace: "default",
		PodName:   "web-chaos",
		Signal:    watcher.SignalChaosInjected,
	})

	if rec.Status != StatusHealed || rec.Action != ActionStripChaosAnnotation {
		t.Fatalf("expected StatusHealed with strip-chaos-annotation, got %+v", rec)
	}

	updated, err := client.CoreV1().Pods("default").Get(context.Background(), "web-chaos", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("failed to fetch patched pod: %v", err)
	}
	if _, exists := updated.Annotations["chaos-mesh.org/inject"]; exists {
		t.Fatal("expected chaos-mesh.org/inject annotation to be removed")
	}
	if updated.Annotations["app"] != "web" {
		t.Fatalf("expected unrelated annotation to remain, got %+v", updated.Annotations)
	}
	if updated.Annotations["kube-pulse.io/heal-action"] != string(ActionStripChaosAnnotation) {
		t.Fatalf("expected heal-action annotation, got %+v", updated.Annotations)
	}
}

func TestRemediate_DeleteCrashLoopPodAndCooldown(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "api-crash", Namespace: "prod"},
	}
	client := fake.NewSimpleClientset(pod)
	rem := New(client, Options{Cooldown: time.Minute}, testLogger())

	rec1 := rem.Remediate(context.Background(), watcher.Incident{
		Namespace: "prod",
		PodName:   "api-crash",
		Signal:    watcher.SignalCrashLoopBackOff,
	})
	if rec1.Status != StatusHealed || rec1.Action != ActionDeletePod {
		t.Fatalf("expected pod deletion, got %+v", rec1)
	}

	// Second attempt on same pod should be skipped due to cooldown.
	rec2 := rem.Remediate(context.Background(), watcher.Incident{
		Namespace: "prod",
		PodName:   "api-crash",
		Signal:    watcher.SignalCrashLoopBackOff,
	})
	if rec2.Status != StatusSkipped || rec2.Action != ActionCooldownSkipped {
		t.Fatalf("expected cooldown skip on immediate retry, got %+v", rec2)
	}
}

func TestRemediate_DryRunAndManualHeal(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "db-0", Namespace: "default"},
	}
	client := fake.NewSimpleClientset(pod)
	rem := New(client, Options{DryRun: true}, testLogger())

	rec := rem.Remediate(context.Background(), watcher.Incident{
		Namespace: "default",
		PodName:   "db-0",
		Signal:    watcher.SignalOOMKilled,
	})
	if rec.Status != StatusDryRun || !rec.DryRun {
		t.Fatalf("expected dry-run status, got %+v", rec)
	}

	// Pod should still exist in dry-run mode.
	if _, err := client.CoreV1().Pods("default").Get(context.Background(), "db-0", metav1.GetOptions{}); err != nil {
		t.Fatalf("expected pod to remain in dry-run mode, got err: %v", err)
	}

	manual := rem.ManualHeal(context.Background(), "default", "db-0", "operator test")
	if manual.Status != StatusDryRun {
		t.Fatalf("expected manual dry-run status, got %+v", manual)
	}
	if len(rem.RecentHealings(10)) != 2 {
		t.Fatalf("expected 2 healing records, got %d", len(rem.RecentHealings(10)))
	}
}
