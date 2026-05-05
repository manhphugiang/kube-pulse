package watcher

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestInspectPod(t *testing.T) {
	w := New(fake.NewSimpleClientset(), Options{
		RestartThreshold: 3,
		ChaosAnnotations: []string{"chaos-mesh.org/inject"},
	}, testLogger(), nil)

	t.Run("healthy pod returns nil", func(t *testing.T) {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "web-0", Namespace: "default"},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning},
		}
		if inc := w.InspectPod(pod); inc != nil {
			t.Fatalf("expected nil incident for healthy pod, got %+v", inc)
		}
	})

	t.Run("chaos annotation detected", func(t *testing.T) {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "payments-1",
				Namespace:   "prod",
				Annotations: map[string]string{"chaos-mesh.org/inject": "network-delay"},
			},
		}
		inc := w.InspectPod(pod)
		if inc == nil || inc.Signal != SignalChaosInjected {
			t.Fatalf("expected SignalChaosInjected, got %+v", inc)
		}
	})

	t.Run("crashloopbackoff detected", func(t *testing.T) {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "api-2", Namespace: "default"},
			Status: corev1.PodStatus{
				ContainerStatuses: []corev1.ContainerStatus{
					{
						Name:         "api",
						RestartCount: 4,
						State: corev1.ContainerState{
							Waiting: &corev1.ContainerStateWaiting{
								Reason:  "CrashLoopBackOff",
								Message: "back-off 40s restarting failed container",
							},
						},
					},
				},
			},
		}
		inc := w.InspectPod(pod)
		if inc == nil || inc.Signal != SignalCrashLoopBackOff || inc.RestartCount != 4 {
			t.Fatalf("expected SignalCrashLoopBackOff with 4 restarts, got %+v", inc)
		}
	})

	t.Run("oomkilled detected", func(t *testing.T) {
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "worker-3", Namespace: "jobs"},
			Status: corev1.PodStatus{
				ContainerStatuses: []corev1.ContainerStatus{
					{
						Name:         "worker",
						RestartCount: 1,
						LastTerminationState: corev1.ContainerState{
							Terminated: &corev1.ContainerStateTerminated{Reason: "OOMKilled"},
						},
					},
				},
			},
		}
		inc := w.InspectPod(pod)
		if inc == nil || inc.Signal != SignalOOMKilled {
			t.Fatalf("expected SignalOOMKilled, got %+v", inc)
		}
	})
}

func TestInspectEvent(t *testing.T) {
	w := New(fake.NewSimpleClientset(), Options{}, testLogger(), nil)

	ev := &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Name: "ev-1", Namespace: "default"},
		InvolvedObject: corev1.ObjectReference{Name: "cache-0"},
		Reason:         "ChaosInjected",
		Message:        "chaos-mesh pod-kill triggered",
	}
	inc := w.InspectEvent(ev)
	if inc == nil || inc.Signal != SignalChaosInjected || inc.PodName != "cache-0" {
		t.Fatalf("expected ChaosInjected event incident, got %+v", inc)
	}

	normal := &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Name: "ev-2", Namespace: "default"},
		InvolvedObject: corev1.ObjectReference{Name: "cache-0"},
		Reason:         "Scheduled",
		Message:        "Successfully assigned default/cache-0",
	}
	if inc := w.InspectEvent(normal); inc != nil {
		t.Fatalf("expected nil for normal Scheduled event, got %+v", inc)
	}
}

func TestWatcherRun_WithFakeClient(t *testing.T) {
	client := fake.NewSimpleClientset(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "broken-pod",
			Namespace:   "default",
			Annotations: map[string]string{"chaos-mesh.org/inject": "pod-failure"},
		},
	})

	var mu sync.Mutex
	var got []Incident

	w := New(client, Options{
		Namespace:        "default",
		ResyncPeriod:     time.Second,
		ChaosAnnotations: []string{"chaos-mesh.org/inject"},
	}, testLogger(), func(_ context.Context, inc Incident) {
		mu.Lock()
		got = append(got, inc)
		mu.Unlock()
	})

	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()

	if err := w.Run(ctx); err != nil {
		t.Fatalf("Watcher.Run returned error: %v", err)
	}

	mu.Lock()
	count := len(got)
	mu.Unlock()

	if count == 0 {
		t.Fatal("expected at least 1 incident from fake client informer")
	}
	if len(w.RecentIncidents(10)) == 0 {
		t.Fatal("expected RecentIncidents to be populated")
	}
}
