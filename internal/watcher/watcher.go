package watcher

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
)

// Signal classifies the type of cluster anomaly or chaos condition detected.
type Signal string

const (
	SignalCrashLoopBackOff Signal = "CrashLoopBackOff"
	SignalOOMKilled        Signal = "OOMKilled"
	SignalHighRestartCount Signal = "HighRestartCount"
	SignalChaosInjected    Signal = "ChaosInjected"
	SignalPodEvicted       Signal = "PodEvicted"
	SignalNodePressure     Signal = "NodePressure"
)

// Incident represents an observed pod or cluster event that may require remediation.
type Incident struct {
	ID               string            `json:"id"`
	Timestamp        time.Time         `json:"timestamp"`
	Namespace        string            `json:"namespace"`
	PodName          string            `json:"pod_name"`
	NodeName         string            `json:"node_name,omitempty"`
	Signal           Signal            `json:"signal"`
	Reason           string            `json:"reason"`
	Message          string            `json:"message"`
	RestartCount     int32             `json:"restart_count,omitempty"`
	ChaosAnnotations map[string]string `json:"chaos_annotations,omitempty"`
}

// Handler is invoked whenever the watcher detects an Incident.
type Handler func(ctx context.Context, inc Incident)

// Options configures the Watcher behavior.
type Options struct {
	Namespace        string
	ResyncPeriod     time.Duration
	RestartThreshold int32
	ChaosAnnotations []string
}

// Watcher monitors Kubernetes Pods and Events using client-go informers.
type Watcher struct {
	client  kubernetes.Interface
	opts    Options
	log     *slog.Logger
	handler Handler

	mu        sync.RWMutex
	incidents []Incident
	maxKeep   int
}

// New creates a new Watcher backed by the given kubernetes.Interface.
func New(client kubernetes.Interface, opts Options, log *slog.Logger, handler Handler) *Watcher {
	if opts.ResyncPeriod <= 0 {
		opts.ResyncPeriod = 30 * time.Second
	}
	if opts.RestartThreshold <= 0 {
		opts.RestartThreshold = 3
	}
	if log == nil {
		log = slog.Default()
	}
	return &Watcher{
		client:  client,
		opts:    opts,
		log:     log,
		handler: handler,
		maxKeep: 200,
	}
}

// Run starts the Pod and Event informers and blocks until ctx is cancelled.
func (w *Watcher) Run(ctx context.Context) error {
	var factoryOpts []informers.SharedInformerOption
	if w.opts.Namespace != "" {
		factoryOpts = append(factoryOpts, informers.WithNamespace(w.opts.Namespace))
	}
	factory := informers.NewSharedInformerFactoryWithOptions(w.client, w.opts.ResyncPeriod, factoryOpts...)

	podInformer := factory.Core().V1().Pods().Informer()
	eventInformer := factory.Core().V1().Events().Informer()

	_, err := podInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			if pod, ok := obj.(*corev1.Pod); ok {
				w.handlePod(ctx, pod)
			}
		},
		UpdateFunc: func(_, newObj any) {
			if pod, ok := newObj.(*corev1.Pod); ok {
				w.handlePod(ctx, pod)
			}
		},
	})
	if err != nil {
		return fmt.Errorf("register pod handler: %w", err)
	}

	_, err = eventInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			if ev, ok := obj.(*corev1.Event); ok {
				w.handleEvent(ctx, ev)
			}
		},
	})
	if err != nil {
		return fmt.Errorf("register event handler: %w", err)
	}

	w.log.Info("starting kubernetes pod and event informers", "namespace", w.opts.Namespace)
	factory.Start(ctx.Done())

	if !cache.WaitForCacheSync(ctx.Done(), podInformer.HasSynced, eventInformer.HasSynced) {
		return fmt.Errorf("failed to sync informer caches before context cancellation")
	}

	<-ctx.Done()
	return nil
}

// RecentIncidents returns a copy of the most recent detected incidents, newest first.
func (w *Watcher) RecentIncidents(limit int) []Incident {
	w.mu.RLock()
	defer w.mu.RUnlock()

	if limit <= 0 || limit > len(w.incidents) {
		limit = len(w.incidents)
	}
	out := make([]Incident, limit)
	for i := 0; i < limit; i++ {
		out[i] = w.incidents[len(w.incidents)-1-i]
	}
	return out
}

func (w *Watcher) record(ctx context.Context, inc Incident) {
	w.mu.Lock()
	w.incidents = append(w.incidents, inc)
	if len(w.incidents) > w.maxKeep {
		w.incidents = w.incidents[len(w.incidents)-w.maxKeep:]
	}
	w.mu.Unlock()

	w.log.Warn("cluster incident detected",
		"signal", inc.Signal,
		"namespace", inc.Namespace,
		"pod", inc.PodName,
		"reason", inc.Reason,
		"restarts", inc.RestartCount,
	)

	if w.handler != nil {
		w.handler(ctx, inc)
	}
}

func (w *Watcher) handlePod(ctx context.Context, pod *corev1.Pod) {
	if inc := w.InspectPod(pod); inc != nil {
		w.record(ctx, *inc)
	}
}

func (w *Watcher) handleEvent(ctx context.Context, ev *corev1.Event) {
	if inc := w.InspectEvent(ev); inc != nil {
		w.record(ctx, *inc)
	}
}

// InspectPod inspects a Pod for Chaos Mesh annotations, eviction, CrashLoopBackOff,
// OOMKilled, or excessive container restarts.
func (w *Watcher) InspectPod(pod *corev1.Pod) *Incident {
	if pod == nil {
		return nil
	}

	// Check Chaos Mesh or custom chaos annotations first.
	chaosFound := make(map[string]string)
	for _, key := range w.opts.ChaosAnnotations {
		if val, ok := pod.Annotations[key]; ok {
			chaosFound[key] = val
		}
	}
	if len(chaosFound) > 0 {
		return &Incident{
			ID:               fmt.Sprintf("pod-%s-%s-chaos-%d", pod.Namespace, pod.Name, time.Now().UnixNano()),
			Timestamp:        time.Now().UTC(),
			Namespace:        pod.Namespace,
			PodName:          pod.Name,
			NodeName:         pod.Spec.NodeName,
			Signal:           SignalChaosInjected,
			Reason:           "ChaosMeshAnnotation",
			Message:          "Pod carries active chaos injection annotation",
			ChaosAnnotations: chaosFound,
		}
	}

	if pod.Status.Phase == corev1.PodFailed && strings.EqualFold(pod.Status.Reason, "Evicted") {
		return &Incident{
			ID:        fmt.Sprintf("pod-%s-%s-evicted-%d", pod.Namespace, pod.Name, time.Now().UnixNano()),
			Timestamp: time.Now().UTC(),
			Namespace: pod.Namespace,
			PodName:   pod.Name,
			NodeName:  pod.Spec.NodeName,
			Signal:    SignalPodEvicted,
			Reason:    pod.Status.Reason,
			Message:   pod.Status.Message,
		}
	}

	for _, cs := range pod.Status.ContainerStatuses {
		if cs.State.Waiting != nil && cs.State.Waiting.Reason == "CrashLoopBackOff" {
			return &Incident{
				ID:           fmt.Sprintf("pod-%s-%s-crashloop-%d", pod.Namespace, pod.Name, time.Now().UnixNano()),
				Timestamp:    time.Now().UTC(),
				Namespace:    pod.Namespace,
				PodName:      pod.Name,
				NodeName:     pod.Spec.NodeName,
				Signal:       SignalCrashLoopBackOff,
				Reason:       "CrashLoopBackOff",
				Message:      cs.State.Waiting.Message,
				RestartCount: cs.RestartCount,
			}
		}
		if cs.LastTerminationState.Terminated != nil && cs.LastTerminationState.Terminated.Reason == "OOMKilled" {
			return &Incident{
				ID:           fmt.Sprintf("pod-%s-%s-oom-%d", pod.Namespace, pod.Name, time.Now().UnixNano()),
				Timestamp:    time.Now().UTC(),
				Namespace:    pod.Namespace,
				PodName:      pod.Name,
				NodeName:     pod.Spec.NodeName,
				Signal:       SignalOOMKilled,
				Reason:       "OOMKilled",
				Message:      fmt.Sprintf("container %s was OOMKilled", cs.Name),
				RestartCount: cs.RestartCount,
			}
		}
		if cs.RestartCount >= w.opts.RestartThreshold {
			return &Incident{
				ID:           fmt.Sprintf("pod-%s-%s-restarts-%d", pod.Namespace, pod.Name, time.Now().UnixNano()),
				Timestamp:    time.Now().UTC(),
				Namespace:    pod.Namespace,
				PodName:      pod.Name,
				NodeName:     pod.Spec.NodeName,
				Signal:       SignalHighRestartCount,
				Reason:       "HighRestartCount",
				Message:      fmt.Sprintf("container %s reached %d restarts", cs.Name, cs.RestartCount),
				RestartCount: cs.RestartCount,
			}
		}
	}

	return nil
}

// InspectEvent inspects a Kubernetes Event for eviction, OOM, or Chaos Mesh signals.
func (w *Watcher) InspectEvent(ev *corev1.Event) *Incident {
	if ev == nil {
		return nil
	}
	reason := strings.ToLower(ev.Reason)
	msg := strings.ToLower(ev.Message)

	var sig Signal
	switch {
	case strings.Contains(reason, "evicted"):
		sig = SignalPodEvicted
	case strings.Contains(reason, "oom") || strings.Contains(msg, "oomkilled"):
		sig = SignalOOMKilled
	case strings.Contains(reason, "chaos") || strings.Contains(msg, "chaos-mesh"):
		sig = SignalChaosInjected
	case strings.Contains(reason, "pressure") || strings.Contains(reason, "diskpressure") || strings.Contains(reason, "memorypressure"):
		sig = SignalNodePressure
	default:
		return nil
	}

	return &Incident{
		ID:        fmt.Sprintf("ev-%s-%s-%d", ev.Namespace, ev.InvolvedObject.Name, time.Now().UnixNano()),
		Timestamp: time.Now().UTC(),
		Namespace: ev.Namespace,
		PodName:   ev.InvolvedObject.Name,
		Signal:    sig,
		Reason:    ev.Reason,
		Message:   ev.Message,
	}
}
