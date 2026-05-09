package remediator

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"

	"github.com/manhphugiang/kube-pulse/internal/watcher"
)

// Action describes the remediation strategy applied to an incident.
type Action string

const (
	ActionStripChaosAnnotation Action = "strip-chaos-annotation"
	ActionDeletePod            Action = "delete-pod"
	ActionAlertOnly            Action = "alert-only"
	ActionCooldownSkipped      Action = "cooldown-skipped"
)

// Status indicates the outcome of a remediation attempt.
type Status string

const (
	StatusHealed  Status = "healed"
	StatusDryRun  Status = "dry-run"
	StatusSkipped Status = "skipped"
	StatusFailed  Status = "failed"
)

// HealingRecord captures the result of a single remediation execution.
type HealingRecord struct {
	ID         string         `json:"id"`
	Timestamp  time.Time      `json:"timestamp"`
	Namespace  string         `json:"namespace"`
	PodName    string         `json:"pod_name"`
	Signal     watcher.Signal `json:"signal"`
	Action     Action         `json:"action"`
	Status     Status         `json:"status"`
	DryRun     bool           `json:"dry_run"`
	DurationMs int64          `json:"duration_ms"`
	Message    string         `json:"message"`
	Error      string         `json:"error,omitempty"`
}

// Options configures the Remediator.
type Options struct {
	DryRun           bool
	Cooldown         time.Duration
	ChaosAnnotations []string
}

// Remediator executes self-healing actions against Kubernetes pods.
type Remediator struct {
	client kubernetes.Interface
	opts   Options
	log    *slog.Logger

	mu       sync.RWMutex
	lastHeal map[string]time.Time
	history  []HealingRecord
	maxKeep  int
	onResult func(HealingRecord)
}

// New creates a new Remediator.
func New(client kubernetes.Interface, opts Options, log *slog.Logger) *Remediator {
	if opts.Cooldown <= 0 {
		opts.Cooldown = 30 * time.Second
	}
	if len(opts.ChaosAnnotations) == 0 {
		opts.ChaosAnnotations = []string{
			"chaos-mesh.org/inject",
			"experiment.chaos-mesh.org/pause",
		}
	}
	if log == nil {
		log = slog.Default()
	}
	return &Remediator{
		client:   client,
		opts:     opts,
		log:      log,
		lastHeal: make(map[string]time.Time),
		maxKeep:  200,
	}
}

// SetResultHook registers an optional callback invoked after each remediation attempt.
func (r *Remediator) SetResultHook(fn func(HealingRecord)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.onResult = fn
}

// Remediate evaluates an Incident and applies the appropriate self-healing action.
func (r *Remediator) Remediate(ctx context.Context, inc watcher.Incident) HealingRecord {
	start := time.Now()
	key := inc.Namespace + "/" + inc.PodName

	if r.inCooldown(key, start) {
		rec := HealingRecord{
			ID:        fmt.Sprintf("heal-%d", start.UnixNano()),
			Timestamp: start.UTC(),
			Namespace: inc.Namespace,
			PodName:   inc.PodName,
			Signal:    inc.Signal,
			Action:    ActionCooldownSkipped,
			Status:    StatusSkipped,
			DryRun:    r.opts.DryRun,
			Message:   fmt.Sprintf("pod %s is within %s heal cooldown", key, r.opts.Cooldown),
		}
		r.record(rec)
		return rec
	}

	action := r.chooseAction(inc.Signal)
	rec := HealingRecord{
		ID:        fmt.Sprintf("heal-%d", start.UnixNano()),
		Timestamp: start.UTC(),
		Namespace: inc.Namespace,
		PodName:   inc.PodName,
		Signal:    inc.Signal,
		Action:    action,
		DryRun:    r.opts.DryRun,
	}

	if action == ActionAlertOnly {
		rec.Status = StatusSkipped
		rec.Message = "advisory signal recorded; no pod mutation performed"
		rec.DurationMs = time.Since(start).Milliseconds()
		r.record(rec)
		return rec
	}

	if r.opts.DryRun {
		rec.Status = StatusDryRun
		rec.Message = fmt.Sprintf("dry-run: would execute %s on %s", action, key)
		rec.DurationMs = time.Since(start).Milliseconds()
		r.markHealed(key, start)
		r.record(rec)
		return rec
	}

	var err error
	switch action {
	case ActionStripChaosAnnotation:
		err = r.stripChaosAnnotations(ctx, inc.Namespace, inc.PodName)
		rec.Message = "stripped Chaos Mesh annotations and stamped heal metadata"
	case ActionDeletePod:
		err = r.client.CoreV1().Pods(inc.Namespace).Delete(ctx, inc.PodName, metav1.DeleteOptions{})
		rec.Message = "deleted unhealthy pod to trigger controller recreation"
	}

	rec.DurationMs = time.Since(start).Milliseconds()
	if err != nil {
		rec.Status = StatusFailed
		rec.Error = err.Error()
		r.log.Error("remediation failed",
			"pod", key,
			"signal", inc.Signal,
			"action", action,
			"error", err,
		)
	} else {
		rec.Status = StatusHealed
		r.markHealed(key, start)
		r.log.Info("remediation succeeded",
			"pod", key,
			"signal", inc.Signal,
			"action", action,
			"duration_ms", rec.DurationMs,
		)
	}

	r.record(rec)
	return rec
}

// ManualHeal triggers an explicit pod remediation bypassing cooldown.
func (r *Remediator) ManualHeal(ctx context.Context, namespace, podName, reason string) HealingRecord {
	if namespace == "" {
		namespace = "default"
	}
	if reason == "" {
		reason = "manual API trigger"
	}
	start := time.Now()
	rec := HealingRecord{
		ID:        fmt.Sprintf("manual-%d", start.UnixNano()),
		Timestamp: start.UTC(),
		Namespace: namespace,
		PodName:   podName,
		Signal:    watcher.Signal("ManualTrigger"),
		Action:    ActionDeletePod,
		DryRun:    r.opts.DryRun,
	}

	if r.opts.DryRun {
		rec.Status = StatusDryRun
		rec.Message = fmt.Sprintf("dry-run: manual heal requested (%s)", reason)
		rec.DurationMs = time.Since(start).Milliseconds()
		r.record(rec)
		return rec
	}

	err := r.client.CoreV1().Pods(namespace).Delete(ctx, podName, metav1.DeleteOptions{})
	rec.DurationMs = time.Since(start).Milliseconds()
	if err != nil {
		rec.Status = StatusFailed
		rec.Error = err.Error()
		rec.Message = fmt.Sprintf("manual heal failed (%s)", reason)
	} else {
		rec.Status = StatusHealed
		rec.Message = fmt.Sprintf("manual heal deleted pod (%s)", reason)
		r.markHealed(namespace+"/"+podName, start)
	}
	r.record(rec)
	return rec
}

// RecentHealings returns the most recent remediation records, newest first.
func (r *Remediator) RecentHealings(limit int) []HealingRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()

	if limit <= 0 || limit > len(r.history) {
		limit = len(r.history)
	}
	out := make([]HealingRecord, limit)
	for i := 0; i < limit; i++ {
		out[i] = r.history[len(r.history)-1-i]
	}
	return out
}

// Stats returns aggregate counts of healing outcomes.
func (r *Remediator) Stats() map[Status]int {
	r.mu.RLock()
	defer r.mu.RUnlock()

	counts := map[Status]int{
		StatusHealed:  0,
		StatusDryRun:  0,
		StatusSkipped: 0,
		StatusFailed:  0,
	}
	for _, rec := range r.history {
		counts[rec.Status]++
	}
	return counts
}

func (r *Remediator) chooseAction(sig watcher.Signal) Action {
	switch sig {
	case watcher.SignalChaosInjected:
		return ActionStripChaosAnnotation
	case watcher.SignalCrashLoopBackOff, watcher.SignalOOMKilled, watcher.SignalHighRestartCount, watcher.SignalPodEvicted:
		return ActionDeletePod
	case watcher.SignalNodePressure:
		return ActionAlertOnly
	default:
		return ActionAlertOnly
	}
}

func (r *Remediator) stripChaosAnnotations(ctx context.Context, namespace, podName string) error {
	annotations := make(map[string]any, len(r.opts.ChaosAnnotations)+2)
	for _, key := range r.opts.ChaosAnnotations {
		annotations[key] = nil
	}
	annotations["kube-pulse.io/healed-at"] = time.Now().UTC().Format(time.RFC3339)
	annotations["kube-pulse.io/heal-action"] = string(ActionStripChaosAnnotation)

	payload, err := json.Marshal(map[string]any{
		"metadata": map[string]any{
			"annotations": annotations,
		},
	})
	if err != nil {
		return fmt.Errorf("marshal patch: %w", err)
	}

	_, err = r.client.CoreV1().Pods(namespace).Patch(ctx, podName, types.MergePatchType, payload, metav1.PatchOptions{})
	return err
}

func (r *Remediator) inCooldown(key string, now time.Time) bool {
	r.mu.RLock()
	last, ok := r.lastHeal[key]
	r.mu.RUnlock()
	return ok && now.Sub(last) < r.opts.Cooldown
}

func (r *Remediator) markHealed(key string, now time.Time) {
	r.mu.Lock()
	r.lastHeal[key] = now
	r.mu.Unlock()
}

func (r *Remediator) record(rec HealingRecord) {
	r.mu.Lock()
	r.history = append(r.history, rec)
	if len(r.history) > r.maxKeep {
		r.history = r.history[len(r.history)-r.maxKeep:]
	}
	hook := r.onResult
	r.mu.Unlock()

	if hook != nil {
		hook(rec)
	}
}
