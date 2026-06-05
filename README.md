# Kube-Pulse

Cluster Chaos & Self-Healing Bot in Go using `k8s.io/client-go` informers, structured `slog` logging, Chaos Mesh remediation logic, Prometheus `/metrics`, and an embedded status dashboard UI on `:8080`.

## Features

- **Pod & Event Watcher (`internal/watcher`)**: Uses `k8s.io/client-go` `SharedInformerFactory` to watch Pods and Events for `CrashLoopBackOff`, `OOMKilled`, `PodEvicted`, `HighRestartCount`, `NodePressure`, and Chaos Mesh injection annotations (`chaos-mesh.org/inject`, `experiment.chaos-mesh.org/pause`).
- **Self-Healing Remediator (`internal/remediator`)**: Strips Chaos Mesh annotations via strategic/merge patch or deletes unhealthy pods for controller recreation, with per-pod cooldown protection and `DryRun` support.
- **Prometheus Metrics (`internal/metrics`)**: Exposes `kube_pulse_up`, `kube_pulse_incidents_total`, `kube_pulse_healings_total`, and `kube_pulse_remediation_duration_seconds` at `/metrics`.
- **HTTP API & Embedded UI (`internal/server`)**:
  - `GET /` — Lightweight live status dashboard UI
  - `GET /healthz` — Liveness & uptime probe
  - `GET /api/v1/status` — Bot configuration & healing summary
  - `GET /api/v1/events?limit=50` — Recent incidents & remediations
  - `POST /api/v1/heal` — Manual pod remediation trigger
  - `GET /metrics` — Prometheus scrape endpoint

## Configuration

| Variable | Default | Description |
| --- | --- | --- |
| `KUBE_PULSE_NAMESPACE` | `""` (all) | Namespace to watch |
| `KUBE_PULSE_ADDR` | `:8080` | HTTP listen address |
| `KUBECONFIG` | `""` (in-cluster or `~/.kube/config`) | Path to kubeconfig |
| `KUBE_PULSE_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` |
| `KUBE_PULSE_DRY_RUN` | `false` | Log actions without mutating cluster |
| `KUBE_PULSE_COOLDOWN` | `30s` | Per-pod remediation cooldown |
| `KUBE_PULSE_RESTART_THRESHOLD` | `3` | Container restart threshold |
| `KUBE_PULSE_CHAOS_ANNOTATIONS` | `chaos-mesh.org/inject,experiment.chaos-mesh.org/pause` | Comma-separated chaos annotation keys |

## Development & Container

```bash
go test ./...
go run ./cmd/kube-pulse
```

Multi-arch container image (`linux/amd64`, `linux/arm64`):

```bash
docker pull ghcr.io/manhphugiang/kube-pulse:latest
```
