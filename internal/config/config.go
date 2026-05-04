package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds runtime configuration for Kube-Pulse.
type Config struct {
	Namespace        string
	ListenAddr       string
	Kubeconfig       string
	LogLevel         string
	DryRun           bool
	HealCooldown     time.Duration
	RestartThreshold int32
	ChaosAnnotations []string
}

// Default returns a Config populated with sensible defaults.
func Default() Config {
	return Config{
		Namespace:        "", // empty watches all namespaces
		ListenAddr:       ":8080",
		Kubeconfig:       "",
		LogLevel:         "info",
		DryRun:           false,
		HealCooldown:     30 * time.Second,
		RestartThreshold: 3,
		ChaosAnnotations: []string{
			"chaos-mesh.org/inject",
			"experiment.chaos-mesh.org/pause",
		},
	}
}

// LoadFromEnv loads configuration from environment variables, falling back to Default().
func LoadFromEnv() (Config, error) {
	cfg := Default()

	if v := os.Getenv("KUBE_PULSE_NAMESPACE"); v != "" {
		cfg.Namespace = v
	}
	if v := os.Getenv("KUBE_PULSE_ADDR"); v != "" {
		cfg.ListenAddr = v
	}
	if v := os.Getenv("KUBECONFIG"); v != "" {
		cfg.Kubeconfig = v
	}
	if v := os.Getenv("KUBE_PULSE_LOG_LEVEL"); v != "" {
		cfg.LogLevel = strings.ToLower(v)
	}
	if v := os.Getenv("KUBE_PULSE_DRY_RUN"); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return Config{}, fmt.Errorf("invalid KUBE_PULSE_DRY_RUN %q: %w", v, err)
		}
		cfg.DryRun = b
	}
	if v := os.Getenv("KUBE_PULSE_COOLDOWN"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return Config{}, fmt.Errorf("invalid KUBE_PULSE_COOLDOWN %q: %w", v, err)
		}
		if d < 0 {
			return Config{}, fmt.Errorf("KUBE_PULSE_COOLDOWN must be non-negative")
		}
		cfg.HealCooldown = d
	}
	if v := os.Getenv("KUBE_PULSE_RESTART_THRESHOLD"); v != "" {
		n, err := strconv.ParseInt(v, 10, 32)
		if err != nil || n < 1 {
			return Config{}, fmt.Errorf("invalid KUBE_PULSE_RESTART_THRESHOLD %q: must be >= 1", v)
		}
		cfg.RestartThreshold = int32(n)
	}
	if v := os.Getenv("KUBE_PULSE_CHAOS_ANNOTATIONS"); v != "" {
		parts := strings.Split(v, ",")
		var cleaned []string
		for _, p := range parts {
			if trimmed := strings.TrimSpace(p); trimmed != "" {
				cleaned = append(cleaned, trimmed)
			}
		}
		if len(cleaned) > 0 {
			cfg.ChaosAnnotations = cleaned
		}
	}

	return cfg, nil
}
