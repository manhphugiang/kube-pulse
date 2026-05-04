package config

import (
	"testing"
	"time"
)

func TestDefault(t *testing.T) {
	cfg := Default()
	if cfg.ListenAddr != ":8080" {
		t.Fatalf("expected default ListenAddr :8080, got %s", cfg.ListenAddr)
	}
	if cfg.RestartThreshold != 3 {
		t.Fatalf("expected default RestartThreshold 3, got %d", cfg.RestartThreshold)
	}
	if cfg.HealCooldown != 30*time.Second {
		t.Fatalf("expected default HealCooldown 30s, got %s", cfg.HealCooldown)
	}
	if len(cfg.ChaosAnnotations) == 0 {
		t.Fatal("expected default ChaosAnnotations to be non-empty")
	}
}

func TestLoadFromEnv(t *testing.T) {
	t.Setenv("KUBE_PULSE_NAMESPACE", "production")
	t.Setenv("KUBE_PULSE_ADDR", ":9090")
	t.Setenv("KUBE_PULSE_LOG_LEVEL", "DEBUG")
	t.Setenv("KUBE_PULSE_DRY_RUN", "true")
	t.Setenv("KUBE_PULSE_COOLDOWN", "45s")
	t.Setenv("KUBE_PULSE_RESTART_THRESHOLD", "5")
	t.Setenv("KUBE_PULSE_CHAOS_ANNOTATIONS", "chaos.alpha/a, chaos.beta/b")

	cfg, err := LoadFromEnv()
	if err != nil {
		t.Fatalf("LoadFromEnv returned unexpected error: %v", err)
	}
	if cfg.Namespace != "production" || cfg.ListenAddr != ":9090" || cfg.LogLevel != "debug" {
		t.Fatalf("unexpected string fields: %+v", cfg)
	}
	if !cfg.DryRun || cfg.HealCooldown != 45*time.Second || cfg.RestartThreshold != 5 {
		t.Fatalf("unexpected typed fields: %+v", cfg)
	}
	if len(cfg.ChaosAnnotations) != 2 || cfg.ChaosAnnotations[0] != "chaos.alpha/a" || cfg.ChaosAnnotations[1] != "chaos.beta/b" {
		t.Fatalf("unexpected ChaosAnnotations: %+v", cfg.ChaosAnnotations)
	}
}

func TestLoadFromEnv_Errors(t *testing.T) {
	cases := []struct {
		name string
		key  string
		val  string
	}{
		{"bad bool", "KUBE_PULSE_DRY_RUN", "not-a-bool"},
		{"bad duration", "KUBE_PULSE_COOLDOWN", "forever"},
		{"negative duration", "KUBE_PULSE_COOLDOWN", "-5s"},
		{"zero threshold", "KUBE_PULSE_RESTART_THRESHOLD", "0"},
		{"non-numeric threshold", "KUBE_PULSE_RESTART_THRESHOLD", "abc"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(tc.key, tc.val)
			if _, err := LoadFromEnv(); err == nil {
				t.Fatalf("expected error for %s=%q, got nil", tc.key, tc.val)
			}
		})
	}
}
