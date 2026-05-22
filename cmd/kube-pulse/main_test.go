package main

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"

	"k8s.io/client-go/kubernetes/fake"

	"github.com/manhphugiang/kube-pulse/internal/config"
)

func TestRun_GracefulShutdown(t *testing.T) {
	cfg := config.Default()
	cfg.ListenAddr = "127.0.0.1:0"
	cfg.DryRun = true

	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	client := fake.NewSimpleClientset()

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()

	if err := run(ctx, cfg, client, log); err != nil {
		t.Fatalf("expected clean shutdown, got error: %v", err)
	}
}
