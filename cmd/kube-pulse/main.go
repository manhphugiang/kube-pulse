package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/manhphugiang/kube-pulse/internal/config"
	"github.com/manhphugiang/kube-pulse/internal/logger"
	"github.com/manhphugiang/kube-pulse/internal/metrics"
	"github.com/manhphugiang/kube-pulse/internal/remediator"
	"github.com/manhphugiang/kube-pulse/internal/server"
	"github.com/manhphugiang/kube-pulse/internal/watcher"
)

func main() {
	cfg, err := config.LoadFromEnv()
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to load configuration: %v\n", err)
		os.Exit(1)
	}

	log := logger.New(cfg.LogLevel, os.Stdout)

	client, err := buildKubeClient(cfg.Kubeconfig)
	if err != nil {
		log.Error("failed to initialize kubernetes client", "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cfg, client, log); err != nil {
		log.Error("kube-pulse exited with error", "error", err)
		os.Exit(1)
	}
}

func buildKubeClient(kubeconfig string) (kubernetes.Interface, error) {
	if kubeconfig == "" {
		if inCluster, err := rest.InClusterConfig(); err == nil {
			return kubernetes.NewForConfig(inCluster)
		}
		if home, err := os.UserHomeDir(); err == nil {
			candidate := filepath.Join(home, ".kube", "config")
			if _, statErr := os.Stat(candidate); statErr == nil {
				kubeconfig = candidate
			}
		}
	}

	restCfg, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		return nil, fmt.Errorf("build kubeconfig (%q): %w", kubeconfig, err)
	}
	return kubernetes.NewForConfig(restCfg)
}

func run(ctx context.Context, cfg config.Config, client kubernetes.Interface, log *slog.Logger) error {
	collector := metrics.New()
	rem := remediator.New(client, remediator.Options{
		DryRun:           cfg.DryRun,
		Cooldown:         cfg.HealCooldown,
		ChaosAnnotations: cfg.ChaosAnnotations,
	}, log)
	rem.SetResultHook(collector.ObserveHealing)

	w := watcher.New(client, watcher.Options{
		Namespace:        cfg.Namespace,
		RestartThreshold: cfg.RestartThreshold,
		ChaosAnnotations: cfg.ChaosAnnotations,
	}, log, func(hCtx context.Context, inc watcher.Incident) {
		collector.ObserveIncident(inc)
		rem.Remediate(hCtx, inc)
	})

	srv := server.New(server.Dependencies{
		Config:     cfg,
		Watcher:    w,
		Remediator: rem,
		Metrics:    collector,
		Logger:     log,
		StartTime:  time.Now().UTC(),
	})

	httpSrv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 2)
	go func() {
		log.Info("http server listening", "addr", cfg.ListenAddr, "dry_run", cfg.DryRun)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("http server: %w", err)
		}
		errCh <- nil
	}()

	go func() {
		errCh <- w.Run(ctx)
	}()

	select {
	case <-ctx.Done():
		log.Info("shutdown signal received")
	case err := <-errCh:
		if err != nil {
			return err
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return httpSrv.Shutdown(shutdownCtx)
}
