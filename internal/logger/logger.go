package logger

import (
	"io"
	"log/slog"
	"os"
	"strings"
)

// New creates a structured JSON slog.Logger configured with the given level.
func New(level string, out io.Writer) *slog.Logger {
	if out == nil {
		out = os.Stdout
	}
	var lvl slog.Level
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "debug":
		lvl = slog.LevelDebug
	case "warn", "warning":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}

	handler := slog.NewJSONHandler(out, &slog.HandlerOptions{
		Level: lvl,
	})
	return slog.New(handler).With("service", "kube-pulse")
}
