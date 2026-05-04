package logger

import (
	"bytes"
	"encoding/json"
	"testing"
)

func TestNew(t *testing.T) {
	var buf bytes.Buffer
	log := New("debug", &buf)
	log.Debug("probe check", "pod", "api-0")

	var entry map[string]any
	if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
		t.Fatalf("expected valid JSON log output, got error: %v", err)
	}
	if entry["service"] != "kube-pulse" {
		t.Fatalf("expected service=kube-pulse, got %v", entry["service"])
	}
	if entry["msg"] != "probe check" || entry["pod"] != "api-0" {
		t.Fatalf("unexpected log fields: %+v", entry)
	}
}

func TestNew_LevelFiltering(t *testing.T) {
	var buf bytes.Buffer
	log := New("warn", &buf)
	log.Info("should be ignored")
	if buf.Len() != 0 {
		t.Fatalf("expected info log to be filtered at warn level, got %s", buf.String())
	}
	log.Error("should appear")
	if buf.Len() == 0 {
		t.Fatal("expected error log to appear at warn level")
	}
}
