package orchestrator

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestProcessLockWritesMetadata(t *testing.T) {
	dir := t.TempDir()

	lock, err := AcquireProcessLock(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()

	metadata, err := os.ReadFile(filepath.Join(dir, processLockFilename))
	if err != nil {
		t.Fatal(err)
	}
	body := string(metadata)
	if !strings.Contains(body, fmt.Sprintf("pid=%d\n", os.Getpid())) {
		t.Fatalf("lock metadata = %q, want current pid", body)
	}
	if !strings.Contains(body, "hostname=") {
		t.Fatalf("lock metadata = %q, want hostname", body)
	}
	if !strings.Contains(body, "started_at=") {
		t.Fatalf("lock metadata = %q, want started_at", body)
	}
}

func TestProcessLockContentionIncludesMetadata(t *testing.T) {
	dir := t.TempDir()

	lock, err := AcquireProcessLock(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()

	_, err = AcquireProcessLock(dir)
	if err == nil {
		t.Fatal("expected second lock acquisition to fail")
	}
	msg := err.Error()
	if !strings.Contains(msg, "lock holder:") {
		t.Fatalf("error = %q, want lock holder metadata", msg)
	}
	if !strings.Contains(msg, fmt.Sprintf("pid=%d", os.Getpid())) {
		t.Fatalf("error = %q, want current pid", msg)
	}
	if !strings.Contains(msg, "hostname=") {
		t.Fatalf("error = %q, want hostname", msg)
	}
}
