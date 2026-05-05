package orchestrator

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

type ProcessLock struct {
	file *os.File
}

const processLockFilename = "orchestrator.lock"

func AcquireProcessLock(dataDir string) (*ProcessLock, error) {
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, err
	}
	// This is an orchestrator-level lock, separate from SQLite's own DB/WAL
	// locks, because ownership covers both SQLite state and FSM history.
	path := filepath.Join(dataDir, processLockFilename)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		holder := readLockMetadata(path)
		file.Close()
		if holder != "" {
			return nil, fmt.Errorf("another orchestrator process already owns %s; lock holder: %s", dataDir, holder)
		}
		return nil, fmt.Errorf("another orchestrator process already owns %s", dataDir)
	}
	if err := writeLockMetadata(file); err != nil {
		file.Close()
		return nil, err
	}
	return &ProcessLock{file: file}, nil
}

func (l *ProcessLock) Close() error {
	if l == nil || l.file == nil {
		return nil
	}
	err := syscall.Flock(int(l.file.Fd()), syscall.LOCK_UN)
	if closeErr := l.file.Close(); err == nil {
		err = closeErr
	}
	return err
}

func writeLockMetadata(file *os.File) error {
	hostname, err := os.Hostname()
	if err != nil {
		hostname = "unknown"
	}
	metadata := fmt.Sprintf("pid=%d\nhostname=%s\nstarted_at=%s\n",
		os.Getpid(),
		hostname,
		time.Now().UTC().Format(time.RFC3339),
	)
	if err := file.Truncate(0); err != nil {
		return err
	}
	if _, err := file.Seek(0, 0); err != nil {
		return err
	}
	if _, err := file.WriteString(metadata); err != nil {
		return err
	}
	return nil
}

func readLockMetadata(path string) string {
	metadata, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return strings.Join(strings.Fields(string(metadata)), " ")
}
