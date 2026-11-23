package coordinator

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestHeartbeatMonitorTimeoutRequeuesTasks(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "img1.jpg"), []byte("data"), 0o644); err != nil {
		t.Fatalf("write temp file: %v", err)
	}

	s := NewTaskScheduler()
	if _, err := s.LoadBatch(dir, []string{"resize"}); err != nil {
		t.Fatalf("LoadBatch error: %v", err)
	}

	task, ok := s.NextTask("worker-dead")
	if !ok {
		t.Fatalf("expected task to be assigned")
	}

	var callbackWorker string
	var callbackRequeued int
	hm := NewHeartbeatMonitor(s, func(workerID string, requeued int) {
		callbackWorker = workerID
		callbackRequeued = requeued
	})

	hm.Record("worker-dead")
	time.Sleep(40 * time.Millisecond)

	timedOut := hm.CheckTimeouts(20 * time.Millisecond)
	if len(timedOut) != 1 || timedOut[0] != "worker-dead" {
		t.Fatalf("expected worker-dead timeout, got %v", timedOut)
	}
	if callbackWorker != "worker-dead" || callbackRequeued != 1 {
		t.Fatalf("unexpected callback values: worker=%s requeued=%d", callbackWorker, callbackRequeued)
	}

	// Task should now be available for another worker
	reassigned, ok := s.NextTask("worker-alive")
	if !ok || reassigned.ID != task.ID {
		t.Fatalf("expected task %s to be reassigned to worker-alive", task.ID)
	}
}
