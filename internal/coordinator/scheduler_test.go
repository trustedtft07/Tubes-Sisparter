package coordinator

import (
	"os"
	"path/filepath"
	"testing"
)

func TestTaskSchedulerLifecycle(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"a.jpg", "b.png", "ignore.txt"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("data"), 0o644); err != nil {
			t.Fatalf("write temp file: %v", err)
		}
	}

	s := NewTaskScheduler()
	count, err := s.LoadBatch(dir, []string{"resize", "grayscale"})
	if err != nil {
		t.Fatalf("LoadBatch error: %v", err)
	}
	if count != 2 {
		t.Fatalf("expected 2 image tasks, got %d", count)
	}

	t1, ok := s.NextTask("worker-1")
	if !ok || t1.Filename != "a.jpg" {
		t.Fatalf("expected a.jpg for worker-1, got %+v (ok=%v)", t1, ok)
	}

	t2, ok := s.NextTask("worker-2")
	if !ok || t2.Filename != "b.png" {
		t.Fatalf("expected b.png for worker-2, got %+v (ok=%v)", t2, ok)
	}

	if _, ok := s.NextTask("worker-1"); ok {
		t.Fatalf("expected no pending tasks left")
	}

	// Simulate worker-2 dying: its running task must return to PENDING
	requeued := s.RequeueWorkerTasks("worker-2")
	if requeued != 1 {
		t.Fatalf("expected 1 requeued task, got %d", requeued)
	}

	if !s.MarkDone(t1.ID, "worker-1", 120) {
		t.Fatalf("expected MarkDone on t1 to succeed")
	}
	if s.IsAllDone() {
		t.Fatalf("expected IsAllDone to be false while t2 is still pending")
	}

	t2Reassigned, ok := s.NextTask("worker-1")
	if !ok || t2Reassigned.ID != t2.ID {
		t.Fatalf("expected t2 to be reassigned to worker-1")
	}
	if !s.MarkDone(t2Reassigned.ID, "worker-1", 95) {
		t.Fatalf("expected MarkDone on t2 to succeed")
	}
	if !s.IsAllDone() {
		t.Fatalf("expected IsAllDone to be true")
	}

	summary := s.Summary()
	if summary.Done != 2 || summary.PerWorker["worker-1"] != 2 {
		t.Fatalf("unexpected summary: %+v", summary)
	}
}
