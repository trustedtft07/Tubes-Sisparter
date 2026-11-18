package coordinator

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

type TaskStatus string

const (
	StatusPending TaskStatus = "PENDING"
	StatusRunning TaskStatus = "RUNNING"
	StatusDone    TaskStatus = "DONE"
)

type Task struct {
	ID         string
	Filename   string
	FilePath   string
	Ops        []string
	Status     TaskStatus
	AssignedTo string
	StartedAt  time.Time
	DurationMs int64
}

type SchedulerSummary struct {
	Total     int
	Pending   int
	Running   int
	Done      int
	PerWorker map[string]int
}

type TaskScheduler struct {
	mu           sync.Mutex
	tasks        []*Task
	byID         map[string]*Task
	workerCounts map[string]int
}

func NewTaskScheduler() *TaskScheduler {
	return &TaskScheduler{
		byID:         make(map[string]*Task),
		workerCounts: make(map[string]int),
	}
}

func (s *TaskScheduler) LoadBatch(inputDir string, ops []string) (int, error) {
	entries, err := os.ReadDir(inputDir)
	if err != nil {
		return 0, fmt.Errorf("read input dir: %w", err)
	}

	var filenames []string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		ext := strings.ToLower(filepath.Ext(entry.Name()))
		if ext == ".jpg" || ext == ".jpeg" || ext == ".png" {
			filenames = append(filenames, entry.Name())
		}
	}
	sort.Strings(filenames)

	s.mu.Lock()
	defer s.mu.Unlock()

	s.tasks = make([]*Task, 0, len(filenames))
	s.byID = make(map[string]*Task, len(filenames))
	s.workerCounts = make(map[string]int)

	for i, name := range filenames {
		id := fmt.Sprintf("task-%04d", i+1)
		opsCopy := append([]string(nil), ops...)
		task := &Task{
			ID:       id,
			Filename: name,
			FilePath: filepath.Join(inputDir, name),
			Ops:      opsCopy,
			Status:   StatusPending,
		}
		s.tasks = append(s.tasks, task)
		s.byID[id] = task
	}

	return len(s.tasks), nil
}

func (s *TaskScheduler) NextTask(workerID string) (*Task, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	for _, task := range s.tasks {
		if task.Status == StatusPending {
			task.Status = StatusRunning
			task.AssignedTo = workerID
			task.StartedAt = time.Now()
			copyTask := *task
			copyTask.Ops = append([]string(nil), task.Ops...)
			return &copyTask, true
		}
	}
	return nil, false
}

func (s *TaskScheduler) MarkDone(taskID, workerID string, durationMs int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	task, ok := s.byID[taskID]
	if !ok || task.Status == StatusDone {
		return false
	}

	task.Status = StatusDone
	task.AssignedTo = workerID
	task.DurationMs = durationMs
	s.workerCounts[workerID]++
	return true
}

func (s *TaskScheduler) RequeueWorkerTasks(workerID string) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	requeued := 0
	for _, task := range s.tasks {
		if task.Status == StatusRunning && task.AssignedTo == workerID {
			task.Status = StatusPending
			task.AssignedTo = ""
			task.StartedAt = time.Time{}
			requeued++
		}
	}
	return requeued
}

func (s *TaskScheduler) IsAllDone() bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.tasks) == 0 {
		return false
	}
	for _, task := range s.tasks {
		if task.Status != StatusDone {
			return false
		}
	}
	return true
}

func (s *TaskScheduler) Summary() SchedulerSummary {
	s.mu.Lock()
	defer s.mu.Unlock()

	summary := SchedulerSummary{
		Total:     len(s.tasks),
		PerWorker: make(map[string]int, len(s.workerCounts)),
	}
	for _, task := range s.tasks {
		switch task.Status {
		case StatusPending:
			summary.Pending++
		case StatusRunning:
			summary.Running++
		case StatusDone:
			summary.Done++
		}
	}
	for k, v := range s.workerCounts {
		summary.PerWorker[k] = v
	}
	return summary
}
