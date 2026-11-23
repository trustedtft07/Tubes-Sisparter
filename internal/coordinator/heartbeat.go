package coordinator

import (
	"context"
	"sync"
	"time"
)

type TimeoutCallback func(workerID string, requeued int)

type HeartbeatMonitor struct {
	mu        sync.Mutex
	lastSeen  map[string]time.Time
	active    map[string]bool
	scheduler *TaskScheduler
	onTimeout TimeoutCallback
}

func NewHeartbeatMonitor(scheduler *TaskScheduler, onTimeout TimeoutCallback) *HeartbeatMonitor {
	return &HeartbeatMonitor{
		lastSeen:  make(map[string]time.Time),
		active:    make(map[string]bool),
		scheduler: scheduler,
		onTimeout: onTimeout,
	}
}

func (m *HeartbeatMonitor) Record(workerID string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.lastSeen[workerID] = time.Now()
	m.active[workerID] = true
}

func (m *HeartbeatMonitor) Remove(workerID string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.active, workerID)
	delete(m.lastSeen, workerID)
}

func (m *HeartbeatMonitor) CheckTimeouts(timeout time.Duration) []string {
	now := time.Now()
	var timedOut []string

	m.mu.Lock()
	for workerID, isActive := range m.active {
		if !isActive {
			continue
		}
		if now.Sub(m.lastSeen[workerID]) > timeout {
			m.active[workerID] = false
			timedOut = append(timedOut, workerID)
		}
	}
	m.mu.Unlock()

	for _, workerID := range timedOut {
		requeued := 0
		if m.scheduler != nil {
			requeued = m.scheduler.RequeueWorkerTasks(workerID)
		}
		if m.onTimeout != nil {
			m.onTimeout(workerID, requeued)
		}
	}

	return timedOut
}

func (m *HeartbeatMonitor) StartMonitor(ctx context.Context, interval, timeout time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.CheckTimeouts(timeout)
		}
	}
}
