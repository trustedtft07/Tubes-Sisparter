package coordinator

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"sisparter-imgproc/internal/protocol"
)

type Codec struct {
	Encode func(w io.Writer, msg protocol.Message, payload []byte) error
	Decode func(r io.Reader) (protocol.Message, []byte, error)
}

type ServerConfig struct {
	ListenAddr        string
	OutputDir         string
	HeartbeatInterval time.Duration
	HeartbeatTimeout  time.Duration
	Logger            *log.Logger
}

type ServerStats struct {
	TotalTasks   int
	DoneTasks    int
	Elapsed      time.Duration
	PerWorker    map[string]int
	WorkerAddrs  map[string]string
	AvgProcessMs float64
}

type CoordinatorServer struct {
	cfg       ServerConfig
	scheduler *TaskScheduler
	monitor   *HeartbeatMonitor
	codec     Codec
	logger    *log.Logger

	mu             sync.Mutex
	listener       net.Listener
	workerAddrs    map[string]string
	firstTaskTime  time.Time
	lastDoneTime   time.Time
	totalProcessMs int64
	doneOnce       sync.Once
	doneCh         chan struct{}
}

func NewCoordinatorServer(cfg ServerConfig, scheduler *TaskScheduler, monitor *HeartbeatMonitor, codec Codec) (*CoordinatorServer, error) {
	if scheduler == nil {
		return nil, errors.New("scheduler is required")
	}
	if codec.Encode == nil || codec.Decode == nil {
		return nil, errors.New("codec Encode and Decode functions are required")
	}
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = ":9000"
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = 1 * time.Second
	}
	if cfg.HeartbeatTimeout <= 0 {
		cfg.HeartbeatTimeout = 5 * time.Second
	}

	logger := cfg.Logger
	if logger == nil {
		logger = log.New(os.Stdout, "[coordinator] ", log.LstdFlags)
	}

	if cfg.OutputDir != "" {
		if err := os.MkdirAll(cfg.OutputDir, 0o755); err != nil {
			return nil, fmt.Errorf("create output dir: %w", err)
		}
	}

	return &CoordinatorServer{
		cfg:         cfg,
		scheduler:   scheduler,
		monitor:     monitor,
		codec:       codec,
		logger:      logger,
		workerAddrs: make(map[string]string),
		doneCh:      make(chan struct{}),
	}, nil
}

func (s *CoordinatorServer) Start(ctx context.Context) error {
	ln, err := net.Listen("tcp", s.cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", s.cfg.ListenAddr, err)
	}

	s.mu.Lock()
	s.listener = ln
	s.mu.Unlock()

	s.logger.Printf("listening on %s (tasks loaded: %d)", ln.Addr().String(), s.scheduler.Summary().Total)

	if s.monitor != nil {
		go s.monitor.StartMonitor(ctx, s.cfg.HeartbeatInterval, s.cfg.HeartbeatTimeout)
	}

	go func() {
		<-ctx.Done()
		_ = ln.Close()
	}()

	var wg sync.WaitGroup
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				break
			}
			s.logger.Printf("accept error: %v", err)
			continue
		}

		wg.Add(1)
		go func(c net.Conn) {
			defer wg.Done()
			s.HandleConnection(ctx, c)
		}(conn)
	}

	wg.Wait()
	return nil
}

func (s *CoordinatorServer) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener == nil {
		return ""
	}
	return s.listener.Addr().String()
}

func (s *CoordinatorServer) Done() <-chan struct{} {
	return s.doneCh
}

func (s *CoordinatorServer) Stop() error {
	s.mu.Lock()
	ln := s.listener
	s.mu.Unlock()
	if ln == nil {
		return nil
	}
	return ln.Close()
}

func (s *CoordinatorServer) HandleConnection(parentCtx context.Context, conn net.Conn) {
	connCtx, cancelConn := context.WithCancel(parentCtx)
	stopClose := context.AfterFunc(connCtx, func() {
		_ = conn.Close()
	})
	var dispatchWG sync.WaitGroup

	defer func() {
		cancelConn()
		stopClose()
		dispatchWG.Wait()
		_ = conn.Close()
	}()

	remoteAddr := conn.RemoteAddr().String()
	var writeMu sync.Mutex
	var workerID string

	send := func(msg protocol.Message, payload []byte) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return s.codec.Encode(conn, msg, payload)
	}

	defer func() {
		if workerID == "" || s.scheduler.IsAllDone() {
			return
		}
		if s.monitor != nil {
			s.monitor.Remove(workerID)
		}
		if requeued := s.scheduler.RequeueWorkerTasks(workerID); requeued > 0 {
			s.logger.Printf("worker %s (%s) disconnected unexpectedly; requeued %d task(s)", workerID, remoteAddr, requeued)
		} else {
			s.logger.Printf("worker %s (%s) disconnected", workerID, remoteAddr)
		}
	}()

	for {
		msg, payload, err := s.codec.Decode(conn)
		if err != nil {
			if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) {
				s.logger.Printf("decode error from %s (%s): %v", workerID, remoteAddr, err)
			}
			return
		}

		if msg.WorkerID != "" {
			workerID = msg.WorkerID
		}
		if workerID != "" && s.monitor != nil {
			s.monitor.Record(workerID)
		}

		switch msg.Type {
		case protocol.MsgRegister:
			if workerID == "" {
				workerID = remoteAddr
			}
			s.mu.Lock()
			s.workerAddrs[workerID] = remoteAddr
			s.mu.Unlock()
			if s.monitor != nil {
				s.monitor.Record(workerID)
			}
			s.logger.Printf("worker registered: %s (%s)", workerID, remoteAddr)
			if err := send(protocol.Message{Type: protocol.MsgAck, WorkerID: workerID}, nil); err != nil {
				return
			}

		case protocol.MsgHeartbeat:
			if err := send(protocol.Message{Type: protocol.MsgAck, WorkerID: workerID}, nil); err != nil {
				return
			}

		case protocol.MsgRequestTask:
			if workerID == "" {
				workerID = remoteAddr
			}
			// Run asynchronously so heartbeats on the same connection are never blocked
			// while waiting for a running task on another worker to finish or requeue.
			reqWorkerID := workerID
			dispatchWG.Add(1)
			go func() {
				defer dispatchWG.Done()
				if err := s.DispatchTask(connCtx, reqWorkerID, send); err != nil {
					_ = conn.Close()
				}
			}()

		case protocol.MsgSubmitResult:
			if err := s.handleSubmitResult(workerID, remoteAddr, msg, payload, send); err != nil {
				return
			}

		default:
			_ = send(protocol.Message{
				Type:  protocol.MsgAck,
				Error: fmt.Sprintf("unknown message type: %s", msg.Type),
			}, nil)
		}
	}
}

func (s *CoordinatorServer) DispatchTask(ctx context.Context, workerID string, send func(protocol.Message, []byte) error) error {
	task, ok := s.scheduler.WaitNextTask(ctx, workerID)
	if !ok {
		if ctx.Err() != nil {
			return nil
		}
		return send(protocol.Message{Type: protocol.MsgNoTask, WorkerID: workerID}, nil)
	}

	rawBytes, err := os.ReadFile(task.FilePath)
	if err != nil {
		s.scheduler.RequeueTask(task.ID)
		return send(protocol.Message{
			Type:   protocol.MsgAck,
			TaskID: task.ID,
			Error:  fmt.Sprintf("read task file %s: %v", task.Filename, err),
		}, nil)
	}

	s.mu.Lock()
	if s.firstTaskTime.IsZero() {
		s.firstTaskTime = time.Now()
	}
	s.mu.Unlock()

	return send(protocol.Message{
		Type:     protocol.MsgTaskPayload,
		WorkerID: workerID,
		TaskID:   task.ID,
		Filename: task.Filename,
		Ops:      task.Ops,
	}, rawBytes)
}

func (s *CoordinatorServer) handleSubmitResult(
	workerID string,
	remoteAddr string,
	msg protocol.Message,
	payload []byte,
	send func(protocol.Message, []byte) error,
) error {
	if msg.Error != "" {
		s.logger.Printf("task %s failed on %s (%s): %s", msg.TaskID, workerID, remoteAddr, msg.Error)
		s.scheduler.RequeueTask(msg.TaskID)
		return send(protocol.Message{Type: protocol.MsgAck, TaskID: msg.TaskID}, nil)
	}

	if s.cfg.OutputDir != "" {
		safeName := filepath.Base(msg.Filename)
		if safeName == "." || safeName == string(filepath.Separator) || safeName == "" {
			safeName = msg.TaskID + ".bin"
		}
		outPath := filepath.Join(s.cfg.OutputDir, safeName)
		if err := os.WriteFile(outPath, payload, 0o644); err != nil {
			return fmt.Errorf("write output %s: %w", safeName, err)
		}
	}

	if s.scheduler.MarkDone(msg.TaskID, workerID, msg.DurationMs) {
		s.mu.Lock()
		s.totalProcessMs += msg.DurationMs
		s.lastDoneTime = time.Now()
		s.mu.Unlock()

		summary := s.scheduler.Summary()
		s.logger.Printf("task %s (%s) done by %s (%s) in %dms [%d/%d]",
			msg.TaskID, filepath.Base(msg.Filename), workerID, remoteAddr, msg.DurationMs, summary.Done, summary.Total)
	}

	if err := send(protocol.Message{Type: protocol.MsgAck, TaskID: msg.TaskID}, nil); err != nil {
		return err
	}

	if s.scheduler.IsAllDone() {
		s.doneOnce.Do(func() {
			close(s.doneCh)
		})
	}
	return nil
}

func (s *CoordinatorServer) Stats() ServerStats {
	summary := s.scheduler.Summary()

	s.mu.Lock()
	defer s.mu.Unlock()

	var elapsed time.Duration
	if !s.firstTaskTime.IsZero() && !s.lastDoneTime.IsZero() {
		elapsed = s.lastDoneTime.Sub(s.firstTaskTime)
	}

	addrs := make(map[string]string, len(s.workerAddrs))
	for k, v := range s.workerAddrs {
		addrs[k] = v
	}

	avgMs := 0.0
	if summary.Done > 0 {
		avgMs = float64(s.totalProcessMs) / float64(summary.Done)
	}

	return ServerStats{
		TotalTasks:   summary.Total,
		DoneTasks:    summary.Done,
		Elapsed:      elapsed,
		PerWorker:    summary.PerWorker,
		WorkerAddrs:  addrs,
		AvgProcessMs: avgMs,
	}
}

func (s *CoordinatorServer) FormatSummary() string {
	stats := s.Stats()
	ids := make([]string, 0, len(stats.PerWorker))
	for id := range stats.PerWorker {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	out := fmt.Sprintf("Batch complete: %d/%d tasks | Elapsed: %v | Avg worker proc: %.2f ms\n",
		stats.DoneTasks, stats.TotalTasks, stats.Elapsed.Round(time.Millisecond), stats.AvgProcessMs)
	for _, id := range ids {
		addr := stats.WorkerAddrs[id]
		if addr == "" {
			addr = "unknown"
		}
		out += fmt.Sprintf("  - %s (%s): %d task(s)\n", id, addr, stats.PerWorker[id])
	}
	return out
}
