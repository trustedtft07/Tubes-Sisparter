package worker

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"sisparter-imgproc/internal/imageproc"
	"sisparter-imgproc/internal/protocol"
)

// Config contains the network and execution settings for a WorkerClient.
type Config struct {
	Addr              string
	WorkerID          string
	Concurrency       int
	HeartbeatInterval time.Duration
	Logger            *log.Logger
}

// WorkerClient requests image tasks, processes them concurrently, and submits results.
type WorkerClient struct {
	cfg Config
}

// NewWorkerClient validates the worker configuration.
func NewWorkerClient(cfg Config) (*WorkerClient, error) {
	if cfg.Addr == "" {
		return nil, errors.New("worker address is required")
	}
	if cfg.WorkerID == "" {
		return nil, errors.New("worker ID is required")
	}
	if cfg.Concurrency < 1 {
		return nil, errors.New("worker concurrency must be at least 1")
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = 2 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = log.New(os.Stdout, "[worker] ", log.LstdFlags)
	}
	return &WorkerClient{cfg: cfg}, nil
}

// Run connects to the coordinator and processes tasks until none remain or ctx is canceled.
func (c *WorkerClient) Run(ctx context.Context) error {
	if ctx == nil {
		return errors.New("worker context is required")
	}

	conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", c.cfg.Addr)
	if err != nil {
		return fmt.Errorf("connect to coordinator %s: %w", c.cfg.Addr, err)
	}
	defer conn.Close()

	runCtx, cancel := context.WithCancel(ctx)
	stopClose := context.AfterFunc(runCtx, func() {
		_ = conn.Close()
	})
	defer func() {
		cancel()
		stopClose()
	}()

	writeMu := &sync.Mutex{}
	send := func(msg protocol.Message, payload []byte) error {
		writeMu.Lock()
		defer writeMu.Unlock()
		return protocol.Encode(conn, msg, payload)
	}

	if err := send(protocol.Message{
		Type:     protocol.MsgRegister,
		WorkerID: c.cfg.WorkerID,
	}, nil); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("register with coordinator: %w", err)
	}
	ack, _, err := protocol.Decode(conn)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("read registration acknowledgement: %w", err)
	}
	if ack.Type != protocol.MsgAck {
		return fmt.Errorf("unexpected registration response %q", ack.Type)
	}
	if ack.Error != "" {
		return fmt.Errorf("registration rejected: %s", ack.Error)
	}

	tasks := make(chan task, c.cfg.Concurrency)
	errorsCh := make(chan error, 1)
	var noTask atomic.Bool
	var closeTasksOnce sync.Once
	closeTasks := func() {
		closeTasksOnce.Do(func() {
			close(tasks)
		})
	}

	var reportOnce sync.Once
	reportError := func(err error) {
		if err == nil {
			return
		}
		reportOnce.Do(func() {
			errorsCh <- err
			cancel()
		})
	}

	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		defer closeTasks()
		for {
			msg, payload, err := protocol.Decode(conn)
			if err != nil {
				if noTask.Load() || runCtx.Err() != nil {
					return
				}
				if errors.Is(err, io.EOF) {
					reportError(errors.New("coordinator closed the connection"))
				} else {
					reportError(fmt.Errorf("read coordinator message: %w", err))
				}
				return
			}

			switch msg.Type {
			case protocol.MsgTaskPayload:
				if msg.TaskID == "" {
					reportError(errors.New("coordinator sent a task without an ID"))
					return
				}
				if noTask.Load() {
					continue
				}
				select {
				case tasks <- task{message: msg, payload: payload}:
				case <-runCtx.Done():
					return
				}
			case protocol.MsgNoTask:
				if noTask.CompareAndSwap(false, true) {
					c.cfg.Logger.Printf("coordinator has no remaining tasks")
					closeTasks()
				}
			case protocol.MsgAck:
				if msg.Error != "" {
					reportError(fmt.Errorf("coordinator rejected a request: %s", msg.Error))
					return
				}
			default:
				reportError(fmt.Errorf("unexpected coordinator message %q", msg.Type))
				return
			}
		}
	}()

	hbCtx, cancelHB := context.WithCancel(runCtx)
	heartbeatDone := make(chan struct{})
	go func() {
		defer close(heartbeatDone)
		ticker := time.NewTicker(c.cfg.HeartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				if err := send(protocol.Message{
					Type:     protocol.MsgHeartbeat,
					WorkerID: c.cfg.WorkerID,
				}, nil); err != nil {
					if hbCtx.Err() == nil && !noTask.Load() {
						reportError(fmt.Errorf("send heartbeat: %w", err))
					}
					return
				}
			}
		}
	}()

	var pool sync.WaitGroup
	for i := 0; i < c.cfg.Concurrency; i++ {
		pool.Add(1)
		go func() {
			defer pool.Done()
			c.processTasks(runCtx, send, tasks, &noTask, reportError)
		}()
	}
	pool.Wait()

	cancelHB()
	<-heartbeatDone

	if noTask.Load() && runCtx.Err() == nil {
		// Half-close write side so the coordinator sees EOF cleanly while we drain trailing ACKs/NO_TASKs.
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.CloseWrite()
		}
		_ = conn.SetReadDeadline(time.Now().Add(1 * time.Second))
		<-readerDone
	} else {
		cancel()
		_ = conn.Close()
		<-readerDone
	}

	select {
	case err := <-errorsCh:
		return err
	default:
	}
	return nil
}

func (c *WorkerClient) processTasks(
	ctx context.Context,
	send func(protocol.Message, []byte) error,
	tasks <-chan task,
	noTask *atomic.Bool,
	reportError func(error),
) {
	for {
		if noTask.Load() || ctx.Err() != nil {
			return
		}
		if err := send(protocol.Message{
			Type:     protocol.MsgRequestTask,
			WorkerID: c.cfg.WorkerID,
		}, nil); err != nil {
			if ctx.Err() == nil && !noTask.Load() {
				reportError(fmt.Errorf("request task: %w", err))
			}
			return
		}

		var current task
		select {
		case <-ctx.Done():
			return
		case next, ok := <-tasks:
			if !ok {
				return
			}
			current = next
		}

		started := time.Now()
		output, err := imageproc.ProcessBytes(current.payload, current.message.Ops)
		if err != nil {
			submitErr := send(protocol.Message{
				Type:     protocol.MsgSubmitResult,
				WorkerID: c.cfg.WorkerID,
				TaskID:   current.message.TaskID,
				Filename: current.message.Filename,
				Error:    err.Error(),
			}, nil)
			if submitErr != nil {
				reportError(fmt.Errorf("submit failed-task status for %s: %w", current.message.TaskID, submitErr))
				return
			}
			reportError(fmt.Errorf("process task %s: %w", current.message.TaskID, err))
			return
		}

		elapsedMs := time.Since(started).Milliseconds()
		if err := send(protocol.Message{
			Type:       protocol.MsgSubmitResult,
			WorkerID:   c.cfg.WorkerID,
			TaskID:     current.message.TaskID,
			Filename:   current.message.Filename,
			DurationMs: elapsedMs,
		}, output); err != nil {
			if ctx.Err() == nil && !noTask.Load() {
				reportError(fmt.Errorf("submit result for %s: %w", current.message.TaskID, err))
			}
			return
		}
		c.cfg.Logger.Printf("task %s (%s) processed in %dms",
			current.message.TaskID, current.message.Filename, elapsedMs)
	}
}

type task struct {
	message protocol.Message
	payload []byte
}
