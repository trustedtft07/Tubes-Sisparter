package coordinator

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"sisparter-imgproc/internal/protocol"
)

func testCodec() Codec {
	return Codec{
		Encode: func(w io.Writer, msg protocol.Message, payload []byte) error {
			msg.PayloadSize = len(payload)
			hdr, err := json.Marshal(msg)
			if err != nil {
				return err
			}
			var lenBuf [4]byte
			binary.BigEndian.PutUint32(lenBuf[:], uint32(len(hdr)))
			if _, err := w.Write(lenBuf[:]); err != nil {
				return err
			}
			if _, err := w.Write(hdr); err != nil {
				return err
			}
			if len(payload) > 0 {
				if _, err := w.Write(payload); err != nil {
					return err
				}
			}
			return nil
		},
		Decode: func(r io.Reader) (protocol.Message, []byte, error) {
			var lenBuf [4]byte
			if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
				return protocol.Message{}, nil, err
			}
			hdrLen := binary.BigEndian.Uint32(lenBuf[:])
			hdr := make([]byte, hdrLen)
			if _, err := io.ReadFull(r, hdr); err != nil {
				return protocol.Message{}, nil, err
			}
			var msg protocol.Message
			if err := json.Unmarshal(hdr, &msg); err != nil {
				return protocol.Message{}, nil, err
			}
			var payload []byte
			if msg.PayloadSize > 0 {
				payload = make([]byte, msg.PayloadSize)
				if _, err := io.ReadFull(r, payload); err != nil {
					return protocol.Message{}, nil, err
				}
			}
			return msg, payload, nil
		},
	}
}

func startTestServer(t *testing.T, files map[string][]byte, hbInterval, hbTimeout time.Duration) (*CoordinatorServer, string, context.CancelFunc) {
	t.Helper()
	inDir := t.TempDir()
	outDir := t.TempDir()

	for name, data := range files {
		if err := os.WriteFile(filepath.Join(inDir, name), data, 0o644); err != nil {
			t.Fatalf("write input %s: %v", name, err)
		}
	}

	sched := NewTaskScheduler()
	if _, err := sched.LoadBatch(inDir, []string{"resize", "grayscale"}); err != nil {
		t.Fatalf("LoadBatch: %v", err)
	}

	logger := log.New(io.Discard, "", 0)
	hm := NewHeartbeatMonitor(sched, nil)
	srv, err := NewCoordinatorServer(ServerConfig{
		ListenAddr:        "127.0.0.1:0",
		OutputDir:         outDir,
		HeartbeatInterval: hbInterval,
		HeartbeatTimeout:  hbTimeout,
		Logger:            logger,
	}, sched, hm, testCodec())
	if err != nil {
		t.Fatalf("NewCoordinatorServer: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		_ = srv.Start(ctx)
	}()

	deadline := time.Now().Add(2 * time.Second)
	for srv.Addr() == "" {
		if time.Now().After(deadline) {
			cancel()
			t.Fatal("server failed to start listening")
		}
		time.Sleep(5 * time.Millisecond)
	}

	return srv, outDir, cancel
}

func runMockWorker(t *testing.T, addr, workerID string, codec Codec) {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Errorf("worker %s dial: %v", workerID, err)
		return
	}
	defer conn.Close()

	if err := codec.Encode(conn, protocol.Message{Type: protocol.MsgRegister, WorkerID: workerID}, nil); err != nil {
		t.Errorf("worker %s register: %v", workerID, err)
		return
	}
	if _, _, err := codec.Decode(conn); err != nil {
		t.Errorf("worker %s register ack: %v", workerID, err)
		return
	}

	for {
		if err := codec.Encode(conn, protocol.Message{Type: protocol.MsgRequestTask, WorkerID: workerID}, nil); err != nil {
			t.Errorf("worker %s request: %v", workerID, err)
			return
		}
		resp, payload, err := codec.Decode(conn)
		if err != nil {
			t.Errorf("worker %s decode task: %v", workerID, err)
			return
		}
		if resp.Type == protocol.MsgNoTask {
			return
		}
		if resp.Type != protocol.MsgTaskPayload {
			t.Errorf("worker %s unexpected msg type: %s", workerID, resp.Type)
			return
		}

		// Simulate processing and inject path traversal characters to verify sanitization.
		processed := append([]byte("OUT:"), payload...)
		submit := protocol.Message{
			Type:       protocol.MsgSubmitResult,
			WorkerID:   workerID,
			TaskID:     resp.TaskID,
			Filename:   "../../" + resp.Filename,
			DurationMs: 15,
		}
		if err := codec.Encode(conn, submit, processed); err != nil {
			t.Errorf("worker %s submit: %v", workerID, err)
			return
		}
		if _, _, err := codec.Decode(conn); err != nil {
			t.Errorf("worker %s submit ack: %v", workerID, err)
			return
		}
	}
}

func TestCoordinatorServerMultiWorker(t *testing.T) {
	files := map[string][]byte{
		"img1.jpg": []byte("one"),
		"img2.jpg": []byte("two"),
		"img3.png": []byte("three"),
		"img4.png": []byte("four"),
	}
	srv, outDir, cancel := startTestServer(t, files, 50*time.Millisecond, 500*time.Millisecond)
	defer cancel()

	codec := testCodec()
	var wg sync.WaitGroup
	for _, id := range []string{"worker-1", "worker-2"} {
		wg.Add(1)
		go func(wid string) {
			defer wg.Done()
			runMockWorker(t, srv.Addr(), wid, codec)
		}(id)
	}

	select {
	case <-srv.Done():
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for batch completion")
	}
	wg.Wait()

	stats := srv.Stats()
	if stats.DoneTasks != 4 || stats.TotalTasks != 4 {
		t.Fatalf("unexpected stats: %+v", stats)
	}

	for name, orig := range files {
		got, err := os.ReadFile(filepath.Join(outDir, name))
		if err != nil {
			t.Fatalf("read output %s: %v", name, err)
		}
		want := append([]byte("OUT:"), orig...)
		if !bytes.Equal(got, want) {
			t.Fatalf("output mismatch for %s: got %q want %q", name, got, want)
		}
	}
}

func TestCoordinatorServerDisconnectFailover(t *testing.T) {
	files := map[string][]byte{
		"only.jpg": []byte("payload"),
	}
	srv, outDir, cancel := startTestServer(t, files, 50*time.Millisecond, 500*time.Millisecond)
	defer cancel()

	codec := testCodec()

	// Worker 1 grabs the only task and abruptly closes the socket.
	c1, err := net.Dial("tcp", srv.Addr())
	if err != nil {
		t.Fatalf("c1 dial: %v", err)
	}
	_ = codec.Encode(c1, protocol.Message{Type: protocol.MsgRegister, WorkerID: "worker-crash"}, nil)
	_, _, _ = codec.Decode(c1)
	_ = codec.Encode(c1, protocol.Message{Type: protocol.MsgRequestTask, WorkerID: "worker-crash"}, nil)
	taskMsg, _, err := codec.Decode(c1)
	if err != nil || taskMsg.Type != protocol.MsgTaskPayload {
		t.Fatalf("expected task payload for c1, got %+v err=%v", taskMsg, err)
	}

	// Worker 2 starts waiting for work while worker-crash still holds the only task.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		runMockWorker(t, srv.Addr(), "worker-survivor", codec)
	}()

	time.Sleep(30 * time.Millisecond)
	_ = c1.Close()

	select {
	case <-srv.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for failover completion after disconnect")
	}
	wg.Wait()

	got, err := os.ReadFile(filepath.Join(outDir, "only.jpg"))
	if err != nil || string(got) != "OUT:payload" {
		t.Fatalf("expected failover output OUT:payload, got %q err=%v", got, err)
	}
	if srv.Stats().PerWorker["worker-survivor"] != 1 {
		t.Fatalf("expected worker-survivor to finish task, stats=%+v", srv.Stats())
	}
}

func TestCoordinatorServerHeartbeatTimeoutFailover(t *testing.T) {
	files := map[string][]byte{
		"slow.jpg": []byte("frozen"),
	}
	srv, outDir, cancel := startTestServer(t, files, 20*time.Millisecond, 80*time.Millisecond)
	defer cancel()

	codec := testCodec()

	// Worker 1 takes the task and stays connected silently (simulating a frozen node).
	c1, err := net.Dial("tcp", srv.Addr())
	if err != nil {
		t.Fatalf("c1 dial: %v", err)
	}
	defer c1.Close()

	_ = codec.Encode(c1, protocol.Message{Type: protocol.MsgRegister, WorkerID: "worker-frozen"}, nil)
	_, _, _ = codec.Decode(c1)
	_ = codec.Encode(c1, protocol.Message{Type: protocol.MsgRequestTask, WorkerID: "worker-frozen"}, nil)
	taskMsg, _, err := codec.Decode(c1)
	if err != nil || taskMsg.Type != protocol.MsgTaskPayload {
		t.Fatalf("expected task payload for frozen worker, got %+v err=%v", taskMsg, err)
	}

	// Worker 2 connects and picks up the task once heartbeat timeout requeues it.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		runMockWorker(t, srv.Addr(), "worker-healthy", codec)
	}()

	select {
	case <-srv.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for heartbeat timeout failover")
	}
	wg.Wait()

	got, err := os.ReadFile(filepath.Join(outDir, "slow.jpg"))
	if err != nil || string(got) != "OUT:frozen" {
		t.Fatalf("expected failover output OUT:frozen, got %q err=%v", got, err)
	}
	if srv.Stats().PerWorker["worker-healthy"] != 1 {
		t.Fatalf("expected worker-healthy to finish task, stats=%+v", srv.Stats())
	}
	_ = fmt.Sprint(srv.FormatSummary())
}
