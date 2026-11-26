package worker

import (
	"bytes"
	"context"
	"errors"
	"image"
	"image/color"
	"image/png"
	"io"
	"log"
	"net"
	"testing"
	"time"

	"sisparter-imgproc/internal/protocol"
)

func TestWorkerClientProcessesAndSubmitsTask(t *testing.T) {
	input := encodeTestPNG(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer listener.Close()

	serverErr := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			serverErr <- err
			return
		}
		defer conn.Close()

		msg, _, err := protocol.Decode(conn)
		if err != nil {
			serverErr <- err
			return
		}
		if msg.Type != protocol.MsgRegister || msg.WorkerID != "test-worker" {
			serverErr <- errors.New("worker sent an invalid registration")
			return
		}
		if err := protocol.Encode(conn, protocol.Message{Type: protocol.MsgAck}, nil); err != nil {
			serverErr <- err
			return
		}

		taskSent := false
		for {
			msg, payload, err := protocol.Decode(conn)
			if err != nil {
				serverErr <- err
				return
			}
			switch msg.Type {
			case protocol.MsgHeartbeat:
				if err := protocol.Encode(conn, protocol.Message{Type: protocol.MsgAck}, nil); err != nil {
					serverErr <- err
					return
				}
			case protocol.MsgRequestTask:
				if !taskSent {
					taskSent = true
					if err := protocol.Encode(conn, protocol.Message{
						Type:     protocol.MsgTaskPayload,
						TaskID:   "task-1",
						Filename: "input.png",
						Ops:      []string{"grayscale"},
					}, input); err != nil {
						serverErr <- err
						return
					}
				} else {
					if err := protocol.Encode(conn, protocol.Message{Type: protocol.MsgNoTask}, nil); err != nil {
						serverErr <- err
						return
					}
					serverErr <- nil
					return
				}
			case protocol.MsgSubmitResult:
				if msg.TaskID != "task-1" || msg.Filename != "input.png" || len(payload) == 0 {
					serverErr <- errors.New("worker submitted an invalid task result")
					return
				}
				result, _, err := image.Decode(bytes.NewReader(payload))
				if err != nil {
					serverErr <- err
					return
				}
				r, g, b, _ := result.At(0, 0).RGBA()
				if r != g || g != b {
					serverErr <- errors.New("worker result is not grayscale")
					return
				}
				if err := protocol.Encode(conn, protocol.Message{Type: protocol.MsgAck, TaskID: msg.TaskID}, nil); err != nil {
					serverErr <- err
					return
				}
			default:
				serverErr <- errors.New("worker sent an unexpected message")
				return
			}
		}
	}()

	client, err := NewWorkerClient(Config{
		Addr:              listener.Addr().String(),
		WorkerID:          "test-worker",
		Concurrency:       1,
		HeartbeatInterval: 10 * time.Millisecond,
		Logger:            log.New(io.Discard, "", 0),
	})
	if err != nil {
		t.Fatalf("NewWorkerClient() error = %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Run(ctx); err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	select {
	case err := <-serverErr:
		if err != nil {
			t.Fatalf("fake coordinator: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("fake coordinator did not finish")
	}
}

func encodeTestPNG(t *testing.T) []byte {
	t.Helper()

	img := image.NewRGBA(image.Rect(0, 0, 1, 1))
	img.Set(0, 0, color.RGBA{R: 255, A: 255})
	var output bytes.Buffer
	if err := png.Encode(&output, img); err != nil {
		t.Fatalf("encode test image: %v", err)
	}
	return output.Bytes()
}
