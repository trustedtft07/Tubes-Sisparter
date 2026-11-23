package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"sisparter-imgproc/internal/coordinator"
	"sisparter-imgproc/internal/protocol"
)

const (
	maxHeaderSize  = 64 * 1024        // 64 KiB
	maxPayloadSize = 50 * 1024 * 1024 // 50 MiB
)

func main() {
	listenAddr := flag.String("listen", ":9000", "TCP address to listen on")
	inputDir := flag.String("input", "./testdata/input", "directory containing input images")
	outputDir := flag.String("output", "./testdata/output", "directory to write processed images")
	opsFlag := flag.String("ops", "resize,grayscale", "comma-separated image operations")
	hbInterval := flag.Duration("hb-interval", 1*time.Second, "heartbeat check interval")
	hbTimeout := flag.Duration("hb-timeout", 5*time.Second, "worker heartbeat timeout")
	flag.Parse()

	ops := parseOps(*opsFlag)
	logger := log.New(os.Stdout, "[coordinator] ", log.LstdFlags)

	scheduler := coordinator.NewTaskScheduler()
	count, err := scheduler.LoadBatch(*inputDir, ops)
	if err != nil {
		logger.Fatalf("failed to load input batch: %v", err)
	}
	if count == 0 {
		logger.Fatalf("no .jpg/.jpeg/.png files found in %s", *inputDir)
	}

	monitor := coordinator.NewHeartbeatMonitor(scheduler, func(workerID string, requeued int) {
		logger.Printf("worker %s heartbeat timeout; requeued %d task(s)", workerID, requeued)
	})

	// Replace defaultCodec() with protocol.Encode/protocol.Decode once internal/protocol/codec.go is merged.
	server, err := coordinator.NewCoordinatorServer(coordinator.ServerConfig{
		ListenAddr:        *listenAddr,
		OutputDir:         *outputDir,
		HeartbeatInterval: *hbInterval,
		HeartbeatTimeout:  *hbTimeout,
		Logger:            logger,
	}, scheduler, monitor, defaultCodec())
	if err != nil {
		logger.Fatalf("failed to initialize server: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		<-server.Done()
		fmt.Print("\n" + server.FormatSummary())
		// Brief grace period so workers receive final ACK/NO_TASK before listener closes.
		time.Sleep(300 * time.Millisecond)
		stop()
	}()

	if err := server.Start(ctx); err != nil {
		logger.Fatalf("server error: %v", err)
	}
}

func parseOps(raw string) []string {
	var ops []string
	for _, part := range strings.Split(raw, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			ops = append(ops, trimmed)
		}
	}
	return ops
}

func defaultCodec() coordinator.Codec {
	return coordinator.Codec{
		Encode: func(w io.Writer, msg protocol.Message, payload []byte) error {
			msg.PayloadSize = len(payload)
			hdr, err := json.Marshal(msg)
			if err != nil {
				return err
			}
			if len(hdr) > maxHeaderSize {
				return fmt.Errorf("header too large: %d bytes", len(hdr))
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
			if hdrLen == 0 || hdrLen > maxHeaderSize {
				return protocol.Message{}, nil, fmt.Errorf("invalid header length: %d", hdrLen)
			}
			hdr := make([]byte, hdrLen)
			if _, err := io.ReadFull(r, hdr); err != nil {
				return protocol.Message{}, nil, err
			}
			var msg protocol.Message
			if err := json.Unmarshal(hdr, &msg); err != nil {
				return protocol.Message{}, nil, err
			}
			if msg.PayloadSize < 0 || msg.PayloadSize > maxPayloadSize {
				return protocol.Message{}, nil, errors.New("invalid payload size")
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
