package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"sisparter-imgproc/internal/coordinator"
	"sisparter-imgproc/internal/protocol"
)

func main() {
	listenAddr := flag.String("listen", ":9000", "TCP address to listen on")
	inputDir := flag.String("input", "./testdata/input", "directory containing input images")
	outputDir := flag.String("output", "./testdata/output", "directory to write processed images")
	opsFlag := flag.String("ops", "grayscale", "comma-separated image operations")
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

	server, err := coordinator.NewCoordinatorServer(coordinator.ServerConfig{
		ListenAddr:        *listenAddr,
		OutputDir:         *outputDir,
		HeartbeatInterval: *hbInterval,
		HeartbeatTimeout:  *hbTimeout,
		Logger:            logger,
	}, scheduler, monitor, coordinator.Codec{
		Encode: protocol.Encode,
		Decode: protocol.Decode,
	})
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
