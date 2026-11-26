package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"runtime"
	"syscall"

	"sisparter-imgproc/internal/worker"
)

func main() {
	logger := log.New(os.Stdout, "[worker] ", log.LstdFlags)
	hostname, err := os.Hostname()
	if err != nil {
		logger.Fatalf("get hostname: %v", err)
	}

	addr := flag.String("addr", "127.0.0.1:9000", "Coordinator TCP address")
	workerID := flag.String("id", hostname, "worker identifier")
	concurrency := flag.Int("concurrency", runtime.NumCPU(), "number of tasks to process concurrently")
	flag.Parse()

	client, err := worker.NewWorkerClient(worker.Config{
		Addr:        *addr,
		WorkerID:    *workerID,
		Concurrency: *concurrency,
		Logger:      logger,
	})
	if err != nil {
		logger.Fatalf("configure worker: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	logger.Printf("starting worker %s; coordinator=%s; concurrency=%d", *workerID, *addr, *concurrency)
	if err := client.Run(ctx); err != nil {
		logger.Fatalf("worker stopped with error: %v", err)
	}
	logger.Printf("worker %s stopped", *workerID)
}
