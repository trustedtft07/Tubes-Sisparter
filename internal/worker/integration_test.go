package worker_test

import (
	"bytes"
	"context"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"io"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"sisparter-imgproc/internal/coordinator"
	"sisparter-imgproc/internal/imageproc"
	"sisparter-imgproc/internal/protocol"
	"sisparter-imgproc/internal/worker"
)

func generateSampleJPEGs(t *testing.T, dir string, count int) {
	t.Helper()
	for i := 0; i < count; i++ {
		img := image.NewRGBA(image.Rect(0, 0, 120, 80))
		for y := 0; y < 80; y++ {
			for x := 0; x < 120; x++ {
				img.Set(x, y, color.RGBA{
					R: uint8((x + i*13) % 256),
					G: uint8((y * 3) % 256),
					B: 180,
					A: 255,
				})
			}
		}
		var buf bytes.Buffer
		if err := jpeg.Encode(&buf, img, nil); err != nil {
			t.Fatalf("encode jpeg %d: %v", i, err)
		}
		path := filepath.Join(dir, fmt.Sprintf("img_%02d.jpg", i))
		if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
			t.Fatalf("write jpeg %d: %v", i, err)
		}
	}
}

func startTestCoordinator(t *testing.T, inDir, outDir string) (*coordinator.CoordinatorServer, *bytes.Buffer, context.CancelFunc, <-chan error) {
	t.Helper()

	sched := coordinator.NewTaskScheduler()
	if _, err := sched.LoadBatch(inDir, []string{"grayscale"}); err != nil {
		t.Fatalf("LoadBatch: %v", err)
	}

	var logBuf bytes.Buffer
	var logMu sync.Mutex
	logger := log.New(&lockedWriter{mu: &logMu, w: &logBuf}, "[coordinator] ", 0)

	mon := coordinator.NewHeartbeatMonitor(sched, func(workerID string, requeued int) {
		logger.Printf("worker %s timeout; requeued %d", workerID, requeued)
	})

	srv, err := coordinator.NewCoordinatorServer(coordinator.ServerConfig{
		ListenAddr:        "127.0.0.1:0",
		OutputDir:         outDir,
		HeartbeatInterval: 100 * time.Millisecond,
		HeartbeatTimeout:  600 * time.Millisecond,
		Logger:            logger,
	}, sched, mon, coordinator.Codec{
		Encode: protocol.Encode,
		Decode: protocol.Decode,
	})
	if err != nil {
		t.Fatalf("NewCoordinatorServer: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	srvErr := make(chan error, 1)
	go func() { srvErr <- srv.Start(ctx) }()

	deadline := time.Now().Add(2 * time.Second)
	for srv.Addr() == "" {
		if time.Now().After(deadline) {
			cancel()
			t.Fatal("coordinator did not start listening in time")
		}
		time.Sleep(5 * time.Millisecond)
	}
	return srv, &logBuf, cancel, srvErr
}

type lockedWriter struct {
	mu *sync.Mutex
	w  io.Writer
}

func (lw *lockedWriter) Write(p []byte) (int, error) {
	lw.mu.Lock()
	defer lw.mu.Unlock()
	return lw.w.Write(p)
}

func TestCoordinatorWorkerEndToEndParityAndCleanShutdown(t *testing.T) {
	inDir := t.TempDir()
	outDir := t.TempDir()
	serialDir := t.TempDir()
	const totalImages = 20

	generateSampleJPEGs(t, inDir, totalImages)

	sr, err := coordinator.NewSerialRunner(imageproc.ProcessBytes)
	if err != nil {
		t.Fatalf("NewSerialRunner: %v", err)
	}
	res, err := sr.Run(inDir, serialDir, []string{"grayscale"})
	if err != nil || res.TotalFiles != totalImages {
		t.Fatalf("SerialRunner: files=%d err=%v", res.TotalFiles, err)
	}

	srv, coordLog, cancelSrv, srvErr := startTestCoordinator(t, inDir, outDir)
	defer cancelSrv()

	ctx, cancelWorkers := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelWorkers()

	var wg sync.WaitGroup
	workerErrs := make(chan error, 2)
	for _, id := range []string{"worker-1", "worker-2"} {
		wg.Add(1)
		go func(workerID string) {
			defer wg.Done()
			c, err := worker.NewWorkerClient(worker.Config{
				Addr:              srv.Addr(),
				WorkerID:          workerID,
				Concurrency:       4,
				HeartbeatInterval: 100 * time.Millisecond,
				Logger:            log.New(io.Discard, "", 0),
			})
			if err != nil {
				workerErrs <- err
				return
			}
			if err := c.Run(ctx); err != nil {
				workerErrs <- fmt.Errorf("%s: %w", workerID, err)
			}
		}(id)
	}

	select {
	case <-srv.Done():
	case <-ctx.Done():
		t.Fatal("timed out waiting for batch completion")
	}

	wg.Wait()
	close(workerErrs)
	cancelSrv()
	if err := <-srvErr; err != nil {
		t.Fatalf("coordinator error: %v", err)
	}

	for err := range workerErrs {
		t.Errorf("worker error: %v", err)
	}

	if strings.Contains(coordLog.String(), "decode error") {
		t.Errorf("unexpected decode error in coordinator log:\n%s", coordLog.String())
	}

	for i := 0; i < totalImages; i++ {
		name := fmt.Sprintf("img_%02d.jpg", i)
		distBytes, err := os.ReadFile(filepath.Join(outDir, name))
		if err != nil {
			t.Fatalf("missing distributed output %s: %v", name, err)
		}
		serialBytes, err := os.ReadFile(filepath.Join(serialDir, name))
		if err != nil {
			t.Fatalf("missing serial output %s: %v", name, err)
		}
		if !bytes.Equal(distBytes, serialBytes) {
			t.Errorf("distributed output differs from serial for %s", name)
		}
	}
}

func TestCoordinatorWorkerMidRunFailover(t *testing.T) {
	inDir := t.TempDir()
	outDir := t.TempDir()
	const totalImages = 24

	generateSampleJPEGs(t, inDir, totalImages)

	srv, _, cancelSrv, srvErr := startTestCoordinator(t, inDir, outDir)
	defer cancelSrv()

	w1Ctx, cancelW1 := context.WithCancel(context.Background())
	w2Ctx, cancelW2 := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelW2()

	w1Done := make(chan error, 1)
	w2Done := make(chan error, 1)

	go func() {
		c, err := worker.NewWorkerClient(worker.Config{
			Addr:              srv.Addr(),
			WorkerID:          "worker-crash",
			Concurrency:       2,
			HeartbeatInterval: 100 * time.Millisecond,
			Logger:            log.New(io.Discard, "", 0),
		})
		if err != nil {
			w1Done <- err
			return
		}
		w1Done <- c.Run(w1Ctx)
	}()

	go func() {
		c, err := worker.NewWorkerClient(worker.Config{
			Addr:              srv.Addr(),
			WorkerID:          "worker-survivor",
			Concurrency:       2,
			HeartbeatInterval: 100 * time.Millisecond,
			Logger:            log.New(io.Discard, "", 0),
		})
		if err != nil {
			w2Done <- err
			return
		}
		w2Done <- c.Run(w2Ctx)
	}()

	time.Sleep(10 * time.Millisecond)
	cancelW1()

	select {
	case <-srv.Done():
	case <-w2Ctx.Done():
		t.Fatal("batch did not finish after worker-crash stopped")
	}

	if err := <-w1Done; err != nil {
		t.Errorf("canceled worker returned error: %v", err)
	}
	if err := <-w2Done; err != nil {
		t.Errorf("survivor worker returned error: %v", err)
	}

	cancelSrv()
	if err := <-srvErr; err != nil {
		t.Fatalf("coordinator error: %v", err)
	}

	stats := srv.Stats()
	if stats.DoneTasks != totalImages {
		t.Fatalf("done tasks = %d, want %d", stats.DoneTasks, totalImages)
	}
}
