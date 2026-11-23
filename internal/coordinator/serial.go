package coordinator

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"
)

type ProcessFunc func(input []byte, ops []string) ([]byte, error)

type SerialResult struct {
	TotalFiles int
	Elapsed    time.Duration
	AvgMs      float64
}

type SerialRunner struct {
	process ProcessFunc
}

func NewSerialRunner(process ProcessFunc) (*SerialRunner, error) {
	if process == nil {
		return nil, errors.New("process function is required")
	}
	return &SerialRunner{process: process}, nil
}

func (r *SerialRunner) Run(inputDir, outputDir string, ops []string) (SerialResult, error) {
	// Pin baseline execution to a single OS thread for a fair serial comparison.
	prevProcs := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prevProcs)

	entries, err := os.ReadDir(inputDir)
	if err != nil {
		return SerialResult{}, fmt.Errorf("read input dir: %w", err)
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

	if outputDir != "" {
		if err := os.MkdirAll(outputDir, 0o755); err != nil {
			return SerialResult{}, fmt.Errorf("create output dir: %w", err)
		}
	}

	start := time.Now()
	for _, name := range filenames {
		inPath := filepath.Join(inputDir, name)
		raw, err := os.ReadFile(inPath)
		if err != nil {
			return SerialResult{}, fmt.Errorf("read %s: %w", name, err)
		}

		processed, err := r.process(raw, ops)
		if err != nil {
			return SerialResult{}, fmt.Errorf("process %s: %w", name, err)
		}

		if outputDir != "" {
			outPath := filepath.Join(outputDir, filepath.Base(name))
			if err := os.WriteFile(outPath, processed, 0o644); err != nil {
				return SerialResult{}, fmt.Errorf("write %s: %w", name, err)
			}
		}
	}
	elapsed := time.Since(start)

	avgMs := 0.0
	if len(filenames) > 0 {
		avgMs = float64(elapsed.Milliseconds()) / float64(len(filenames))
	}

	return SerialResult{
		TotalFiles: len(filenames),
		Elapsed:    elapsed,
		AvgMs:      avgMs,
	}, nil
}
