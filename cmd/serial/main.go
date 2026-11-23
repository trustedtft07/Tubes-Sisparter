package main

import (
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"sisparter-imgproc/internal/coordinator"
)

func main() {
	inputDir := flag.String("input", "./testdata/input", "directory containing input images")
	outputDir := flag.String("output", "./testdata/output_serial", "directory to write processed images")
	opsFlag := flag.String("ops", "resize,grayscale", "comma-separated image operations")
	flag.Parse()

	var ops []string
	for _, part := range strings.Split(*opsFlag, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			ops = append(ops, trimmed)
		}
	}

	// Replace this stub with imageproc.ProcessBytes once internal/imageproc/processor.go is merged.
	runner, err := coordinator.NewSerialRunner(func(_ []byte, _ []string) ([]byte, error) {
		return nil, errors.New("imageproc.ProcessBytes is not wired yet; merge feat/worker first")
	})
	if err != nil {
		log.Fatalf("init serial runner: %v", err)
	}

	res, err := runner.Run(*inputDir, *outputDir, ops)
	if err != nil {
		log.Fatalf("serial run failed: %v", err)
	}

	fmt.Fprintf(os.Stdout, "Serial complete: %d files | Elapsed: %v | Avg: %.2f ms/file\n",
		res.TotalFiles, res.Elapsed.Round(time.Millisecond), res.AvgMs)
}
