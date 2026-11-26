package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"sisparter-imgproc/internal/coordinator"
	"sisparter-imgproc/internal/imageproc"
)

func main() {
	inputDir := flag.String("input", "./testdata/input", "directory containing input images")
	outputDir := flag.String("output", "./testdata/output_serial", "directory to write processed images")
	opsFlag := flag.String("ops", "grayscale", "comma-separated image operations")
	flag.Parse()

	var ops []string
	for _, part := range strings.Split(*opsFlag, ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			ops = append(ops, trimmed)
		}
	}

	runner, err := coordinator.NewSerialRunner(imageproc.ProcessBytes)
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
