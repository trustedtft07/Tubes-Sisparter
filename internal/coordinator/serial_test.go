package coordinator

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func TestSerialRunner(t *testing.T) {
	inDir := t.TempDir()
	outDir := t.TempDir()

	for name, content := range map[string]string{
		"a.jpg":    "alpha",
		"b.png":    "beta",
		"skip.txt": "ignored",
	} {
		if err := os.WriteFile(filepath.Join(inDir, name), []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}

	runner, err := NewSerialRunner(func(input []byte, ops []string) ([]byte, error) {
		return append([]byte("SERIAL:"), input...), nil
	})
	if err != nil {
		t.Fatalf("NewSerialRunner: %v", err)
	}

	res, err := runner.Run(inDir, outDir, []string{"resize"})
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if res.TotalFiles != 2 {
		t.Fatalf("expected 2 processed files, got %d", res.TotalFiles)
	}

	got, err := os.ReadFile(filepath.Join(outDir, "a.jpg"))
	if err != nil || !bytes.Equal(got, []byte("SERIAL:alpha")) {
		t.Fatalf("unexpected output for a.jpg: %q err=%v", got, err)
	}
	if _, err := os.Stat(filepath.Join(outDir, "skip.txt")); !os.IsNotExist(err) {
		t.Fatalf("expected skip.txt to be ignored")
	}
}
