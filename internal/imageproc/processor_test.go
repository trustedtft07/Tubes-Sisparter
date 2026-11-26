package imageproc

import (
	"bytes"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"io"
	"testing"
)

func TestProcessBytesGrayscalePreservesFormatAndDimensions(t *testing.T) {
	tests := []struct {
		name   string
		format string
		encode func(io.Writer, image.Image) error
	}{
		{name: "PNG", format: "png", encode: png.Encode},
		{name: "JPEG", format: "jpeg", encode: func(w io.Writer, img image.Image) error {
			return jpeg.Encode(w, img, nil)
		}},
	}

	src := image.NewRGBA(image.Rect(0, 0, 2, 1))
	src.Set(0, 0, color.RGBA{R: 255, A: 255})
	src.Set(1, 0, color.RGBA{B: 255, A: 255})

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			var input bytes.Buffer
			if err := test.encode(&input, src); err != nil {
				t.Fatalf("encode input: %v", err)
			}

			output, err := ProcessBytes(input.Bytes(), []string{"grayscale"})
			if err != nil {
				t.Fatalf("ProcessBytes() error = %v", err)
			}

			result, format, err := image.Decode(bytes.NewReader(output))
			if err != nil {
				t.Fatalf("decode output: %v", err)
			}
			if format != test.format {
				t.Errorf("output format = %q, want %q", format, test.format)
			}
			if got, want := result.Bounds(), src.Bounds(); got != want {
				t.Errorf("output bounds = %v, want %v", got, want)
			}

			for x := 0; x < 2; x++ {
				r, g, b, _ := result.At(x, 0).RGBA()
				if r != g || g != b {
					t.Errorf("pixel at x=%d is not grayscale: (%d, %d, %d)", x, r, g, b)
				}
			}
		})
	}
}

func TestProcessBytesWithoutOperationsReturnsCopy(t *testing.T) {
	input := []byte("unchanged")

	output, err := ProcessBytes(input, nil)
	if err != nil {
		t.Fatalf("ProcessBytes() error = %v", err)
	}
	if !bytes.Equal(output, input) {
		t.Fatalf("output = %q, want %q", output, input)
	}
	if len(output) > 0 && &output[0] == &input[0] {
		t.Fatal("output aliases the input buffer")
	}
}

func TestProcessBytesRejectsUnsupportedOperation(t *testing.T) {
	input := encodePNG(t, image.NewRGBA(image.Rect(0, 0, 1, 1)))

	if _, err := ProcessBytes(input, []string{"blur"}); err == nil {
		t.Fatal("ProcessBytes() expected an unsupported-operation error")
	}
}

func TestProcessBytesRejectsInvalidImage(t *testing.T) {
	if _, err := ProcessBytes([]byte("not an image"), []string{"grayscale"}); err == nil {
		t.Fatal("ProcessBytes() expected a decode error")
	}
}

func encodePNG(t *testing.T, img image.Image) []byte {
	t.Helper()

	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("encode PNG: %v", err)
	}
	return buf.Bytes()
}
