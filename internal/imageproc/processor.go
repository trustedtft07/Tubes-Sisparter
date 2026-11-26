package imageproc

import (
	"bytes"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
)

// ToGrayscale converts an image to grayscale while preserving its bounds.
func ToGrayscale(img image.Image) *image.NRGBA {
	bounds := img.Bounds()
	grayscale := image.NewNRGBA(bounds)

	for y := bounds.Min.Y; y < bounds.Max.Y; y++ {
		for x := bounds.Min.X; x < bounds.Max.X; x++ {
			pixel := color.NRGBAModel.Convert(img.At(x, y)).(color.NRGBA)
			luminance := uint8((299*uint32(pixel.R) + 587*uint32(pixel.G) + 114*uint32(pixel.B) + 500) / 1000)
			grayscale.SetNRGBA(x, y, color.NRGBA{
				R: luminance,
				G: luminance,
				B: luminance,
				A: pixel.A,
			})
		}
	}

	return grayscale
}

// ProcessBytes applies the requested image operations and encodes the result
// using the input image's original format.
func ProcessBytes(inputBytes []byte, ops []string) ([]byte, error) {
	if len(ops) == 0 {
		return bytes.Clone(inputBytes), nil
	}

	for _, op := range ops {
		if op != "grayscale" {
			return nil, fmt.Errorf("unsupported image operation %q", op)
		}
	}

	img, format, err := image.Decode(bytes.NewReader(inputBytes))
	if err != nil {
		return nil, fmt.Errorf("decode input image: %w", err)
	}

	result := img
	for range ops {
		result = ToGrayscale(result)
	}

	var output bytes.Buffer
	switch format {
	case "jpeg":
		err = jpeg.Encode(&output, result, nil)
	case "png":
		err = png.Encode(&output, result)
	default:
		return nil, fmt.Errorf("unsupported image format %q", format)
	}
	if err != nil {
		return nil, fmt.Errorf("encode output image: %w", err)
	}

	return output.Bytes(), nil
}
