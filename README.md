# Distributed Batch Image Processor

Sistem pemrosesan gambar massal secara terdistribusi menggunakan arsitektur Coordinator-Worker dengan Go dan komunikasi TCP socket native.

## Struktur Proyek

```text
cmd/
  coordinator/   Entry point Coordinator (server pembagi tugas)
  worker/        Entry point Worker (client pemroses gambar)
  serial/        Entry point SerialRunner (pembanding 1 core)
internal/
  protocol/      Definisi pesan dan MessageCodec (TCP framing)
  coordinator/   TaskScheduler, HeartbeatMonitor, CoordinatorServer, SerialRunner
  worker/        WorkerClient dan pool goroutine pemroses
  imageproc/     ImageProcessor (konversi grayscale JPEG/PNG)
testdata/
  input/         Dataset gambar uji
  output/        Hasil pemrosesan (diabaikan git)
```

## Build

```powershell
go build ./...
```

Cross-compile binary Linux (untuk deployment ke server):

```powershell
$env:GOOS="linux"; $env:GOARCH="amd64"
go build -o coordinator ./cmd/coordinator
go build -o worker ./cmd/worker
go build -o serial ./cmd/serial
```

## Menjalankan

```powershell
# Baseline serial (1 core)
go run ./cmd/serial --input ./testdata/input --output ./testdata/output_serial --ops grayscale

# Coordinator
go run ./cmd/coordinator --listen :9000 --input ./testdata/input --output ./testdata/output --ops grayscale

# Worker (jalankan di satu atau beberapa mesin)
go run ./cmd/worker --addr 127.0.0.1:9000 --id worker-1 --concurrency 4
```
