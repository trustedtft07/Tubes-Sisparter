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
  coordinator/   TaskScheduler, HeartbeatMonitor, CoordinatorServer
  worker/        WorkerClient dan WorkerPool
  imageproc/     ImageProcessor (resize, grayscale, filter, watermark)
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
```
