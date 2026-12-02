package main

import (
	"context"
	dockerservice "distributed-job-runner/internal/infrastructure/docker"
	"distributed-job-runner/internal/transport"
	workerhttp "distributed-job-runner/internal/transport/worker"
	"distributed-job-runner/internal/worker"
	"errors"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/moby/moby/client"
)

func main() {
	addr := flag.String("addr", ":8081", "worker HTTP address")
	concurrency := flag.Int("concurrency", 1, "maximum concurrent jobs")
	transferTimeout := flag.Duration("transfer-timeout", worker.DefaultTransferTimeout, "timeout for each artifact transfer")
	taskTimeout := flag.Duration("task-timeout", worker.DefaultTaskTimeout, "timeout for each job")
	maxInput := flag.Int64("max-input-bytes", worker.DefaultMaxBytes, "maximum input CSV bytes")
	maxOutput := flag.Int64("max-output-bytes", worker.DefaultMaxBytes, "maximum output CSV bytes")
	flag.Parse()
	if err := run(*addr, *concurrency, worker.Service{
		TransferTimeout: *transferTimeout, TaskTimeout: *taskTimeout,
		MaxInputBytes: *maxInput, MaxOutputBytes: *maxOutput,
	}); err != nil {
		log.Fatal(err)
	}
}

func run(addr string, concurrency int, service worker.Service) error {
	if concurrency <= 0 || service.TransferTimeout <= 0 || service.TaskTimeout <= 0 || service.MaxInputBytes <= 0 || service.MaxOutputBytes <= 0 {
		return errors.New("concurrency, timeouts, and byte limits must be positive")
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	log.SetOutput(os.Stdout)
	apiClient, err := client.New(client.FromEnv)
	if err != nil {
		return err
	}
	defer apiClient.Close()
	service.Runner = &dockerservice.Runner{ApiClient: apiClient}
	service.Logs = worker.ConsoleLogSink{}
	service.Tasks = worker.NewWorkerStatusStore()
	log.Printf("Worker listening on %s", addr)
	return transport.Serve(ctx, addr, workerhttp.NewHandler(&service, concurrency))
}
