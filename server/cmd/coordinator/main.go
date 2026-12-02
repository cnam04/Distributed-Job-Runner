package main

import (
	"context"
	"distributed-job-runner/internal/coordinator"
	dockerservice "distributed-job-runner/internal/infrastructure/docker"
	gitservice "distributed-job-runner/internal/infrastructure/github"
	"distributed-job-runner/internal/transport"
	coordinatorhttp "distributed-job-runner/internal/transport/coordinator"
	workerhttp "distributed-job-runner/internal/transport/worker"
	"errors"
	"flag"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/moby/moby/client"
)

func main() {
	coordinatorAddrInput := flag.String("addr", ":3000", "coordinator HTTP address")
	workerURLInput := flag.String(
		"worker-url",
		"http://localhost:8081",
		"worker HTTP URL. For many, separate with a comma. Ex: (http://localhost:8081,http://localhost:8082,http://localhost:8083)",
	)
	publicURL := flag.String("public-url", "http://localhost:3000", "coordinator HTTP(S) base URL reachable by workers")
	artifactDir := flag.String("artifact-dir", "./artifacts", "disk-backed directory for per-run CSV storage")
	maxDataset := flag.Int64("max-dataset-bytes", 20<<30, "maximum uploaded dataset bytes")
	maxChunk := flag.Int64("max-chunk-bytes", 4<<30, "maximum encoded input CSV bytes per task")
	maxOutput := flag.Int64("max-task-output-bytes", 4<<30, "maximum CSV output bytes per task")
	maxTotalOutput := flag.Int64("max-total-output-bytes", 20<<30, "maximum aggregate CSV output bytes per job")
	maxTasks := flag.Int("max-tasks", 10000, "maximum partitions per dataset")
	transferTimeout := flag.Duration("transfer-timeout", 4*time.Hour, "maximum upload duration")
	flag.Parse()

	// get all worker addresses
	workerUrls := parseWorkers(workerURLInput)

	u, err := url.Parse(*publicURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Path != "" && u.Path != "/" {
		log.Fatal("public-url must be an HTTP(S) origin reachable by workers")
	}
	if *maxDataset <= 0 || *maxDataset > (1<<63-1)-(64<<10) || *maxChunk <= 0 || *maxOutput <= 0 || *maxTotalOutput <= 0 || *maxTasks <= 0 || *transferTimeout <= 0 {
		log.Fatal("byte limits, max-tasks, and transfer-timeout must be positive and within int64 range")
	}
	artifacts, err := coordinator.NewArtifacts(*artifactDir)
	if err != nil {
		log.Fatal(err)
	}
	artifacts.MaxDatasetBytes, artifacts.MaxChunkBytes = *maxDataset, *maxChunk
	artifacts.MaxTaskOutputBytes, artifacts.MaxTotalOutputBytes = *maxOutput, *maxTotalOutput
	artifacts.MaxTasks = *maxTasks
	if err := run(*coordinatorAddrInput, workerUrls, &coordinator.Service{
		PublicURL: *publicURL, Artifacts: artifacts, TransferTimeout: *transferTimeout,
	}); err != nil {
		log.Fatal(err)
	}
}

func run(addr string, workerURLs []string, service *coordinator.Service) error {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if len(workerURLs) == 0 {
		return errors.New("at least one worker is required")
	}
	// Job metadata is process-local, so results have the same lifetime. A private
	// run directory avoids deleting another coordinator's files during cleanup.
	root, err := os.MkdirTemp(service.Artifacts.Root, "run-")
	if err != nil {
		return err
	}
	defer func() {
		if err := os.RemoveAll(root); err != nil {
			log.Printf("Artifact cleanup: %v", err)
		}
	}()
	service.Artifacts.Root = root
	apiClient, err := client.New(client.FromEnv)
	if err != nil {
		return err
	}
	defer apiClient.Close()
	jobs := coordinator.NewMemoryJobStore()
	service.NewRepo = func() coordinator.RepoFetcher { return &gitservice.JobRepo{} }
	service.Images = &dockerservice.Builder{ApiClient: apiClient}
	service.Workers = newWorkers(workerURLs, jobs)
	service.Jobs, service.RunContext = jobs, ctx
	log.Printf("Coordinator listening on %s", addr)
	log.Printf("CSV artifacts: %s; worker-facing URL: %s", root, service.PublicURL)
	for i, url := range workerURLs {
		log.Printf("Worker %d: %s ", i, url)
	}
	log.Println()

	err = transport.Serve(ctx, addr, coordinatorhttp.NewHandler(service))
	cancel()
	service.Wait()
	return err
}

func newWorkers(workerUrls []string, jobs *coordinator.MemoryJobStore) []coordinator.WorkerClient {
	var workerClients []coordinator.WorkerClient
	for workerID, url := range workerUrls {
		workerClients = append(workerClients, &workerhttp.Client{
			URL:  url,
			HTTP: &http.Client{},
			Log: func(ctx context.Context, jobID, taskID, line string) error {
				return jobs.AppendLog(ctx, jobID, workerID, taskID, line)
			},
		})
	}
	return workerClients
}

func parseWorkers(urlList *string) []string {
	workerUrls := strings.Split(*urlList, ",")

	for _, w := range workerUrls {
		u, err := url.Parse(w)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			log.Fatal("worker-url must be an HTTP base URL")
		}
	}

	return workerUrls
}
