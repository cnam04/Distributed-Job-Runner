package coordinatorhttp_test

import (
	"archive/tar"
	"bytes"
	"context"
	"distributed-job-runner/internal/coordinator"
	"distributed-job-runner/internal/job"
	coordinatorhttp "distributed-job-runner/internal/transport/coordinator"
	workerhttp "distributed-job-runner/internal/transport/worker"
	"distributed-job-runner/internal/worker"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const imageRef = "ghcr.io/example/project:built-image"

type fakeRepo struct {
	t       *testing.T
	cleaned chan struct{}
}

func (r *fakeRepo) GetRepo(ctx context.Context, link string) (string, error) {
	if link != repoURL {
		r.t.Errorf("repository URL = %q", link)
	}
	return "/coordinator-only-repo", ctx.Err()
}

func (r *fakeRepo) CleanupRepo() error {
	close(r.cleaned)
	return nil
}

type fakeBuilder struct {
	t              *testing.T
	builds, pushes atomic.Int32
}

func (b *fakeBuilder) Build(ctx context.Context, path, dockerfile, id string) (string, error) {
	b.builds.Add(1)
	if path != "/coordinator-only-repo" || dockerfile != "Dockerfile" || id == "" {
		b.t.Errorf("build arguments = %q, %q, %q", path, dockerfile, id)
	}
	return imageRef, ctx.Err()
}

func (b *fakeBuilder) Push(ctx context.Context, ref string) error {
	b.pushes.Add(1)
	if ref != imageRef {
		b.t.Errorf("pushed image = %q", ref)
	}
	return ctx.Err()
}

type csvContainer struct {
	records [][]string
	output  []byte
}

// Container files live only in memory; the runner has no coordinator paths.
type csvRunner struct {
	mu               sync.Mutex
	containers       map[string]csvContainer
	created, removed int
	failure          string
	otherOutput      <-chan struct{}
}

func (r *csvRunner) Pull(ctx context.Context, ref string) error {
	if ref != imageRef {
		return fmt.Errorf("unexpected image %q", ref)
	}
	return ctx.Err()
}

func (r *csvRunner) Create(ctx context.Context, ref string) (string, error) {
	if err := r.Pull(ctx, ref); err != nil {
		return "", err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.containers == nil {
		r.containers = make(map[string]csvContainer)
	}
	r.created++
	id := fmt.Sprintf("container-%d", r.created)
	r.containers[id] = csvContainer{}
	return id, nil
}

func (r *csvRunner) CopyTo(ctx context.Context, id, path string, content io.Reader) error {
	if path != "/" {
		return fmt.Errorf("CopyTo destination = %q", path)
	}
	archive := tar.NewReader(content)
	dir, err := archive.Next()
	if err != nil || dir.Name != "data/" || dir.Typeflag != tar.TypeDir || dir.Mode&0o777 != 0o777 {
		return fmt.Errorf("invalid input directory: %+v, %v", dir, err)
	}
	header, err := archive.Next()
	if err != nil || header.Name != "data/input.csv" || header.Typeflag != tar.TypeReg || header.Mode != 0o444 {
		return fmt.Errorf("invalid input file: %+v, %v", header, err)
	}
	records, err := csv.NewReader(archive).ReadAll()
	if err != nil {
		return err
	}
	if len(records) < 2 || !slices.Equal(records[0], []string{"id", "note", "value"}) {
		return fmt.Errorf("invalid CSV chunk: %q", records)
	}
	if _, err := archive.Next(); !errors.Is(err, io.EOF) {
		return fmt.Errorf("unexpected input archive entry: %v", err)
	}
	if _, err := io.Copy(io.Discard, content); err != nil {
		return err
	}
	r.mu.Lock()
	r.containers[id] = csvContainer{records: records}
	r.mu.Unlock()
	return ctx.Err()
}

func (r *csvRunner) Start(ctx context.Context, ids []string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(ids) != 1 {
		return fmt.Errorf("Start IDs = %v", ids)
	}
	c := r.containers[ids[0]]
	var output bytes.Buffer
	w := csv.NewWriter(&output)
	if err := w.Write([]string{"id", "note", "double"}); err != nil {
		return err
	}
	for _, record := range c.records[1:] {
		value, err := strconv.Atoi(record[2])
		if err != nil {
			return err
		}
		if err := w.Write([]string{record[0], strings.ToUpper(record[1]), strconv.Itoa(value * 2)}); err != nil {
			return err
		}
	}
	w.Flush()
	if err := w.Error(); err != nil {
		return err
	}
	c.output = output.Bytes()
	r.containers[ids[0]] = c
	return ctx.Err()
}

func (r *csvRunner) Logs(ctx context.Context, _, jobID string, sink worker.LogSink) error {
	return sink.Write(ctx, jobID, "transformed CSV")
}

func (r *csvRunner) Wait(ctx context.Context, ids []string) error {
	r.mu.Lock()
	c := r.containers[ids[0]]
	r.mu.Unlock()
	if c.records[1][0] == "1" && r.otherOutput != nil {
		select {
		case <-r.otherOutput:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if c.records[1][0] == "3" && r.failure == "nonzero" {
		return &worker.ExitError{ContainerID: ids[0], StatusCode: 17}
	}
	return ctx.Err()
}

func (r *csvRunner) CopyFrom(ctx context.Context, id, path string) (io.ReadCloser, error) {
	if path != "/data/output.csv" {
		return nil, fmt.Errorf("CopyFrom source = %q", path)
	}
	r.mu.Lock()
	c := r.containers[id]
	r.mu.Unlock()
	if c.records[1][0] == "3" && r.failure == "missing output" {
		return nil, fmt.Errorf("output.csv: %w", os.ErrNotExist)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var output bytes.Buffer
	archive := tar.NewWriter(&output)
	if err := archive.WriteHeader(&tar.Header{Name: "output.csv", Typeflag: tar.TypeReg, Mode: 0o600, Size: int64(len(c.output))}); err != nil {
		return nil, err
	}
	if _, err := archive.Write(c.output); err != nil {
		return nil, err
	}
	if err := archive.Close(); err != nil {
		return nil, err
	}
	return io.NopCloser(bytes.NewReader(output.Bytes())), nil
}

func (r *csvRunner) Remove(ctx context.Context, ids []string) error {
	if ctx.Err() != nil {
		return fmt.Errorf("cleanup context is canceled: %w", ctx.Err())
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, id := range ids {
		if _, ok := r.containers[id]; !ok {
			return fmt.Errorf("removed unknown container %q", id)
		}
		delete(r.containers, id)
		r.removed++
	}
	return nil
}

type csvCluster struct {
	ctx       context.Context
	server    *httptest.Server
	artifacts *coordinator.Artifacts
	jobs      *coordinator.MemoryJobStore
	images    *fakeBuilder
	cleaned   chan struct{}
	uploads   chan string
}

func newCSVCluster(t *testing.T, runners ...*csvRunner) *csvCluster {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	c := &csvCluster{
		ctx: ctx, artifacts: newArtifacts(t), jobs: coordinator.NewMemoryJobStore(),
		images: &fakeBuilder{t: t}, cleaned: make(chan struct{}), uploads: make(chan string, 16),
	}
	service := &coordinator.Service{
		NewRepo: func() coordinator.RepoFetcher { return &fakeRepo{t: t, cleaned: c.cleaned} },
		Images:  c.images, Jobs: c.jobs, RunContext: ctx, Artifacts: c.artifacts, TransferTimeout: 2 * time.Second,
	}
	otherOutput := make(chan struct{})
	releaseFirst := sync.OnceFunc(func() { close(otherOutput) })
	for workerID, runner := range runners {
		if len(runners) > 1 {
			runner.otherOutput = otherOutput
		}
		handler := workerhttp.NewHandler(&worker.Service{Runner: runner, TransferTimeout: 2 * time.Second, TaskTimeout: 5 * time.Second})
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			var spec job.JobSpec
			if err != nil || json.Unmarshal(body, &spec) != nil {
				t.Errorf("worker request = %q, err=%v", body, err)
				http.Error(w, "invalid dispatch", http.StatusBadRequest)
				return
			}
			base := service.PublicURL + "/jobs/" + spec.JobID + "/tasks/" + spec.TaskID
			if r.Method != http.MethodPost || r.URL.Path != "/jobs/run" || r.Header.Get("Content-Type") != "application/json" ||
				spec.JobID == "" || spec.TaskID == "" || spec.ImageRef != imageRef || spec.ArtifactToken == "" ||
				spec.InputURL != base+"/input" || spec.OutputURL != base+"/output" ||
				spec.MaxInputBytes != c.artifacts.MaxChunkBytes || spec.MaxOutputBytes != c.artifacts.MaxTaskOutputBytes {
				t.Errorf("invalid HTTP dispatch: %s %s, spec=%+v", r.Method, r.URL, spec)
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			handler.ServeHTTP(w, r)
		}))
		t.Cleanup(server.Close)
		service.Workers = append(service.Workers, &workerhttp.Client{URL: server.URL, HTTP: server.Client(), Log: func(ctx context.Context, jobID, taskID, line string) error {
			return c.jobs.AppendLog(ctx, jobID, workerID, taskID, line)
		}})
	}
	handler := coordinatorhttp.NewHandler(service)
	c.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler.ServeHTTP(w, r)
		if r.Method == http.MethodPut {
			c.uploads <- r.PathValue("task")
			releaseFirst()
		}
	}))
	service.PublicURL = c.server.URL
	t.Cleanup(c.server.Close)
	t.Cleanup(cancel)
	return c
}

func publicJob(t *testing.T, body []byte, token string) job.Job {
	t.Helper()
	if bytes.Contains(bytes.ToLower(body), []byte("artifacttoken")) || token != "" && bytes.Contains(body, []byte(token)) {
		t.Fatalf("artifact credential leaked in public job JSON: %s", body)
	}
	var j job.Job
	if err := json.Unmarshal(body, &j); err != nil {
		t.Fatal(err)
	}
	if j.ArtifactToken != "" {
		t.Fatal("public job contains an artifact token")
	}
	return j
}

func (c *csvCluster) submit(t *testing.T, data string) (job.Job, string) {
	t.Helper()
	parts := csvParts(data)
	parts[0].value, parts[1].value, parts[2].value = " \t"+repoURL+" \n", " Dockerfile\t", " 2 "
	body, contentType := multipartBody(t, parts)
	request, err := http.NewRequestWithContext(c.ctx, http.MethodPost, c.server.URL+"/jobs", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.ContentLength = -1
	request.Header.Set("Content-Type", contentType)
	response, body := httpResponse(t, c.server.Client(), request)
	if response.StatusCode != http.StatusCreated || response.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("submit = %s %s, headers=%v", response.Status, body, response.Header)
	}
	j := publicJob(t, body, "")
	stored, err := c.jobs.Get(c.ctx, j.ID)
	if err != nil || stored.ArtifactToken == "" {
		t.Fatalf("stored job has no artifact credential: %+v, %v", stored, err)
	}
	publicJob(t, body, stored.ArtifactToken)
	if j.ID == "" || j.RepoURL != repoURL || j.DockerfilePath != "Dockerfile" || j.Status != job.StatusQueued || j.ImageRef != "" || j.Error != "" ||
		j.DatasetName != "dataset.csv" || j.DatasetBytes != int64(len(data)) || j.RowsPerChunk != 2 || response.Header.Get("Location") != "/jobs/"+j.ID {
		t.Fatalf("created job = %+v, headers=%v", j, response.Header)
	}
	ids := make(map[string]bool)
	for i, task := range j.Tasks {
		if task.ID == "" || ids[task.ID] || task.JobID != j.ID || task.Index != i || task.Status != job.TaskPending {
			t.Fatalf("invalid created task: %+v", task)
		}
		ids[task.ID] = true
	}
	return j, stored.ArtifactToken
}

func (c *csvCluster) terminalJob(t *testing.T, id, token string) job.Job {
	t.Helper()
	var j job.Job
	waitUntil(t, c.ctx, "terminal job status", func() bool {
		request, err := http.NewRequestWithContext(c.ctx, http.MethodGet, c.server.URL+"/jobs/"+id, nil)
		if err != nil {
			t.Fatal(err)
		}
		response, body := httpResponse(t, c.server.Client(), request)
		if response.StatusCode != http.StatusOK || response.Header.Get("Content-Type") != "application/json" {
			t.Fatalf("GET job = %s %s", response.Status, body)
		}
		j = publicJob(t, body, token)
		return j.Status == job.StatusCompleted || j.Status == job.StatusFailed
	})
	return j
}

func TestHTTPChunkedCSVJobLifecycle(t *testing.T) {
	runners := []*csvRunner{{}, {}}
	c := newCSVCluster(t, runners...)
	const input = "id,note,value\r\n1,\"comma, note\",2\r\n2,\"a \"\"quoted\"\" note\",3\r\n3,\"embedded\r\nnewline\",4\r\n4,plain,5\r\n5,last,6\r\n6,\"more, commas\",7\r\n7,end,8\r\n"
	const want = "id,note,double\n1,\"COMMA, NOTE\",4\n2,\"A \"\"QUOTED\"\" NOTE\",6\n3,\"EMBEDDED\nNEWLINE\",8\n4,PLAIN,10\n5,LAST,12\n6,\"MORE, COMMAS\",14\n7,END,16\n"
	created, token := c.submit(t, input)
	j := c.terminalJob(t, created.ID, token)
	if j.Status != job.StatusCompleted || j.Error != "" || j.ImageRef != imageRef || len(j.Tasks) != 4 || len(j.WorkerLogs) != 2 {
		t.Fatalf("terminal job = %+v", j)
	}
	for _, task := range j.Tasks {
		if task.Status != job.TaskCompleted || task.Error != "" {
			t.Errorf("terminal task = %+v", task)
		}
	}
	logged := make(map[string]bool)
	for _, logs := range j.WorkerLogs {
		if len(logs.Tasks) == 0 {
			t.Errorf("worker %d received no chunks", logs.WorkerID)
		}
		for _, task := range logs.Tasks {
			if !strings.Contains(task.Logs, "["+j.ID+"] transformed CSV") || logged[task.TaskID] {
				t.Errorf("invalid/duplicate task log: %+v", task)
			}
			logged[task.TaskID] = true
		}
	}
	if len(logged) != len(j.Tasks) {
		t.Errorf("logged tasks = %v", logged)
	}
	if len(c.uploads) != 4 {
		t.Fatalf("output uploads = %d, want 4", len(c.uploads))
	}
	if first := <-c.uploads; first == "" || first == j.Tasks[0].ID {
		t.Fatalf("outputs were not uploaded out of input order: first task = %q", first)
	}
	resultURL := c.server.URL + "/jobs/" + j.ID + "/result"
	for _, tc := range []struct {
		name, method, byteRange, body string
		status                        int
	}{
		{"complete", http.MethodGet, "", want, http.StatusOK},
		{"HEAD", http.MethodHead, "", "", http.StatusOK},
		{"Range", http.MethodGet, "bytes=3-18", want[3:19], http.StatusPartialContent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request, err := http.NewRequestWithContext(c.ctx, tc.method, resultURL, nil)
			if err != nil {
				t.Fatal(err)
			}
			request.Header.Set("Range", tc.byteRange)
			response, body := httpResponse(t, c.server.Client(), request)
			if response.StatusCode != tc.status || string(body) != tc.body || response.Header.Get("Content-Type") != "text/csv; charset=utf-8" ||
				response.Header.Get("Content-Disposition") != `attachment; filename="result.csv"` || response.Header.Get("Cache-Control") != "no-store" || response.Header.Get("Accept-Ranges") != "bytes" {
				t.Fatalf("result = %s %q, headers=%v", response.Status, body, response.Header)
			}
			if tc.byteRange != "" {
				if response.Header.Get("Content-Range") != fmt.Sprintf("bytes 3-18/%d", len(want)) || response.ContentLength != 16 {
					t.Errorf("range headers = %v", response.Header)
				}
			} else if response.ContentLength != int64(len(want)) {
				t.Errorf("result length = %d, want %d", response.ContentLength, len(want))
			}
			if tc.method == http.MethodGet && tc.byteRange == "" {
				records, err := csv.NewReader(bytes.NewReader(body)).ReadAll()
				if err != nil || len(records) != 8 || strings.Count(string(body), "id,note,double\n") != 1 {
					t.Errorf("result has missing/duplicate rows or headers: %q, err=%v", records, err)
				}
			}
		})
	}
	entries, err := os.ReadDir(filepath.Join(c.artifacts.Root, j.ID))
	if err != nil || len(entries) != 1 || entries[0].Name() != "result.csv" {
		t.Errorf("completed job retained chunks or partial files: %v, err=%v", entries, err)
	}
	select {
	case <-c.cleaned:
	case <-c.ctx.Done():
		t.Fatal("source repository was not cleaned")
	}
	if c.images.builds.Load() != 1 || c.images.pushes.Load() != 1 {
		t.Errorf("builds/pushes = %d/%d, want 1/1", c.images.builds.Load(), c.images.pushes.Load())
	}
	for i, runner := range runners {
		runner.mu.Lock()
		if runner.created == 0 || runner.created != runner.removed || len(runner.containers) != 0 {
			t.Errorf("worker %d containers: created=%d removed=%d active=%d", i, runner.created, runner.removed, len(runner.containers))
		}
		runner.mu.Unlock()
	}
}

func TestHTTPCSVWorkerFailureCleanup(t *testing.T) {
	for _, failure := range []string{"nonzero", "missing output"} {
		t.Run(failure, func(t *testing.T) {
			runner := &csvRunner{failure: failure}
			c := newCSVCluster(t, runner)
			created, token := c.submit(t, "id,note,value\n1,one,1\n2,two,2\n3,three,3\n4,four,4\n5,five,5\n")
			j := c.terminalJob(t, created.ID, token)
			message := "exited with status 17"
			if failure == "missing output" {
				message = "output.csv"
			}
			if j.Status != job.StatusFailed || !strings.Contains(j.Error, message) || len(j.Tasks) != 3 ||
				j.Tasks[0].Status != job.TaskCompleted || j.Tasks[1].Status != job.TaskFailed || !strings.Contains(j.Tasks[1].Error, message) || j.Tasks[2].Status != job.TaskPending {
				t.Fatalf("failed job = %+v", j)
			}
			waitUntil(t, c.ctx, "failed job artifact cleanup", func() bool {
				_, err := os.Stat(filepath.Join(c.artifacts.Root, j.ID))
				return errors.Is(err, os.ErrNotExist)
			})
			assertEmpty(t, c.artifacts.Root)
			request, err := http.NewRequestWithContext(c.ctx, http.MethodGet, c.server.URL+"/jobs/"+j.ID+"/result", nil)
			if err != nil {
				t.Fatal(err)
			}
			response, body := httpResponse(t, c.server.Client(), request)
			if response.StatusCode != http.StatusConflict || !strings.Contains(string(body), "not ready") {
				t.Errorf("failed job result = %s %q", response.Status, body)
			}
			select {
			case <-c.cleaned:
			case <-c.ctx.Done():
				t.Fatal("failed job did not clean its repository")
			}
			if len(c.uploads) != 1 {
				t.Errorf("failure uploaded output: uploads=%d, want only the successful first chunk", len(c.uploads))
			}
			runner.mu.Lock()
			defer runner.mu.Unlock()
			if runner.created != 2 || runner.removed != 2 || len(runner.containers) != 0 {
				t.Errorf("failed worker containers: created=%d removed=%d active=%d", runner.created, runner.removed, len(runner.containers))
			}
		})
	}
}
