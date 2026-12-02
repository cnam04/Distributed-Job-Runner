package coordinatorhttp

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"distributed-job-runner/internal/coordinator"
	gitservice "distributed-job-runner/internal/infrastructure/github"
	"distributed-job-runner/internal/job"
	"encoding/json"
	"errors"
	"io"
	"log"
	"mime/multipart"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type handler struct {
	service *coordinator.Service
	uploads chan struct{}
}

func NewHandler(service *coordinator.Service) http.Handler {
	h := &handler{service: service, uploads: make(chan struct{}, 1)}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /jobs", h.submit)
	mux.HandleFunc("GET /jobs/{id}", h.get)
	mux.HandleFunc("GET /jobs/{id}/tasks/{task}/input", h.input)
	mux.HandleFunc("PUT /jobs/{id}/tasks/{task}/output", h.output)
	mux.HandleFunc("GET /jobs/{id}/result", h.result)
	return mux
}

func (h *handler) get(w http.ResponseWriter, r *http.Request) {
	j, err := h.service.Jobs.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(j)
}

// Read deadlines, unlike context timers alone, also interrupt a stalled body.
func (h *handler) transfer(w http.ResponseWriter, r *http.Request) (*http.Request, context.CancelFunc) {
	timeout := h.service.TransferTimeout
	if timeout <= 0 {
		timeout = 4 * time.Hour
	}
	deadline := time.Now().Add(timeout)
	http.NewResponseController(w).SetReadDeadline(deadline)
	ctx, cancel := context.WithDeadline(r.Context(), deadline)
	return r.WithContext(ctx), cancel
}

func (h *handler) submit(w http.ResponseWriter, r *http.Request) {
	if h.service.Artifacts == nil {
		http.Error(w, "artifact storage is unavailable", http.StatusServiceUnavailable)
		return
	}
	// ponytail: one upload at a time; add admission quotas if concurrent ingestion matters.
	select {
	case h.uploads <- struct{}{}:
		defer func() { <-h.uploads }()
	default:
		w.Header().Set("Retry-After", "30")
		http.Error(w, "another dataset is uploading; try again shortly", http.StatusServiceUnavailable)
		return
	}
	r, cancel := h.transfer(w, r)
	defer cancel()
	const overhead = 64 << 10
	limit := h.service.Artifacts.MaxDatasetBytes + overhead
	if r.ContentLength > limit {
		writeError(w, coordinator.ErrArtifactTooLarge)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	reader, err := r.MultipartReader()
	if err != nil {
		http.Error(w, "ordered multipart/form-data is required", http.StatusBadRequest)
		return
	}
	fields := make(map[string]string, 3)
	for _, name := range []string{"repoUrl", "dockerfilePath", "rowsPerChunk"} {
		part, err := reader.NextPart()
		if err != nil || part.FormName() != name || part.FileName() != "" {
			http.Error(w, "expected multipart field "+name+" before dataset", http.StatusBadRequest)
			return
		}
		body, err := io.ReadAll(io.LimitReader(part, 4097))
		if err != nil || len(body) > 4096 {
			http.Error(w, "invalid or oversized metadata", http.StatusBadRequest)
			return
		}
		fields[name] = strings.TrimSpace(string(body))
	}
	if _, _, err := gitservice.ParseGithubLink(fields["repoUrl"]); err != nil {
		http.Error(w, "repoUrl must be a GitHub repository URL", http.StatusBadRequest)
		return
	}
	path := fields["dockerfilePath"]
	if path == "" || !filepath.IsLocal(path) || strings.Contains(path, "\\") {
		http.Error(w, "dockerfilePath must be repository-relative", http.StatusBadRequest)
		return
	}
	rows, err := strconv.Atoi(fields["rowsPerChunk"])
	if err != nil || rows <= 0 {
		http.Error(w, "rowsPerChunk must be a positive integer", http.StatusBadRequest)
		return
	}
	part, err := reader.NextPart()
	if err != nil || part.FormName() != "dataset" || part.FileName() == "" {
		http.Error(w, "dataset must be the final multipart file", http.StatusBadRequest)
		return
	}
	required := r.ContentLength
	if required < 0 {
		required = 0
	}
	if err := h.service.Artifacts.CheckSpace(required); err != nil {
		writeError(w, err)
		return
	}
	j := job.Job{
		ID: rand.Text(), RepoURL: fields["repoUrl"], DockerfilePath: path,
		RowsPerChunk: rows, DatasetName: part.FileName(), ArtifactToken: rand.Text(),
	}
	accepted := false
	defer func() {
		if !accepted {
			if err := h.service.Artifacts.Cleanup(j.ID); err != nil {
				log.Printf("Upload cleanup: job=%s error=%v", j.ID, err)
			}
		}
	}()
	if err := h.service.Artifacts.Partition(r.Context(), &j, part); err != nil {
		writeError(w, err)
		return
	}
	if _, err := reader.NextPart(); !errors.Is(err, io.EOF) {
		http.Error(w, "dataset must be the final multipart part", http.StatusBadRequest)
		return
	}
	// Consume the epilogue too so the complete HTTP body obeys the size limit.
	if _, err := io.Copy(io.Discard, r.Body); err != nil {
		writeError(w, err)
		return
	}
	if err := h.service.Submit(r.Context(), &j); err != nil {
		writeError(w, err)
		return
	}
	accepted = true
	w.Header().Set("Location", "/jobs/"+j.ID)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	json.NewEncoder(w).Encode(j)
}

func (h *handler) task(w http.ResponseWriter, r *http.Request) (*job.Job, *job.Task) {
	j, err := h.service.Jobs.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return nil, nil
	}
	if j.ArtifactToken == "" || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+j.ArtifactToken)) != 1 {
		http.Error(w, "invalid artifact credential", http.StatusUnauthorized)
		return nil, nil
	}
	for i := range j.Tasks {
		if j.Tasks[i].ID == r.PathValue("task") {
			if j.Status != job.StatusRunning || j.Tasks[i].Status != job.TaskRunning {
				http.Error(w, "task is not running", http.StatusConflict)
				return nil, nil
			}
			return j, &j.Tasks[i]
		}
	}
	writeError(w, coordinator.ErrTaskNotFound)
	return nil, nil
}

func (h *handler) input(w http.ResponseWriter, r *http.Request) {
	j, task := h.task(w, r)
	if j != nil {
		serveCSV(w, r, h.service.Artifacts.InputPath(j.ID, task.Index), "input.csv")
	}
}

func (h *handler) output(w http.ResponseWriter, r *http.Request) {
	j, task := h.task(w, r)
	if j == nil {
		return
	}
	r, cancel := h.transfer(w, r)
	defer cancel()
	if r.ContentLength > h.service.Artifacts.MaxTaskOutputBytes {
		writeError(w, coordinator.ErrArtifactTooLarge)
		return
	}
	if err := h.service.Artifacts.StoreOutput(r.Context(), j, task.Index, r.Body); err != nil {
		writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *handler) result(w http.ResponseWriter, r *http.Request) {
	j, err := h.service.Jobs.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	if j.Status != job.StatusCompleted {
		http.Error(w, "result is not ready", http.StatusConflict)
		return
	}
	serveCSV(w, r, h.service.Artifacts.ResultPath(j.ID), "result.csv")
}

func serveCSV(w http.ResponseWriter, r *http.Request, path, name string) {
	file, err := os.Open(path)
	if err != nil {
		writeError(w, err)
		return
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		writeError(w, err)
		return
	}
	if !info.Mode().IsRegular() {
		http.Error(w, "artifact is not a regular file", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/csv; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="`+name+`"`)
	w.Header().Set("Cache-Control", "no-store")
	http.ServeContent(w, r, name, info.ModTime(), file)
}

func writeError(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	var oversized *http.MaxBytesError
	switch {
	case errors.Is(err, coordinator.ErrArtifactTooLarge), errors.As(err, &oversized):
		status = http.StatusRequestEntityTooLarge
	case errors.Is(err, coordinator.ErrStorageFull):
		status = http.StatusInsufficientStorage
	case errors.Is(err, coordinator.ErrInvalidCSV), errors.Is(err, multipart.ErrMessageTooLarge), errors.Is(err, io.ErrUnexpectedEOF):
		status = http.StatusBadRequest
	case errors.Is(err, coordinator.ErrOutputExists):
		status = http.StatusConflict
	case errors.Is(err, coordinator.ErrJobNotFound), errors.Is(err, coordinator.ErrTaskNotFound), errors.Is(err, os.ErrNotExist):
		status = http.StatusNotFound
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded), os.IsTimeout(err):
		status = http.StatusRequestTimeout
	}
	http.Error(w, err.Error(), status)
}
