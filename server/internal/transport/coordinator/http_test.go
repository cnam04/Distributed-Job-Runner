package coordinatorhttp_test

import (
	"bytes"
	"context"
	"distributed-job-runner/internal/coordinator"
	"distributed-job-runner/internal/job"
	coordinatorhttp "distributed-job-runner/internal/transport/coordinator"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const repoURL = "https://github.com/example/project"

type uploadPart struct{ name, filename, value string }

func csvParts(data string) []uploadPart {
	return []uploadPart{
		{name: "repoUrl", value: repoURL},
		{name: "dockerfilePath", value: "Dockerfile"},
		{name: "rowsPerChunk", value: "2"},
		{name: "dataset", filename: "dataset.csv", value: data},
	}
}

func multipartBody(t *testing.T, parts []uploadPart) ([]byte, string) {
	t.Helper()
	var body bytes.Buffer
	w := multipart.NewWriter(&body)
	for _, part := range parts {
		var dst io.Writer
		var err error
		if part.filename == "" {
			dst, err = w.CreateFormField(part.name)
		} else {
			dst, err = w.CreateFormFile(part.name, part.filename)
		}
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.WriteString(dst, part.value); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return body.Bytes(), w.FormDataContentType()
}

func newArtifacts(t *testing.T) *coordinator.Artifacts {
	t.Helper()
	a, err := coordinator.NewArtifacts(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	a.MaxDatasetBytes, a.MaxChunkBytes = 1024, 512
	a.MaxTaskOutputBytes, a.MaxTotalOutputBytes, a.MaxTasks = 1024, 4096, 16
	return a
}

func assertEmpty(t *testing.T, path string) {
	t.Helper()
	entries, err := os.ReadDir(path)
	if err != nil || len(entries) != 0 {
		t.Fatalf("artifacts left in %s: %v, err=%v", path, entries, err)
	}
}

func assertMissing(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("artifact %s exists or cannot be checked: %v", path, err)
	}
}

func waitUntil(t *testing.T, ctx context.Context, description string, ready func() bool) {
	t.Helper()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for !ready() {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("waiting for %s: %v", description, ctx.Err())
		}
	}
}

func httpResponse(t *testing.T, client *http.Client, request *http.Request) (*http.Response, []byte) {
	t.Helper()
	response, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(response.Body)
	response.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	return response, body
}

type failingStore struct {
	coordinator.JobStore
	err     error
	creates atomic.Int32
	gets    []string
}

func (s *failingStore) Create(context.Context, *job.Job) error {
	s.creates.Add(1)
	return s.err
}

func (s *failingStore) Get(_ context.Context, id string) (*job.Job, error) {
	s.gets = append(s.gets, id)
	return nil, s.err
}

func rejectingHandler(a *coordinator.Artifacts, store *failingStore) http.Handler {
	return coordinatorhttp.NewHandler(&coordinator.Service{
		Artifacts: a, Jobs: store, Workers: []coordinator.WorkerClient{nil}, PublicURL: "http://coordinator.invalid",
	})
}

func checkRejectedUpload(t *testing.T, parts []uploadPart, want int, message string) {
	t.Helper()
	a := newArtifacts(t)
	store := &failingStore{err: errors.New("invalid upload reached job creation")}
	body, contentType := multipartBody(t, parts)
	request := httptest.NewRequest(http.MethodPost, "/jobs", bytes.NewReader(body))
	request.Header.Set("Content-Type", contentType)
	response := httptest.NewRecorder()
	rejectingHandler(a, store).ServeHTTP(response, request)
	if response.Code != want || !strings.Contains(response.Body.String(), message) {
		t.Errorf("response = %d %q, want %d containing %q", response.Code, response.Body.String(), want, message)
	}
	if store.creates.Load() != 0 || response.Header().Get("Location") != "" {
		t.Errorf("invalid upload created a job: creates=%d Location=%q", store.creates.Load(), response.Header().Get("Location"))
	}
	assertEmpty(t, a.Root)
}

func TestPostJobsRequiresMultipart(t *testing.T) {
	for _, tc := range []struct{ name, contentType, body string }{
		{"empty", "", ""},
		{"stale JSON", "application/json", `{"repoUrl":"` + repoURL + `","dockerfilePath":"Dockerfile"}`},
		{"missing boundary", "multipart/form-data", ""},
		{"broken multipart", "multipart/form-data; boundary=broken", "--broken\r\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newArtifacts(t)
			store := &failingStore{err: errors.New("invalid request reached service")}
			request := httptest.NewRequest(http.MethodPost, "/jobs", strings.NewReader(tc.body))
			request.Header.Set("Content-Type", tc.contentType)
			response := httptest.NewRecorder()
			rejectingHandler(a, store).ServeHTTP(response, request)
			if response.Code != http.StatusBadRequest || store.creates.Load() != 0 {
				t.Errorf("response = %d %q, creates=%d", response.Code, response.Body.String(), store.creates.Load())
			}
			assertEmpty(t, a.Root)
		})
	}
	t.Run("storage unavailable", func(t *testing.T) {
		response := httptest.NewRecorder()
		coordinatorhttp.NewHandler(&coordinator.Service{}).ServeHTTP(response, httptest.NewRequest(http.MethodPost, "/jobs", nil))
		if response.Code != http.StatusServiceUnavailable {
			t.Fatalf("response = %d %q", response.Code, response.Body.String())
		}
	})
}

func TestSmallUnknownLengthUploadDoesNotReserveMaximum(t *testing.T) {
	a := newArtifacts(t)
	a.MaxDatasetBytes = 1 << 62
	store := &failingStore{err: errors.New("job creation reached")}
	body, contentType := multipartBody(t, csvParts("value\n1\n"))
	request := httptest.NewRequest(http.MethodPost, "/jobs", bytes.NewReader(body))
	request.ContentLength = -1
	request.Header.Set("Content-Type", contentType)
	response := httptest.NewRecorder()
	rejectingHandler(a, store).ServeHTTP(response, request)
	if response.Code != http.StatusInternalServerError || store.creates.Load() != 1 || !strings.Contains(response.Body.String(), store.err.Error()) {
		t.Fatalf("small chunked upload rejected before creation: %d %s", response.Code, response.Body.String())
	}
	assertEmpty(t, a.Root)
}

func TestPostJobsMetadataValidation(t *testing.T) {
	for _, tc := range []struct{ name, field, value, message string }{
		{"blank repository", "repoUrl", " \t", "GitHub repository URL"},
		{"relative URL", "repoUrl", "github.com/example/project", "GitHub repository URL"},
		{"malformed URL", "repoUrl", "https://github.com/%zz/project", "GitHub repository URL"},
		{"wrong scheme", "repoUrl", "file://github.com/example/project", "GitHub repository URL"},
		{"wrong host", "repoUrl", "https://example.com/example/project", "GitHub repository URL"},
		{"host suffix", "repoUrl", "https://github.com.evil.test/example/project", "GitHub repository URL"},
		{"URL credentials", "repoUrl", "https://user@github.com/example/project", "GitHub repository URL"},
		{"URL port", "repoUrl", "https://github.com:123/example/project", "GitHub repository URL"},
		{"missing owner", "repoUrl", "https://github.com", "GitHub repository URL"},
		{"missing repository", "repoUrl", "https://github.com/example", "GitHub repository URL"},
		{"blank Dockerfile", "dockerfilePath", " \t", "repository-relative"},
		{"absolute Dockerfile", "dockerfilePath", "/tmp/Dockerfile", "repository-relative"},
		{"parent traversal", "dockerfilePath", "../Dockerfile", "repository-relative"},
		{"nested traversal", "dockerfilePath", "build/../../Dockerfile", "repository-relative"},
		{"Windows absolute", "dockerfilePath", `C:\repo\Dockerfile`, "repository-relative"},
		{"Windows separators", "dockerfilePath", `build\Dockerfile`, "repository-relative"},
		{"Windows traversal", "dockerfilePath", `..\Dockerfile`, "repository-relative"},
		{"missing rows", "rowsPerChunk", "", "positive integer"},
		{"zero rows", "rowsPerChunk", "0", "positive integer"},
		{"negative rows", "rowsPerChunk", "-1", "positive integer"},
		{"fractional rows", "rowsPerChunk", "1.5", "positive integer"},
		{"overflowing rows", "rowsPerChunk", strings.Repeat("9", 30), "positive integer"},
		{"oversized metadata", "repoUrl", strings.Repeat("x", 4097), "oversized metadata"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parts := csvParts("value\n1\n")
			for i := range parts {
				if parts[i].name == tc.field {
					parts[i].value = tc.value
				}
			}
			checkRejectedUpload(t, parts, http.StatusBadRequest, tc.message)
		})
	}
}

func TestPostJobsOrderedParts(t *testing.T) {
	for _, tc := range []struct {
		name    string
		change  func([]uploadPart) []uploadPart
		message string
	}{
		{"dataset first", func(p []uploadPart) []uploadPart { return append(p[3:], p[:3]...) }, "repoUrl before dataset"},
		{"metadata reordered", func(p []uploadPart) []uploadPart { p[0], p[1] = p[1], p[0]; return p }, "repoUrl before dataset"},
		{"missing rows", func(p []uploadPart) []uploadPart { return append(p[:2], p[3]) }, "rowsPerChunk before dataset"},
		{"duplicate metadata", func(p []uploadPart) []uploadPart { p[1] = p[0]; return p }, "dockerfilePath before dataset"},
		{"metadata file", func(p []uploadPart) []uploadPart { p[0].filename = "url.txt"; return p }, "repoUrl before dataset"},
		{"missing dataset", func(p []uploadPart) []uploadPart { return p[:3] }, "final multipart file"},
		{"dataset without filename", func(p []uploadPart) []uploadPart { p[3].filename = ""; return p }, "final multipart file"},
		{"wrong dataset field", func(p []uploadPart) []uploadPart { p[3].name = "file"; return p }, "final multipart file"},
		{"duplicate dataset", func(p []uploadPart) []uploadPart { return append(p, p[3]) }, "final multipart part"},
		{"extra file", func(p []uploadPart) []uploadPart {
			return append(p, uploadPart{name: "extra", filename: "extra.csv", value: "value\n4\n"})
		}, "final multipart part"},
		{"extra field", func(p []uploadPart) []uploadPart { return append(p, uploadPart{name: "extra", value: "x"}) }, "final multipart part"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkRejectedUpload(t, tc.change(csvParts("value\n1\n2\n3\n")), http.StatusBadRequest, tc.message)
		})
	}
}

func TestPostJobsInvalidCSV(t *testing.T) {
	for _, tc := range []struct{ name, data string }{
		{"empty", ""},
		{"header only", "a,b\n"},
		{"blank header", "a, \n1,2\n"},
		{"wrong field count after chunks", "a,b\n1,2\n3,4\n5,6\n7\n"},
		{"unterminated quote after chunks", "a\n1\n2\n3\n\"broken"},
		{"bare quote", "a\nbad\"quote\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkRejectedUpload(t, csvParts(tc.data), http.StatusBadRequest, "invalid CSV")
		})
	}
}

func TestPostJobsSizeLimits(t *testing.T) {
	for _, tc := range []struct {
		name, data string
		configure  func(*coordinator.Artifacts)
		epilogue   bool
	}{
		{"dataset", "value\n" + strings.Repeat("1\n", 20), func(a *coordinator.Artifacts) { a.MaxDatasetBytes = 32 }, false},
		{"record", "value\n" + strings.Repeat("x", 40) + "\n", func(a *coordinator.Artifacts) { a.MaxChunkBytes = 32 }, false},
		{"task count", "value\n1\n2\n3\n4\n5\n", func(a *coordinator.Artifacts) { a.MaxTasks = 2 }, false},
		{"whole body including epilogue", "value\n1\n", func(a *coordinator.Artifacts) { a.MaxDatasetBytes = 32 }, true},
	} {
		for _, chunked := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/chunked=%t", tc.name, chunked), func(t *testing.T) {
				a := newArtifacts(t)
				tc.configure(a)
				store := &failingStore{err: errors.New("oversized upload reached service")}
				handler := rejectingHandler(a, store)
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if chunked && (r.ContentLength != -1 || !slices.Contains(r.TransferEncoding, "chunked")) {
						t.Errorf("request is not unknown-length chunked: length=%d encoding=%v", r.ContentLength, r.TransferEncoding)
					}
					handler.ServeHTTP(w, r)
				}))
				defer server.Close()
				body, contentType := multipartBody(t, csvParts(tc.data))
				if tc.epilogue {
					body = append(body, strings.Repeat("x", 64<<10)...)
				}
				request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+"/jobs", bytes.NewReader(body))
				if err != nil {
					t.Fatal(err)
				}
				request.Header.Set("Content-Type", contentType)
				if chunked {
					request.ContentLength = -1
				}
				response, data := httpResponse(t, server.Client(), request)
				if response.StatusCode != http.StatusRequestEntityTooLarge || store.creates.Load() != 0 || response.Header.Get("Location") != "" {
					t.Errorf("response = %s %q, creates=%d", response.Status, data, store.creates.Load())
				}
				assertEmpty(t, a.Root)
			})
		}
	}
}

func runningJob(t *testing.T, a *coordinator.Artifacts) (*coordinator.MemoryJobStore, *job.Job) {
	t.Helper()
	j := &job.Job{ID: "job-1", RowsPerChunk: 1, ArtifactToken: "private-artifact-token", Status: job.StatusRunning}
	if err := a.Partition(t.Context(), j, strings.NewReader("value\n1\n2\n3\n")); err != nil {
		t.Fatal(err)
	}
	j.Tasks[0].Status, j.Tasks[2].Status = job.TaskRunning, job.TaskCompleted
	store := coordinator.NewMemoryJobStore()
	if err := store.Create(t.Context(), j); err != nil {
		t.Fatal(err)
	}
	return store, j
}

func TestTaskArtifactAuthorizationAndState(t *testing.T) {
	a := newArtifacts(t)
	store, j := runningJob(t, a)
	handler := coordinatorhttp.NewHandler(&coordinator.Service{Jobs: store, Artifacts: a})
	for _, endpoint := range []struct{ method, suffix string }{{http.MethodGet, "input"}, {http.MethodPut, "output"}} {
		for _, tc := range []struct {
			name, jobID, taskID, auth string
			state                     job.Status
			want                      int
		}{
			{"missing credential", j.ID, j.Tasks[0].ID, "", job.StatusRunning, http.StatusUnauthorized},
			{"wrong credential", j.ID, j.Tasks[0].ID, "Bearer wrong", job.StatusRunning, http.StatusUnauthorized},
			{"wrong scheme", j.ID, j.Tasks[0].ID, "Basic " + j.ArtifactToken, job.StatusRunning, http.StatusUnauthorized},
			{"unknown job", "missing", j.Tasks[0].ID, "Bearer " + j.ArtifactToken, job.StatusRunning, http.StatusNotFound},
			{"unknown task", j.ID, "missing", "Bearer " + j.ArtifactToken, job.StatusRunning, http.StatusNotFound},
			{"unauthorized unknown task", j.ID, "missing", "", job.StatusRunning, http.StatusUnauthorized},
			{"pending task", j.ID, j.Tasks[1].ID, "Bearer " + j.ArtifactToken, job.StatusRunning, http.StatusConflict},
			{"completed task", j.ID, j.Tasks[2].ID, "Bearer " + j.ArtifactToken, job.StatusRunning, http.StatusConflict},
			{"queued job", j.ID, j.Tasks[0].ID, "Bearer " + j.ArtifactToken, job.StatusQueued, http.StatusConflict},
			{"merging job", j.ID, j.Tasks[0].ID, "Bearer " + j.ArtifactToken, job.StatusMerging, http.StatusConflict},
			{"completed job", j.ID, j.Tasks[0].ID, "Bearer " + j.ArtifactToken, job.StatusCompleted, http.StatusConflict},
			{"failed job", j.ID, j.Tasks[0].ID, "Bearer " + j.ArtifactToken, job.StatusFailed, http.StatusConflict},
		} {
			t.Run(endpoint.suffix+"/"+tc.name, func(t *testing.T) {
				if err := store.UpdateStatus(t.Context(), j.ID, tc.state); err != nil {
					t.Fatal(err)
				}
				request := httptest.NewRequest(endpoint.method, "/jobs/"+tc.jobID+"/tasks/"+tc.taskID+"/"+endpoint.suffix, strings.NewReader("value\n9\n"))
				request.Header.Set("Authorization", tc.auth)
				response := httptest.NewRecorder()
				handler.ServeHTTP(response, request)
				if response.Code != tc.want {
					t.Errorf("response = %d %q, want %d", response.Code, response.Body.String(), tc.want)
				}
			})
		}
	}
	for i := range j.Tasks {
		assertMissing(t, a.OutputPath(j.ID, i))
		assertMissing(t, a.OutputPath(j.ID, i)+".part")
	}
	if err := store.UpdateStatus(t.Context(), j.ID, job.StatusRunning); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodGet, "/jobs/"+j.ID+"/tasks/"+j.Tasks[0].ID+"/input", nil)
	request.Header.Set("Authorization", "Bearer "+j.ArtifactToken)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusOK || response.Body.String() != "value\n1\n" || response.Header().Get("Content-Length") != "8" {
		t.Fatalf("authorized input = %d %q, headers=%v", response.Code, response.Body.String(), response.Header())
	}
}

func TestPrematureResult(t *testing.T) {
	a := newArtifacts(t)
	store, j := runningJob(t, a)
	handler := coordinatorhttp.NewHandler(&coordinator.Service{Jobs: store, Artifacts: a})
	for _, state := range []job.Status{job.StatusQueued, job.StatusCloning, job.StatusBuilding, job.StatusRunning, job.StatusMerging, job.StatusFailed} {
		t.Run(string(state), func(t *testing.T) {
			if err := store.UpdateStatus(t.Context(), j.ID, state); err != nil {
				t.Fatal(err)
			}
			response := httptest.NewRecorder()
			handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/jobs/"+j.ID+"/result", nil))
			if response.Code != http.StatusConflict || !strings.Contains(response.Body.String(), "not ready") {
				t.Errorf("response = %d %q", response.Code, response.Body.String())
			}
			assertMissing(t, a.ResultPath(j.ID))
		})
	}
}

func TestOutputValidationAndDuplicates(t *testing.T) {
	a := newArtifacts(t)
	a.MaxTaskOutputBytes, a.MaxTotalOutputBytes = 16, 16
	store, j := runningJob(t, a)
	server := httptest.NewServer(coordinatorhttp.NewHandler(&coordinator.Service{Jobs: store, Artifacts: a}))
	defer server.Close()
	url := server.URL + "/jobs/" + j.ID + "/tasks/" + j.Tasks[0].ID + "/output"
	for _, tc := range []struct {
		name, body string
		chunked    bool
		want       int
	}{
		{"known oversize", "h\n" + strings.Repeat("x", 17), false, http.StatusRequestEntityTooLarge},
		{"chunked oversize", "h\n" + strings.Repeat("x", 17), true, http.StatusRequestEntityTooLarge},
		{"empty", "", false, http.StatusBadRequest},
		{"malformed CSV", "a,b\n1\n", true, http.StatusBadRequest},
		{"unterminated quote", "h\n\"broken", true, http.StatusBadRequest},
		{"valid at limit", "h\n1234567890123\n", true, http.StatusNoContent},
		{"duplicate", "h\nreplacement\n", false, http.StatusConflict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request, err := http.NewRequestWithContext(t.Context(), http.MethodPut, url, strings.NewReader(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			request.Header.Set("Authorization", "Bearer "+j.ArtifactToken)
			if tc.chunked {
				request.ContentLength = -1
			}
			response, body := httpResponse(t, server.Client(), request)
			if response.StatusCode != tc.want {
				t.Errorf("response = %s %q, want %d", response.Status, body, tc.want)
			}
			assertMissing(t, a.OutputPath(j.ID, 0)+".part")
			if tc.want != http.StatusNoContent && tc.want != http.StatusConflict {
				assertMissing(t, a.OutputPath(j.ID, 0))
			}
		})
	}
	data, err := os.ReadFile(a.OutputPath(j.ID, 0))
	if err != nil || string(data) != "h\n1234567890123\n" {
		t.Fatalf("duplicate changed published output: %q, err=%v", data, err)
	}
	if err := store.SetTaskStatus(t.Context(), j.ID, j.Tasks[1].ID, job.TaskRunning, ""); err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequestWithContext(t.Context(), http.MethodPut, strings.Replace(url, j.Tasks[0].ID, j.Tasks[1].ID, 1), strings.NewReader("h\n2\n"))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+j.ArtifactToken)
	response, body := httpResponse(t, server.Client(), request)
	if response.StatusCode != http.StatusRequestEntityTooLarge {
		t.Errorf("aggregate output limit = %s %q", response.Status, body)
	}
	assertMissing(t, a.OutputPath(j.ID, 1))
	assertMissing(t, a.OutputPath(j.ID, 1)+".part")
}

func TestAbortedArtifactBodiesCleanup(t *testing.T) {
	for _, output := range []bool{false, true} {
		t.Run(fmt.Sprintf("output=%t", output), func(t *testing.T) {
			ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			a := newArtifacts(t)
			a.MaxTaskOutputBytes, a.MaxTotalOutputBytes = 8, 8
			store := &failingStore{err: errors.New("create failed")}
			handler := rejectingHandler(a, store)
			var j *job.Job
			method, path := http.MethodPost, "/jobs"
			prefix, contentType := multipartBody(t, csvParts("value\n1\n2\n3\n"))
			// Leave the dataset part open so cancellation interrupts a real body read.
			prefix = prefix[:bytes.LastIndex(prefix, []byte("\r\n--"))]
			if output {
				var jobs *coordinator.MemoryJobStore
				jobs, j = runningJob(t, a)
				handler = coordinatorhttp.NewHandler(&coordinator.Service{Jobs: jobs, Artifacts: a})
				method, path, contentType = http.MethodPut, "/jobs/"+j.ID+"/tasks/"+j.Tasks[0].ID+"/output", "text/csv"
				prefix = []byte("h\n1\n2\n")
			}
			finished := make(chan struct{}, 2)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				handler.ServeHTTP(w, r)
				finished <- struct{}{}
			}))
			defer server.Close()
			body, writer := io.Pipe()
			defer body.Close()
			defer writer.Close()
			requestCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			request, err := http.NewRequestWithContext(requestCtx, method, server.URL+path, body)
			if err != nil {
				t.Fatal(err)
			}
			request.Header.Set("Content-Type", contentType)
			if output {
				request.Header.Set("Authorization", "Bearer "+j.ArtifactToken)
			}
			clientDone := make(chan error, 1)
			go func() {
				response, err := server.Client().Do(request)
				if response != nil {
					response.Body.Close()
				}
				clientDone <- err
			}()
			if _, err := writer.Write(prefix); err != nil {
				t.Fatal(err)
			}
			waitUntil(t, ctx, "partially written artifact", func() bool {
				matches, err := filepath.Glob(filepath.Join(a.Root, "*", "*.part"))
				return err == nil && len(matches) > 0
			})
			cancel()
			writer.CloseWithError(context.Canceled)
			select {
			case err := <-clientDone:
				if !errors.Is(err, context.Canceled) {
					t.Errorf("aborted upload error = %v", err)
				}
			case <-ctx.Done():
				t.Fatal("client did not stop after cancellation")
			}
			select {
			case <-finished:
			case <-ctx.Done():
				t.Fatal("handler did not stop after body abort")
			}
			if output {
				assertMissing(t, a.OutputPath(j.ID, 0))
				assertMissing(t, a.OutputPath(j.ID, 0)+".part")
			} else {
				assertEmpty(t, a.Root)
				if store.creates.Load() != 0 {
					t.Fatal("aborted dataset created a job")
				}
			}
			retryBody, retryType := multipartBody(t, csvParts("value\n1\n"))
			want := http.StatusInternalServerError // The failing store proves admission reached Create again.
			if output {
				retryBody, retryType, want = []byte("h\n12345\n"), "text/csv", http.StatusNoContent
			}
			retry, err := http.NewRequestWithContext(ctx, method, server.URL+path, bytes.NewReader(retryBody))
			if err != nil {
				t.Fatal(err)
			}
			retry.Header.Set("Content-Type", retryType)
			if output {
				retry.Header.Set("Authorization", "Bearer "+j.ArtifactToken)
			}
			response, data := httpResponse(t, server.Client(), retry)
			if response.StatusCode != want {
				t.Errorf("retry after abort = %s %q, want %d", response.Status, data, want)
			}
			if !output {
				if store.creates.Load() != 1 {
					t.Errorf("retry did not reach job creation: creates=%d", store.creates.Load())
				}
				assertEmpty(t, a.Root)
			}
		})
	}
}

func TestCoordinatorMethods(t *testing.T) {
	for _, tc := range []struct{ method, path, allow string }{
		{http.MethodGet, "/jobs", "POST"},
		{http.MethodPut, "/jobs", "POST"},
		{http.MethodDelete, "/jobs", "POST"},
		{http.MethodOptions, "/jobs", "POST"},
		{http.MethodPost, "/jobs/existing", "GET, HEAD"},
		{http.MethodPut, "/jobs/existing", "GET, HEAD"},
		{http.MethodDelete, "/jobs/existing", "GET, HEAD"},
		{http.MethodPut, "/jobs/existing/tasks/task/input", "GET, HEAD"},
		{http.MethodGet, "/jobs/existing/tasks/task/output", "PUT"},
		{http.MethodPost, "/jobs/existing/tasks/task/output", "PUT"},
		{http.MethodPost, "/jobs/existing/result", "GET, HEAD"},
	} {
		t.Run(tc.method+" "+tc.path, func(t *testing.T) {
			store := &failingStore{err: errors.New("unsupported method reached service")}
			response := httptest.NewRecorder()
			coordinatorhttp.NewHandler(&coordinator.Service{Jobs: store}).ServeHTTP(response, httptest.NewRequest(tc.method, tc.path, nil))
			if response.Code != http.StatusMethodNotAllowed || response.Header().Get("Allow") != tc.allow {
				t.Errorf("response = %d, Allow=%q, want 405, Allow=%q", response.Code, response.Header().Get("Allow"), tc.allow)
			}
			if store.creates.Load() != 0 || len(store.gets) != 0 {
				t.Errorf("unsupported method reached service: creates=%d gets=%v", store.creates.Load(), store.gets)
			}
		})
	}
}

func TestGetJobErrors(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		status int
	}{
		{"not found", coordinator.ErrJobNotFound, http.StatusNotFound},
		{"wrapped not found", fmt.Errorf("lookup: %w", coordinator.ErrJobNotFound), http.StatusNotFound},
		{"store failure", errors.New("store unavailable"), http.StatusInternalServerError},
		{"canceled", context.Canceled, http.StatusRequestTimeout},
		{"deadline", context.DeadlineExceeded, http.StatusRequestTimeout},
	} {
		for _, path := range []string{"/jobs/missing-job", "/jobs/missing-job/result", "/jobs/missing-job/tasks/task/input", "/jobs/missing-job/tasks/task/output"} {
			t.Run(tc.name+path, func(t *testing.T) {
				store := &failingStore{err: tc.err}
				method := http.MethodGet
				if strings.HasSuffix(path, "/output") {
					method = http.MethodPut
				}
				response := httptest.NewRecorder()
				coordinatorhttp.NewHandler(&coordinator.Service{Jobs: store}).ServeHTTP(response, httptest.NewRequest(method, path, nil))
				if response.Code != tc.status || response.Body.String() != tc.err.Error()+"\n" {
					t.Errorf("response = %d %q, want %d %q", response.Code, response.Body.String(), tc.status, tc.err.Error()+"\n")
				}
				if !slices.Equal(store.gets, []string{"missing-job"}) || store.creates.Load() != 0 {
					t.Errorf("store calls: gets=%v creates=%d", store.gets, store.creates.Load())
				}
			})
		}
	}
}

func TestPostJobServiceError(t *testing.T) {
	a := newArtifacts(t)
	store := &failingStore{err: errors.New("create job failed")}
	body, contentType := multipartBody(t, csvParts("value\n1\n2\n3\n"))
	request := httptest.NewRequest(http.MethodPost, "/jobs", bytes.NewReader(body))
	request.Header.Set("Content-Type", contentType)
	response := httptest.NewRecorder()
	rejectingHandler(a, store).ServeHTTP(response, request)
	if response.Code != http.StatusInternalServerError || response.Body.String() != store.err.Error()+"\n" || store.creates.Load() != 1 || response.Header().Get("Location") != "" {
		t.Errorf("service failure = %d %q, creates=%d, headers=%v", response.Code, response.Body.String(), store.creates.Load(), response.Header())
	}
	assertEmpty(t, a.Root)
}
