package worker

import (
	"archive/tar"
	"bytes"
	"context"
	"distributed-job-runner/internal/job"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func serveArtifacts(t *testing.T, service *Service, spec *job.JobSpec, handler http.HandlerFunc) {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	service.HTTP = server.Client()
	spec.InputURL = server.URL + "/input"
	spec.OutputURL = server.URL + "/output"
}

func TestCSVArtifactsRoundTrip(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const input = "name,value\nalpha,42\n"
	const output = "name,total\nalpha,84\n"
	inputStarted := make(chan struct{})
	var uploaded atomic.Bool
	runner := &fakeRunner{t: t}
	runner.copyTo = func(_ context.Context, content io.Reader) error {
		archive := tar.NewReader(content)
		dir, err := archive.Next()
		if err != nil || dir.Name != "data/" || dir.Typeflag != tar.TypeDir || dir.Mode&0o777 != 0o777 {
			t.Errorf("data directory = %+v, err=%v", dir, err)
			return errors.New("invalid data directory")
		}
		header, err := archive.Next()
		if err != nil || header.Name != "data/input.csv" || header.Typeflag != tar.TypeReg || header.Mode != 0o444 || header.Size != int64(len(input)) {
			t.Errorf("input header = %+v, err=%v", header, err)
			return errors.New("invalid input header")
		}
		// The HTTP endpoint is still blocked, proving CopyTo starts before input is buffered.
		close(inputStarted)
		body, err := io.ReadAll(archive)
		if err != nil || string(body) != input {
			t.Errorf("input CSV = %q, err=%v", body, err)
		}
		if _, err := archive.Next(); !errors.Is(err, io.EOF) {
			t.Errorf("extra input TAR entry: %v", err)
		}
		_, err = io.Copy(io.Discard, content)
		return err
	}
	runner.copyFrom = func(context.Context) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(csvArchive(t, "output.csv", tar.TypeReg, output))), nil
	}
	service := Service{Runner: runner, Logs: fakeSink{}}
	spec := testSpec
	serveArtifacts(t, &service, &spec, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+spec.ArtifactToken {
			t.Error("missing artifact bearer credential")
		}
		switch r.Method + " " + r.URL.Path {
		case "GET /input":
			if r.Header.Get("Accept-Encoding") != "identity" {
				t.Error("input request permits transparent decompression")
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(input)))
			w.(http.Flusher).Flush()
			select {
			case <-inputStarted:
				io.WriteString(w, input)
			case <-ctx.Done():
				t.Error("input was buffered instead of streamed")
			}
		case "PUT /output":
			body, err := io.ReadAll(r.Body)
			if err != nil || string(body) != output || r.Header.Get("Content-Type") != "text/csv" || r.ContentLength != -1 {
				t.Errorf("output CSV = %q, length=%d, err=%v", body, r.ContentLength, err)
			}
			uploaded.Store(true)
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	})
	if err := service.Run(ctx, spec); err != nil {
		t.Fatal(err)
	}
	if !uploaded.Load() || runner.calls[len(runner.calls)-1] != "remove" {
		t.Fatalf("upload/cleanup missing: uploaded=%v calls=%v", uploaded.Load(), runner.calls)
	}
}

func TestInputArtifactFailures(t *testing.T) {
	for _, test := range []struct {
		name, want string
		status     int
		length     int
		specLimit  int64
		ownLimit   int64
	}{
		{name: "HTTP failure", status: http.StatusForbidden, length: 3, want: "403"},
		{name: "unknown length", length: -1, want: "Content-Length"},
		{name: "spec ceiling", length: 3, specLimit: 2, want: "byte limit"},
		{name: "worker ceiling", length: 3, ownLimit: 2, want: "byte limit"},
		{name: "truncated body", length: 10, want: "EOF"},
	} {
		t.Run(test.name, func(t *testing.T) {
			runner := &fakeRunner{t: t}
			service := Service{Runner: runner, Logs: fakeSink{}, MaxInputBytes: test.ownLimit}
			spec := testSpec
			if test.specLimit > 0 {
				spec.MaxInputBytes = test.specLimit
			}
			serveArtifacts(t, &service, &spec, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet {
					t.Error("failed input attempted output upload")
				}
				if test.length >= 0 {
					w.Header().Set("Content-Length", strconv.Itoa(test.length))
				}
				if test.status != 0 {
					w.WriteHeader(test.status)
				}
				w.(http.Flusher).Flush()
				io.WriteString(w, "csv")
			})
			err := service.Run(t.Context(), spec)
			if err == nil || !strings.Contains(err.Error(), "stage input") || !strings.Contains(err.Error(), test.want) {
				t.Errorf("Run error = %v, want input failure containing %q", err, test.want)
			}
			if slices.Contains(runner.calls, "start") || runner.calls[len(runner.calls)-1] != "remove" {
				t.Errorf("input failure lifecycle = %v", runner.calls)
			}
		})
	}
}

func TestOutputArtifactFailures(t *testing.T) {
	valid := csvArchive(t, "output.csv", tar.TypeReg, "value\n42\n")
	for _, test := range []struct {
		name      string
		archive   []byte
		specLimit int64
		ownLimit  int64
	}{
		{name: "missing"},
		{name: "empty archive", archive: []byte{}},
		{name: "wrong basename", archive: csvArchive(t, "other.csv", tar.TypeReg, "csv")},
		{name: "absolute path", archive: csvArchive(t, "/data/output.csv", tar.TypeReg, "csv")},
		{name: "parent path", archive: csvArchive(t, "../output.csv", tar.TypeReg, "csv")},
		{name: "relative path", archive: csvArchive(t, "./output.csv", tar.TypeReg, "csv")},
		{name: "backslash path", archive: csvArchive(t, `..\output.csv`, tar.TypeReg, "csv")},
		{name: "symlink", archive: csvArchive(t, "output.csv", tar.TypeSymlink, "")},
		{name: "hardlink", archive: csvArchive(t, "output.csv", tar.TypeLink, "")},
		{name: "directory", archive: csvArchive(t, "output.csv", tar.TypeDir, "")},
		{name: "spec ceiling", archive: valid, specLimit: 3},
		{name: "worker ceiling", archive: valid, ownLimit: 3},
		{name: "truncated body", archive: valid[:515]},
		{name: "truncated trailer", archive: valid[:len(valid)-512]},
		{name: "missing trailer", archive: valid[:len(valid)-1024]},
		{name: "extra entry", archive: append(bytes.Clone(valid[:len(valid)-1024]), valid...)},
		{name: "trailing garbage", archive: append(bytes.Clone(valid), 'x')},
	} {
		t.Run(test.name, func(t *testing.T) {
			runner := &fakeRunner{t: t, copyFrom: func(context.Context) (io.ReadCloser, error) {
				if test.archive == nil {
					return nil, errors.New("output.csv not found")
				}
				return io.NopCloser(bytes.NewReader(test.archive)), nil
			}}
			service := Service{Runner: runner, Logs: fakeSink{}, MaxOutputBytes: test.ownLimit}
			spec := testSpec
			if test.specLimit > 0 {
				spec.MaxOutputBytes = test.specLimit
			}
			var committed atomic.Bool
			serveArtifacts(t, &service, &spec, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					io.WriteString(w, "csv")
					return
				}
				if _, err := io.Copy(io.Discard, r.Body); err != nil {
					http.Error(w, "incomplete body", http.StatusBadRequest)
					return
				}
				committed.Store(true)
				w.WriteHeader(http.StatusNoContent)
			})
			if err := service.Run(t.Context(), spec); err == nil || !strings.Contains(err.Error(), "upload output") {
				t.Errorf("Run error = %v, want output failure", err)
			}
			if committed.Load() || runner.calls[len(runner.calls)-1] != "remove" {
				t.Errorf("invalid output committed=%v, lifecycle=%v", committed.Load(), runner.calls)
			}
		})
	}
}

func TestOutputRequiresNoContent(t *testing.T) {
	for _, status := range []int{http.StatusOK, http.StatusCreated, http.StatusAccepted, http.StatusForbidden, http.StatusInternalServerError} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			runner := &fakeRunner{t: t}
			service := Service{Runner: runner, Logs: fakeSink{}}
			spec := testSpec
			serveArtifacts(t, &service, &spec, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					io.WriteString(w, "csv")
					return
				}
				io.Copy(io.Discard, r.Body)
				w.WriteHeader(status)
			})
			if err := service.Run(t.Context(), spec); err == nil || !strings.Contains(err.Error(), "want 204") {
				t.Errorf("Run error = %v, want rejected upload status", err)
			}
			if runner.calls[len(runner.calls)-1] != "remove" {
				t.Errorf("failed upload skipped cleanup: %v", runner.calls)
			}
		})
	}
}

func TestArtifactRedirectsRejected(t *testing.T) {
	for _, method := range []string{http.MethodGet, http.MethodPut} {
		t.Run(method, func(t *testing.T) {
			runner := &fakeRunner{t: t}
			service := Service{Runner: runner, Logs: fakeSink{}}
			spec := testSpec
			var leaked atomic.Bool
			serveArtifacts(t, &service, &spec, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/leak" {
					leaked.Store(true)
				}
				if r.Method == method {
					if r.Body != nil {
						io.Copy(io.Discard, r.Body)
					}
					http.Redirect(w, r, "/leak", http.StatusTemporaryRedirect)
					return
				}
				io.WriteString(w, "csv")
			})
			service.HTTP.CheckRedirect = func(*http.Request, []*http.Request) error {
				t.Error("worker used the supplied redirect policy")
				return http.ErrUseLastResponse
			}
			if err := service.Run(t.Context(), spec); err == nil || leaked.Load() {
				t.Errorf("redirect err=%v, credential endpoint reached=%v", err, leaked.Load())
			}
		})
	}
}

func TestCanceledInputCleansUp(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	started := make(chan struct{})
	serverCanceled := make(chan struct{})
	runner := &fakeRunner{t: t}
	service := Service{Runner: runner, Logs: fakeSink{}}
	spec := testSpec
	serveArtifacts(t, &service, &spec, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "100")
		io.WriteString(w, "partial")
		w.(http.Flusher).Flush()
		close(started)
		<-r.Context().Done()
		close(serverCanceled)
	})
	result := make(chan error, 1)
	go func() { result <- service.Run(ctx, spec) }()
	<-started
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Run error = %v, want cancellation", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("input goroutine did not stop after cancellation")
	}
	<-serverCanceled
	if slices.Contains(runner.calls, "start") || runner.calls[len(runner.calls)-1] != "remove" {
		t.Errorf("canceled input lifecycle = %v", runner.calls)
	}
}

func TestWorkerTimeouts(t *testing.T) {
	for _, stage := range []string{"copy-to", "wait"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				runner := &fakeRunner{t: t, onCall: func(ctx context.Context, called string) error {
					if called == stage {
						<-ctx.Done()
						return ctx.Err()
					}
					return nil
				}}
				service := testService(runner, fakeSink{})
				service.TransferTimeout = 2 * time.Second
				service.TaskTimeout = 3 * time.Second
				start := time.Now()
				if err := service.Run(t.Context(), testSpec); !errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("Run error = %v, want deadline", err)
				}
				want := 2 * time.Second
				if stage == "wait" {
					want = 3 * time.Second
				}
				if time.Since(start) != want || runner.calls[len(runner.calls)-1] != "remove" {
					t.Errorf("timeout elapsed=%v, lifecycle=%v", time.Since(start), runner.calls)
				}
			})
		})
	}
}

func TestWorkerDefaultTimeouts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		runner := &fakeRunner{t: t, onCall: func(ctx context.Context, stage string) error {
			want := DefaultTaskTimeout
			switch stage {
			case "copy-to", "copy-from":
				want = DefaultTransferTimeout
			case "remove":
				want = 30 * time.Second
			}
			deadline, ok := ctx.Deadline()
			if !ok || time.Until(deadline) != want {
				t.Errorf("%s deadline remaining = %v, want %v", stage, time.Until(deadline), want)
			}
			return nil
		}}
		service := testService(runner, fakeSink{})
		if err := service.Run(t.Context(), testSpec); err != nil {
			t.Fatal(err)
		}
	})
}

func TestCanceledOutputCleansUp(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	started := make(chan struct{})
	serverCanceled := make(chan struct{})
	runner := &fakeRunner{t: t}
	service := Service{Runner: runner, Logs: fakeSink{}}
	spec := testSpec
	serveArtifacts(t, &service, &spec, func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			io.WriteString(w, "csv")
			return
		}
		io.Copy(io.Discard, r.Body)
		close(started)
		<-r.Context().Done()
		close(serverCanceled)
	})
	result := make(chan error, 1)
	go func() { result <- service.Run(ctx, spec) }()
	<-started
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("Run error = %v, want cancellation", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("output goroutine did not stop after cancellation")
	}
	<-serverCanceled
	if runner.calls[len(runner.calls)-1] != "remove" {
		t.Errorf("canceled output lifecycle = %v", runner.calls)
	}
}

func TestArtifactSpecValidation(t *testing.T) {
	for _, change := range []func(*job.JobSpec){
		func(s *job.JobSpec) { s.TaskID = " " },
		func(s *job.JobSpec) { s.ArtifactToken = "" },
		func(s *job.JobSpec) { s.ArtifactToken = "bad\r\ntoken" },
		func(s *job.JobSpec) { s.InputURL = "file:///tmp/input.csv" },
		func(s *job.JobSpec) { s.OutputURL = "ftp://example.com/output" },
		func(s *job.JobSpec) { s.InputURL = "/input" },
		func(s *job.JobSpec) { s.InputURL = "http://[::1" },
		func(s *job.JobSpec) { s.OutputURL = "https://user:pass@example.com/output" },
		func(s *job.JobSpec) { s.OutputURL = "https://example.com/output#fragment" },
		func(s *job.JobSpec) { s.MaxInputBytes = 0 },
		func(s *job.JobSpec) { s.MaxOutputBytes = -1 },
	} {
		spec := testSpec
		change(&spec)
		runner := &fakeRunner{t: t}
		service := testService(runner, fakeSink{})
		if err := service.Run(t.Context(), spec); err == nil || len(runner.calls) != 0 {
			t.Errorf("invalid spec ran: err=%v calls=%v", err, runner.calls)
		}
	}
	if transferLimit(DefaultMaxBytes+1, 0) != DefaultMaxBytes || transferLimit(2, 3) != 2 || transferLimit(3, 2) != 2 {
		t.Error("transfer limit failed to enforce both ceilings")
	}
}
