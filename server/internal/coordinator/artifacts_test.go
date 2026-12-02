package coordinator

import (
	"context"
	"distributed-job-runner/internal/job"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"
)

func newTestArtifacts(t *testing.T) *Artifacts {
	t.Helper()
	a, err := NewArtifacts(filepath.Join(t.TempDir(), "artifacts"))
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func partitionTestJob(t *testing.T, a *Artifacts, data string, rows int) *job.Job {
	t.Helper()
	j := &job.Job{ID: "test-job", RowsPerChunk: rows}
	if err := a.Partition(t.Context(), j, strings.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	return j
}

func readArtifact(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func noArtifact(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("artifact %q exists or cannot be checked: %v", path, err)
	}
}

func outputUsage(a *Artifacts, jobID string) int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	if q := a.quotas[jobID]; q != nil {
		return q.used
	}
	return 0
}

func TestArtifactsPartitionOrderAndQuotedNewlines(t *testing.T) {
	a := newTestArtifacts(t)
	input := "name,note\r\nalpha,\"one\r\ntwo\"\r\nbeta,\"comma, and \"\"quote\"\"\"\r\ngamma,last\r\n"
	j := partitionTestJob(t, a, input, 2)
	if j.DatasetBytes != int64(len(input)) || len(j.Tasks) != 2 {
		t.Fatalf("dataset bytes = %d, tasks = %d", j.DatasetBytes, len(j.Tasks))
	}
	var got [][]string
	ids := make(map[string]bool)
	for i, task := range j.Tasks {
		if task.Index != i || task.JobID != j.ID || task.Status != job.TaskPending || task.ID == "" || ids[task.ID] {
			t.Fatalf("invalid task: %+v", task)
		}
		ids[task.ID] = true
		records, err := csv.NewReader(strings.NewReader(readArtifact(t, a.InputPath(j.ID, i)))).ReadAll()
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(records[0], []string{"name", "note"}) {
			t.Fatalf("chunk header = %v", records[0])
		}
		got = append(got, records[1:]...)
		noArtifact(t, a.InputPath(j.ID, i)+".part")
	}
	want := [][]string{{"alpha", "one\ntwo"}, {"beta", "comma, and \"quote\""}, {"gamma", "last"}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("records = %#v, want %#v", got, want)
	}
	entries, err := os.ReadDir(filepath.Join(a.Root, j.ID))
	if err != nil || len(entries) != len(j.Tasks) {
		t.Fatalf("unexpected original/spool/partial file: %v, %v", entries, err)
	}
}

func TestArtifactsPartitionLimitsAndInvalidCSV(t *testing.T) {
	for _, tc := range []struct {
		name  string
		input string
		setup func(*Artifacts, *job.Job)
		want  error
	}{
		{name: "empty", want: ErrInvalidCSV},
		{name: "blank lines", input: "\n\n", want: ErrInvalidCSV},
		{name: "header only", input: "a,b\n", want: ErrInvalidCSV},
		{name: "blank header", input: "a, \n1,2\n", want: ErrInvalidCSV},
		{name: "blank single header", input: " \n1\n", want: ErrInvalidCSV},
		{name: "wrong fields", input: "a,b\n1,2\n3\n", want: ErrInvalidCSV},
		{name: "broken quote after chunks", input: "a\n1\n2\n\"broken", want: ErrInvalidCSV},
		{name: "bare quote", input: "a\nbad\"quote\n", want: ErrInvalidCSV},
		{name: "chunk too small", input: "a\n12\n", setup: func(a *Artifacts, _ *job.Job) { a.MaxChunkBytes = 4 }, want: ErrArtifactTooLarge},
		{name: "encoded chunk too large", input: "a\n  x\n", setup: func(a *Artifacts, _ *job.Job) { a.MaxChunkBytes = 6 }, want: ErrArtifactTooLarge},
		{name: "header too large", input: "long-header\n1\n", setup: func(a *Artifacts, _ *job.Job) { a.MaxChunkBytes = 3 }, want: ErrArtifactTooLarge},
		{name: "too many tasks", input: "a\n1\n2\n3\n", setup: func(a *Artifacts, _ *job.Job) { a.MaxTasks = 2 }, want: ErrArtifactTooLarge},
		{name: "no tasks allowed", input: "a\n1\n", setup: func(a *Artifacts, _ *job.Job) { a.MaxTasks = 0 }, want: ErrArtifactTooLarge},
		{name: "dataset over limit", input: "a\n1\n2\n3\n", setup: func(a *Artifacts, _ *job.Job) { a.MaxDatasetBytes = 7 }, want: ErrArtifactTooLarge},
		{name: "zero rows", input: "a\n1\n", setup: func(_ *Artifacts, j *job.Job) { j.RowsPerChunk = 0 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newTestArtifacts(t)
			j := &job.Job{ID: "limits", RowsPerChunk: 1}
			if tc.setup != nil {
				tc.setup(a, j)
			}
			// Expose no size metadata and deliver one byte per Read.
			source := strings.NewReader(tc.input)
			err := a.Partition(t.Context(), j, artifactReadFunc(func(p []byte) (int, error) { return source.Read(p[:1]) }))
			if err == nil || tc.want != nil && !errors.Is(err, tc.want) {
				t.Fatalf("Partition error = %v, want %v", err, tc.want)
			}
			if len(j.Tasks) != 0 || j.DatasetBytes != 0 {
				t.Fatalf("partial job metadata: %+v", j)
			}
			noArtifact(t, filepath.Join(a.Root, j.ID))
		})
	}
}

func TestArtifactsPartitionEncodedByteBoundary(t *testing.T) {
	a := newTestArtifacts(t)
	input := "v\n\"a,b\"\nx\n"
	a.MaxDatasetBytes = int64(len(input))
	a.MaxChunkBytes = int64(len("v\n\"a,b\"\n"))
	a.MaxTasks = 2
	j := partitionTestJob(t, a, input, 100)
	if len(j.Tasks) != 2 {
		t.Fatalf("tasks = %d, want byte-based rotation", len(j.Tasks))
	}
	for i, want := range []string{"v\n\"a,b\"\n", "v\nx\n"} {
		if got := readArtifact(t, a.InputPath(j.ID, i)); got != want || int64(len(got)) > a.MaxChunkBytes {
			t.Fatalf("chunk %d = %q, want %q", i, got, want)
		}
	}
}

type artifactReadFunc func([]byte) (int, error)

func (f artifactReadFunc) Read(p []byte) (int, error) { return f(p) }

func TestArtifactsPartitionStreamsWithoutSpool(t *testing.T) {
	a := newTestArtifacts(t)
	j := &job.Job{ID: "streaming", RowsPerChunk: 1}
	chunks := []string{"v\n", "1\n", "2\n", "3\n"}
	reads := 0
	src := artifactReadFunc(func(p []byte) (int, error) {
		if reads == 3 {
			if got := readArtifact(t, a.InputPath(j.ID, 0)); got != "v\n1\n" {
				t.Fatalf("first chunk not published before input EOF: %q", got)
			}
		}
		if reads == len(chunks) {
			return 0, io.EOF
		}
		n := copy(p, chunks[reads])
		reads++
		return n, nil
	})
	if err := a.Partition(t.Context(), j, src); err != nil {
		t.Fatal(err)
	}
}

func TestArtifactsStoreOutputValidationAndRollback(t *testing.T) {
	a := newTestArtifacts(t)
	j := partitionTestJob(t, a, "input\n1\n2\n3\n", 1)
	a.MaxTaskOutputBytes, a.MaxTotalOutputBytes = 18, 30
	for _, tc := range []struct {
		data string
		want error
	}{
		{"", ErrInvalidCSV},
		{" \n", ErrInvalidCSV},
		{"a,b\n1\n", ErrInvalidCSV},
		{"a\n\"unterminated", ErrInvalidCSV},
		{"a\n" + strings.Repeat("x", 17), ErrArtifactTooLarge},
	} {
		if err := a.StoreOutput(t.Context(), j, 0, strings.NewReader(tc.data)); !errors.Is(err, tc.want) {
			t.Fatalf("StoreOutput(%q) = %v, want %v", tc.data, err, tc.want)
		}
		noArtifact(t, a.OutputPath(j.ID, 0))
		noArtifact(t, a.OutputPath(j.ID, 0)+".part")
		if got := outputUsage(a, j.ID); got != 0 {
			t.Fatalf("failed upload leaked %d quota bytes", got)
		}
	}
	data := "different,header\r\n" // Header-only output and different input header are valid.
	if err := a.StoreOutput(t.Context(), j, 0, strings.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	if err := a.StoreOutput(t.Context(), j, 0, strings.NewReader("a\n1\n")); !errors.Is(err, ErrOutputExists) {
		t.Fatalf("duplicate output = %v", err)
	}
	if got := readArtifact(t, a.OutputPath(j.ID, 0)); got != data {
		t.Fatalf("stored output changed: %q", got)
	}
	if got := outputUsage(a, j.ID); got != int64(len(data)) {
		t.Fatalf("quota after duplicate = %d", got)
	}
	if err := a.StoreOutput(t.Context(), j, 10, strings.NewReader("a\n")); err == nil {
		t.Fatal("unknown task accepted")
	}
}

func TestArtifactsTaskLimitDuringStreamingAndPerJobQuota(t *testing.T) {
	a := newTestArtifacts(t)
	j := partitionTestJob(t, a, "h\n1\n", 1)
	a.MaxTaskOutputBytes, a.MaxTotalOutputBytes = 6, 6
	source := io.MultiReader(strings.NewReader("h\n1\n"), strings.NewReader("2\n"), strings.NewReader("3\n"))
	if err := a.StoreOutput(t.Context(), j, 0, source); !errors.Is(err, ErrArtifactTooLarge) {
		t.Fatalf("streaming task byte limit = %v", err)
	}
	noArtifact(t, a.OutputPath(j.ID, 0)+".part")
	if got := outputUsage(a, j.ID); got != 0 {
		t.Fatalf("oversized task retained %d bytes", got)
	}
	if err := a.StoreOutput(t.Context(), j, 0, strings.NewReader("h\n1\n2\n")); err != nil {
		t.Fatal(err)
	}
	other := &job.Job{ID: "other-job", RowsPerChunk: 1}
	if err := a.Partition(t.Context(), other, strings.NewReader("h\n1\n")); err != nil {
		t.Fatal(err)
	}
	if err := a.StoreOutput(t.Context(), other, 0, strings.NewReader("h\n1\n2\n")); err != nil {
		t.Fatalf("another job consumed this job's quota: %v", err)
	}
}

type gatedArtifactReader struct {
	first   string
	tail    string
	reached chan struct{}
	release chan struct{}
	stage   int
}

func (r *gatedArtifactReader) Read(p []byte) (int, error) {
	r.stage++
	switch r.stage {
	case 1:
		return copy(p, r.first), nil
	case 2:
		close(r.reached)
		<-r.release
		return copy(p, r.tail), nil
	default:
		return 0, io.EOF
	}
}

func TestArtifactsConcurrentAggregateQuotaAndDuplicates(t *testing.T) {
	a := newTestArtifacts(t)
	j := partitionTestJob(t, a, "h\n1\n2\n", 1)
	a.MaxTotalOutputBytes = 12
	var sources [2]*gatedArtifactReader
	var done [2]chan error
	for i := range sources {
		r := &gatedArtifactReader{first: "h\none\n", tail: "extra\n", reached: make(chan struct{}), release: make(chan struct{})}
		sources[i], done[i] = r, make(chan error, 1)
		defer func() {
			select {
			case <-r.release:
			default:
				close(r.release)
			}
		}()
		go func(index int) { done[index] <- a.StoreOutput(t.Context(), j, index, r) }(i)
	}
	for _, r := range sources {
		select {
		case <-r.reached:
		case <-time.After(5 * time.Second):
			t.Fatal("uploads serialized or failed before reading both prefixes")
		}
	}
	if got := outputUsage(a, j.ID); got != 12 {
		t.Fatalf("in-flight quota = %d, want 12", got)
	}
	for i := range sources {
		noArtifact(t, a.OutputPath(j.ID, i))
	}
	if err := a.StoreOutput(t.Context(), j, 0, strings.NewReader("h\n")); !errors.Is(err, ErrOutputExists) {
		t.Fatalf("in-flight duplicate = %v", err)
	}
	close(sources[0].release)
	if err := <-done[0]; !errors.Is(err, ErrArtifactTooLarge) {
		t.Fatalf("aggregate overflow = %v", err)
	}
	if got := outputUsage(a, j.ID); got != 6 {
		t.Fatalf("quota after rollback = %d, want 6", got)
	}
	noArtifact(t, a.OutputPath(j.ID, 0)+".part")
	close(sources[1].release)
	if err := <-done[1]; err != nil {
		t.Fatal(err)
	}
	if got := readArtifact(t, a.OutputPath(j.ID, 1)); got != "h\none\nextra\n" {
		t.Fatalf("successful output = %q", got)
	}
	if err := a.StoreOutput(t.Context(), j, 0, strings.NewReader("h\n")); !errors.Is(err, ErrArtifactTooLarge) {
		t.Fatalf("published aggregate limit = %v", err)
	}
	if got := outputUsage(a, j.ID); got != 12 {
		t.Fatalf("quota after rejected retry = %d", got)
	}
}

func TestArtifactsQuotaAfterReopenAndCleanup(t *testing.T) {
	a := newTestArtifacts(t)
	j := partitionTestJob(t, a, "h\n1\n2\n", 1)
	if err := a.StoreOutput(t.Context(), j, 0, strings.NewReader("h\n1\n")); err != nil {
		t.Fatal(err)
	}
	reopened, err := NewArtifacts(a.Root)
	if err != nil {
		t.Fatal(err)
	}
	reopened.MaxTotalOutputBytes = 5
	if err := reopened.StoreOutput(t.Context(), j, 1, strings.NewReader("h\n")); !errors.Is(err, ErrArtifactTooLarge) {
		t.Fatalf("reopened quota = %v", err)
	}
	for range 2 {
		if err := reopened.Cleanup(j.ID); err != nil {
			t.Fatal(err)
		}
	}
	noArtifact(t, filepath.Join(a.Root, j.ID))
	if _, exists := reopened.quotas[j.ID]; exists {
		t.Fatal("cleanup retained quota state")
	}
	// A missing root must not leave stale quota reservations either.
	reopened.quotas[j.ID] = &artifactQuota{used: 10}
	if err := os.RemoveAll(reopened.Root); err != nil {
		t.Fatal(err)
	}
	if err := reopened.Cleanup(j.ID); err != nil {
		t.Fatal(err)
	}
	if _, exists := reopened.quotas[j.ID]; exists {
		t.Fatal("cleanup of missing root retained quota state")
	}
}

func TestArtifactsMergeOrderAndHeaderOnly(t *testing.T) {
	for _, allFiltered := range []bool{false, true} {
		t.Run(fmt.Sprintf("all-filtered=%t", allFiltered), func(t *testing.T) {
			a := newTestArtifacts(t)
			j := partitionTestJob(t, a, "input\n1\n2\n3\n", 1)
			outputs := []string{"out,note\n", "out,note\nsecond,\"two\nlines\"\n", "out,note\nthird,last\n"}
			if allFiltered {
				outputs[1], outputs[2] = outputs[0], outputs[0]
			}
			for i := len(outputs) - 1; i >= 0; i-- {
				if err := a.StoreOutput(t.Context(), j, i, strings.NewReader(outputs[i])); err != nil {
					t.Fatal(err)
				}
			}
			slices.Reverse(j.Tasks)
			if err := a.Merge(t.Context(), j); err != nil {
				t.Fatal(err)
			}
			want := outputs[0] + strings.TrimPrefix(outputs[1], outputs[0]) + strings.TrimPrefix(outputs[2], outputs[0])
			if got := readArtifact(t, a.ResultPath(j.ID)); got != want {
				t.Fatalf("merged = %q, want %q", got, want)
			}
			noArtifact(t, a.ResultPath(j.ID)+".part")
			for i := range outputs {
				noArtifact(t, a.OutputPath(j.ID, i))
				readArtifact(t, a.InputPath(j.ID, i)) // Input deletion belongs to the service.
			}
			if got := outputUsage(a, j.ID); got != 0 {
				t.Fatalf("merge retained %d output quota bytes", got)
			}
			if err := a.Merge(t.Context(), j); !errors.Is(err, ErrOutputExists) {
				t.Fatalf("remerge replaced existing result: %v", err)
			}
			if got := readArtifact(t, a.ResultPath(j.ID)); got != want {
				t.Fatalf("published result changed: %q", got)
			}
			if err := a.StoreOutput(t.Context(), j, 0, strings.NewReader(outputs[0])); !errors.Is(err, ErrOutputExists) {
				t.Fatalf("upload after consumed output = %v", err)
			}
		})
	}
}

func TestArtifactsMergeFailuresNeverPublish(t *testing.T) {
	for _, tc := range []struct {
		name     string
		second   string
		limit    int64
		breakCSV bool
		want     error
	}{
		{name: "different header", second: "other\n2\n", want: ErrInvalidCSV},
		{name: "different field count", second: "h,other\n2,3\n", want: ErrInvalidCSV},
		{name: "truncated stored output", second: "h\n2\n", breakCSV: true, want: ErrInvalidCSV},
		{name: "result over cap", second: "h\n2\n", limit: 5, want: ErrArtifactTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newTestArtifacts(t)
			j := partitionTestJob(t, a, "h\n1\n2\n", 1)
			for i, data := range []string{"h\n1\n", tc.second} {
				if err := a.StoreOutput(t.Context(), j, i, strings.NewReader(data)); err != nil {
					t.Fatal(err)
				}
			}
			if tc.breakCSV {
				if err := os.WriteFile(a.OutputPath(j.ID, 1), []byte("h\n\"broken"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if tc.limit != 0 {
				a.MaxTotalOutputBytes = tc.limit
			}
			if err := a.Merge(t.Context(), j); !errors.Is(err, tc.want) {
				t.Fatalf("Merge = %v, want %v", err, tc.want)
			}
			noArtifact(t, a.ResultPath(j.ID))
			noArtifact(t, a.ResultPath(j.ID)+".part")
			readArtifact(t, a.OutputPath(j.ID, 1))
		})
	}
}

func TestArtifactsMergeEncodedByteLimit(t *testing.T) {
	for _, limit := range []int64{6, 8} {
		t.Run(fmt.Sprintf("limit=%d", limit), func(t *testing.T) {
			a := newTestArtifacts(t)
			j := partitionTestJob(t, a, "h\n1\n", 1)
			a.MaxTotalOutputBytes = limit
			// Raw upload fits either cap; canonical CSV quotes leading spaces.
			if err := a.StoreOutput(t.Context(), j, 0, strings.NewReader("h\n  x\n")); err != nil {
				t.Fatal(err)
			}
			err := a.Merge(t.Context(), j)
			if limit == 6 {
				if !errors.Is(err, ErrArtifactTooLarge) {
					t.Fatalf("encoded result cap = %v", err)
				}
				noArtifact(t, a.ResultPath(j.ID))
				readArtifact(t, a.OutputPath(j.ID, 0))
			} else {
				if err != nil {
					t.Fatal(err)
				}
				if got := readArtifact(t, a.ResultPath(j.ID)); got != "h\n\"  x\"\n" {
					t.Fatalf("encoded result = %q", got)
				}
			}
			noArtifact(t, a.ResultPath(j.ID)+".part")
		})
	}
}

func TestArtifactsPartialFailuresAndCancellation(t *testing.T) {
	for _, cancel := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel=%t", cancel), func(t *testing.T) {
			a := newTestArtifacts(t)
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			failure := errors.New("broken transfer")
			chunks := []string{"h\n", "1\n", "2\n"}
			reads := 0
			src := artifactReadFunc(func(p []byte) (int, error) {
				if reads == len(chunks) {
					if cancel {
						stop()
						return 0, context.Canceled
					}
					return 0, failure
				}
				n := copy(p, chunks[reads])
				reads++
				return n, nil
			})
			j := &job.Job{ID: "partial", RowsPerChunk: 1}
			want := failure
			if cancel {
				want = context.Canceled
			}
			if err := a.Partition(ctx, j, src); !errors.Is(err, want) {
				t.Fatalf("Partition = %v, want %v", err, want)
			}
			noArtifact(t, filepath.Join(a.Root, j.ID))
			j = partitionTestJob(t, a, "h\n1\n", 1)
			ctx, stopOutput := context.WithCancel(t.Context())
			defer stopOutput()
			reads = 0
			output := artifactReadFunc(func(p []byte) (int, error) {
				if reads == 1 {
					if cancel {
						stopOutput()
						return 0, context.Canceled
					}
					return 0, failure
				}
				reads++
				return copy(p, "h\n1\n"), nil
			})
			if err := a.StoreOutput(ctx, j, 0, output); !errors.Is(err, want) {
				t.Fatalf("StoreOutput = %v, want %v", err, want)
			}
			noArtifact(t, a.OutputPath(j.ID, 0))
			noArtifact(t, a.OutputPath(j.ID, 0)+".part")
			if got := outputUsage(a, j.ID); got != 0 {
				t.Fatalf("partial output leaked %d bytes", got)
			}
			if err := a.StoreOutput(t.Context(), j, 0, strings.NewReader("h\n1\n")); err != nil {
				t.Fatal(err)
			}
			cancelled, stopMerge := context.WithCancel(t.Context())
			stopMerge()
			if err := a.Merge(cancelled, j); !errors.Is(err, context.Canceled) {
				t.Fatalf("cancelled Merge = %v", err)
			}
			noArtifact(t, a.ResultPath(j.ID))
			noArtifact(t, a.ResultPath(j.ID)+".part")
			readArtifact(t, a.OutputPath(j.ID, 0))
		})
	}
}

func TestArtifactsPathsRootAndSpace(t *testing.T) {
	a := newTestArtifacts(t)
	if a.MaxDatasetBytes != 20<<30 || a.MaxChunkBytes != 4<<30 || a.MaxTaskOutputBytes != 4<<30 || a.MaxTotalOutputBytes != 20<<30 || a.MaxTasks != 10000 {
		t.Fatalf("unexpected defaults: %+v", a)
	}
	for _, id := range []string{"", ".", "..", "../outside", "a/b", `a\b`, "/absolute", "C:drive", "has space", "nul\x00"} {
		if a.InputPath(id, 0) != "" || a.OutputPath(id, 0) != "" || a.ResultPath(id) != "" {
			t.Fatalf("unsafe paths accepted for %q", id)
		}
		j := &job.Job{ID: id, RowsPerChunk: 1, Tasks: []job.Task{{Index: 0}}}
		if a.Cleanup(id) == nil || a.Partition(t.Context(), j, strings.NewReader("h\n1\n")) == nil || a.StoreOutput(t.Context(), j, 0, strings.NewReader("h\n")) == nil || a.Merge(t.Context(), j) == nil {
			t.Fatalf("unsafe job ID accepted: %q", id)
		}
	}
	if a.InputPath("safe", -1) != "" || a.OutputPath("safe", -1) != "" {
		t.Fatal("negative index accepted")
	}
	if _, err := NewArtifacts(""); err == nil {
		t.Fatal("empty root accepted")
	}
	if err := a.CheckSpace(-1); err == nil {
		t.Fatal("negative space request accepted")
	}
	_, supported, err := artifactDiskAvailable(a.Root)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.CheckSpace(1<<63 - 1); supported && !errors.Is(err, ErrStorageFull) || !supported && err != nil {
		t.Fatalf("huge space request = %v", err)
	}
	for _, err := range []error{syscall.ENOSPC, syscall.EDQUOT} {
		if mapped := artifactError(&os.PathError{Op: "write", Path: "test", Err: err}); !errors.Is(mapped, ErrStorageFull) || !errors.Is(mapped, err) {
			t.Fatalf("disk error mapping = %v", mapped)
		}
	}
}

func TestArtifactsRejectSymlinksAndPreserveExistingJobs(t *testing.T) {
	a := newTestArtifacts(t)
	j := partitionTestJob(t, a, "h\n1\n", 1)
	if err := a.Partition(t.Context(), j, strings.NewReader("h\n2\n")); err == nil {
		t.Fatal("partition reused an existing job directory")
	}
	if got := readArtifact(t, a.InputPath(j.ID, 0)); got != "h\n1\n" {
		t.Fatalf("existing job overwritten: %q", got)
	}
	outside := t.TempDir()
	marker := filepath.Join(outside, "keep")
	if err := os.WriteFile(marker, []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(a.Root, "linked")
	if err := os.Symlink(outside, link); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if _, err := NewArtifacts(link); err == nil {
		t.Fatal("symlink artifact root accepted")
	}
	linked := &job.Job{ID: "linked", Tasks: []job.Task{{Index: 0}}}
	if err := a.StoreOutput(t.Context(), linked, 0, strings.NewReader("h\n")); err == nil {
		t.Fatal("symlink job directory accepted")
	}
	if err := a.Cleanup(linked.ID); err != nil {
		t.Fatal(err)
	}
	if got := readArtifact(t, marker); got != "keep" {
		t.Fatal("cleanup escaped storage root")
	}
}
