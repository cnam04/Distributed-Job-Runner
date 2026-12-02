package coordinator

import (
	"distributed-job-runner/internal/job"
	"io"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Opt in on a disk with enough free space: LARGE_CSV_BYTES=15000000000 go test
// -run TestLargeCSVArtifacts -v ./internal/coordinator. No large fixture is kept.
func TestLargeCSVArtifacts(t *testing.T) {
	raw := os.Getenv("LARGE_CSV_BYTES")
	if raw == "" {
		t.Skip("set LARGE_CSV_BYTES to exercise a generated dataset")
	}
	size, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || size < 1024 {
		t.Fatal("LARGE_CSV_BYTES must be at least 1024")
	}
	a := newTestArtifacts(t)
	if err := a.CheckSpace(size + min(size, a.MaxChunkBytes)); err != nil {
		t.Fatal(err)
	}
	// Fixed-size records give an exact expected result without buffering input.
	row := strings.Repeat("x", 1023) + "\n"
	dataBytes := size / int64(len(row)) * int64(len(row))
	input := io.MultiReader(strings.NewReader("value\n"), io.LimitReader(&repeatedCSV{row: row}, dataBytes))
	j := job.Job{ID: "large-csv", RowsPerChunk: 65536}
	var peak atomic.Uint64
	stop := make(chan struct{})
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			var stats runtime.MemStats
			runtime.ReadMemStats(&stats)
			peak.Store(max(peak.Load(), stats.HeapAlloc))
			select {
			case <-stop:
				return
			case <-ticker.C:
			}
		}
	}()
	defer func() { close(stop); <-finished }()
	if err := a.Partition(t.Context(), &j, input); err != nil {
		t.Fatal(err)
	}
	for _, task := range j.Tasks {
		file, err := os.Open(a.InputPath(j.ID, task.Index))
		if err != nil {
			t.Fatal(err)
		}
		err = a.StoreOutput(t.Context(), &j, task.Index, file)
		file.Close()
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(a.InputPath(j.ID, task.Index)); err != nil {
			t.Fatal(err)
		}
	}
	if err := a.Merge(t.Context(), &j); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(a.ResultPath(j.ID))
	if err != nil || info.Size() != dataBytes+6 || j.DatasetBytes != dataBytes+6 {
		t.Fatalf("result size mismatch: info=%v error=%v input=%d", info, err, j.DatasetBytes)
	}
	t.Logf("dataset=%d bytes, tasks=%d, sampled peak Go heap=%d bytes", j.DatasetBytes, len(j.Tasks), peak.Load())
}

type repeatedCSV struct {
	row    string
	offset int
}

func (r *repeatedCSV) Read(p []byte) (int, error) {
	n := 0
	for n < len(p) {
		written := copy(p[n:], r.row[r.offset:])
		n += written
		r.offset = (r.offset + written) % len(r.row)
	}
	return n, nil
}
