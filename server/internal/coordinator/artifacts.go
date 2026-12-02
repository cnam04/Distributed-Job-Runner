package coordinator

import (
	"cmp"
	"context"
	"crypto/rand"
	"distributed-job-runner/internal/job"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
)

var (
	ErrArtifactTooLarge = errors.New("artifact exceeds storage limit")
	ErrInvalidCSV       = errors.New("invalid CSV")
	ErrStorageFull      = errors.New("artifact storage is full")
	ErrOutputExists     = errors.New("task output already exists")
)

// Use one Artifacts instance per private root and configure limits before use.
// Aggregate output quotas are per job, including in-flight uploads.
type Artifacts struct {
	Root                string
	MaxDatasetBytes     int64
	MaxChunkBytes       int64
	MaxTaskOutputBytes  int64
	MaxTotalOutputBytes int64
	MaxTasks            int

	mu     sync.Mutex
	quotas map[string]*artifactQuota
}

type artifactQuota struct{ used int64 }

func NewArtifacts(root string) (*Artifacts, error) {
	if strings.TrimSpace(root) == "" {
		return nil, errors.New("artifact root is required")
	}
	root, err := filepath.Abs(root)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, artifactError(err)
	}
	info, err := os.Lstat(root)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, errors.New("artifact root must be a directory, not a symlink")
	}
	return &Artifacts{
		Root: root, MaxDatasetBytes: 20 << 30, MaxChunkBytes: 4 << 30,
		MaxTaskOutputBytes: 4 << 30, MaxTotalOutputBytes: 20 << 30, MaxTasks: 10000,
		quotas: make(map[string]*artifactQuota),
	}, nil
}

// Generated IDs use only ASCII letters, digits, hyphens, and underscores.
func validArtifactJobID(id string) bool {
	if id == "" || len(id) > 128 || !filepath.IsLocal(id) {
		return false
	}
	for _, c := range id {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}

// Path accessors return an empty string for invalid IDs or indices.
func (a *Artifacts) InputPath(jobID string, index int) string {
	if !validArtifactJobID(jobID) || index < 0 {
		return ""
	}
	return filepath.Join(a.Root, jobID, artifactName("input", index))
}

func (a *Artifacts) OutputPath(jobID string, index int) string {
	if !validArtifactJobID(jobID) || index < 0 {
		return ""
	}
	return filepath.Join(a.Root, jobID, artifactName("output", index))
}

func (a *Artifacts) ResultPath(jobID string) string {
	if !validArtifactJobID(jobID) {
		return ""
	}
	return filepath.Join(a.Root, jobID, "result.csv")
}

func artifactName(kind string, index int) string {
	return kind + "-" + strconv.Itoa(index) + ".csv"
}

func (a *Artifacts) openJob(jobID string) (*os.Root, error) {
	if !validArtifactJobID(jobID) {
		return nil, errors.New("invalid artifact job ID")
	}
	root, err := os.OpenRoot(a.Root)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	info, err := root.Lstat(jobID)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return nil, errors.New("artifact job path is not a directory")
	}
	return root.OpenRoot(jobID)
}

// Partition reads directly into chunks. encoding/csv buffers a complete record:
// memory is O(largest CSV record), with no hard per-record allocation cap.
func (a *Artifacts) Partition(ctx context.Context, j *job.Job, src io.Reader) (err error) {
	defer func() { err = artifactError(err) }()
	if j == nil || !validArtifactJobID(j.ID) {
		return errors.New("invalid artifact job ID")
	}
	if j.RowsPerChunk <= 0 {
		return errors.New("rowsPerChunk must be positive")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	root, err := os.OpenRoot(a.Root)
	if err != nil {
		return err
	}
	defer root.Close()
	// Never reuse a job directory or remove artifacts owned by another request.
	if err := root.Mkdir(j.ID, 0o700); err != nil {
		return err
	}
	var file *os.File
	defer func() {
		if file != nil {
			err = errors.Join(err, file.Close())
		}
		if err != nil {
			j.Tasks, j.DatasetBytes = nil, 0
			err = errors.Join(err, root.RemoveAll(j.ID))
		}
	}()
	dir, err := root.OpenRoot(j.ID)
	if err != nil {
		return err
	}
	defer dir.Close()
	input := &artifactReader{ctx: ctx, src: src, max: a.MaxDatasetBytes}
	reader := csv.NewReader(input)
	header, err := artifactHeader(ctx, reader)
	if err != nil {
		return err
	}
	// Count with the same encoder used for writing, including quotes and newlines.
	var size artifactCSVSize
	sizer := csv.NewWriter(&size)
	if err := sizer.Write(header); err != nil {
		return err
	}
	sizer.Flush()
	if err := sizer.Error(); err != nil {
		return err
	}
	headerBytes := int64(size)
	var tasks []job.Task
	var writer *csv.Writer
	var chunkBytes int64
	rows := 0
	finish := func() error {
		name := artifactName("input", len(tasks)-1)
		err := finishArtifactCSV(file, writer)
		file = nil
		if err != nil {
			return err
		}
		return dir.Rename(name+".part", name)
	}
	for {
		record, readErr := artifactRecord(ctx, reader)
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return readErr
		}
		size = 0
		if err := sizer.Write(record); err != nil {
			return err
		}
		sizer.Flush()
		if err := sizer.Error(); err != nil {
			return err
		}
		recordBytes := int64(size)
		if headerBytes > a.MaxChunkBytes || recordBytes > a.MaxChunkBytes-headerBytes {
			return ErrArtifactTooLarge
		}
		if file != nil && (rows >= j.RowsPerChunk || recordBytes > a.MaxChunkBytes-chunkBytes) {
			if err := finish(); err != nil {
				return err
			}
		}
		if file == nil {
			if len(tasks) >= a.MaxTasks {
				return ErrArtifactTooLarge
			}
			var id [16]byte
			if _, err := rand.Read(id[:]); err != nil {
				return err
			}
			index := len(tasks)
			file, err = dir.OpenFile(artifactName("input", index)+".part", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
			if err != nil {
				return err
			}
			writer = csv.NewWriter(file)
			if err := writer.Write(header); err != nil {
				return err
			}
			chunkBytes, rows = headerBytes, 0
			tasks = append(tasks, job.Task{ID: fmt.Sprintf("%x", id), JobID: j.ID, Index: index, Status: job.TaskPending})
		}
		if err := writer.Write(record); err != nil {
			return err
		}
		chunkBytes += recordBytes
		rows++
	}
	if file == nil {
		return fmt.Errorf("%w: dataset must contain a header and data", ErrInvalidCSV)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := finish(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	j.Tasks, j.DatasetBytes = tasks, input.n
	return nil
}

func (a *Artifacts) StoreOutput(ctx context.Context, j *job.Job, index int, src io.Reader) (err error) {
	defer func() { err = artifactError(err) }()
	if j == nil || index < 0 || !slices.ContainsFunc(j.Tasks, func(t job.Task) bool { return t.Index == index }) {
		return errors.New("invalid artifact task index")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	dir, err := a.openJob(j.ID)
	if err != nil {
		return err
	}
	defer dir.Close()
	name := artifactName("output", index)
	file, err := dir.OpenFile(name+".part", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, os.ErrExist) {
		return ErrOutputExists
	}
	if err != nil {
		return err
	}
	var output *artifactWriter
	closed := false
	defer func() {
		if !closed {
			err = errors.Join(err, file.Close())
		}
		if err != nil {
			err = errors.Join(err, dir.Remove(name+".part"))
			if output != nil {
				a.mu.Lock()
				output.quota.used -= output.n
				a.mu.Unlock()
			}
		}
	}()
	for _, existing := range []string{name, "result.csv", "result.csv.part"} {
		if _, err := dir.Lstat(existing); err == nil {
			return ErrOutputExists
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	quota, err := a.outputQuota(j.ID, dir)
	if err != nil {
		return err
	}
	output = &artifactWriter{ctx: ctx, dst: file, max: a.MaxTaskOutputBytes, artifacts: a, quota: quota}
	reader := csv.NewReader(io.TeeReader(src, output))
	if _, err := artifactHeader(ctx, reader); err != nil {
		return err
	}
	for {
		_, err := artifactRecord(ctx, reader)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	err = errors.Join(file.Sync(), file.Close())
	closed = true
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return dir.Rename(name+".part", name)
}

// outputQuota also accounts for published files after a process restart. The
// mutex protects quota bookkeeping, never a complete upload or CSV parse.
func (a *Artifacts) outputQuota(jobID string, dir *os.Root) (*artifactQuota, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if q := a.quotas[jobID]; q != nil {
		return q, nil
	}
	entries, err := fs.ReadDir(dir.FS(), ".")
	if err != nil {
		return nil, err
	}
	q := &artifactQuota{}
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), "output-") || !strings.HasSuffix(entry.Name(), ".csv") {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() {
			return nil, errors.New("output is not a regular file")
		}
		if info.Size() > a.MaxTotalOutputBytes-q.used {
			return nil, ErrArtifactTooLarge
		}
		q.used += info.Size()
	}
	if a.quotas == nil {
		a.quotas = make(map[string]*artifactQuota)
	}
	a.quotas[jobID] = q
	return q, nil
}

// Merge consumes outputs in ascending task index, not completion/slice order.
// On failure, already-consumed outputs are not retryable; the job must fail.
func (a *Artifacts) Merge(ctx context.Context, j *job.Job) (err error) {
	defer func() { err = artifactError(err) }()
	if j == nil || len(j.Tasks) == 0 {
		return fmt.Errorf("%w: no task outputs", ErrInvalidCSV)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	tasks := slices.Clone(j.Tasks)
	slices.SortFunc(tasks, func(a, b job.Task) int { return cmp.Compare(a.Index, b.Index) })
	for i, task := range tasks {
		if task.Index < 0 || i > 0 && task.Index == tasks[i-1].Index {
			return errors.New("invalid artifact task indices")
		}
	}
	dir, err := a.openJob(j.ID)
	if err != nil {
		return err
	}
	defer dir.Close()
	file, err := dir.OpenFile("result.csv.part", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if errors.Is(err, os.ErrExist) {
		return ErrOutputExists
	}
	if err != nil {
		return err
	}
	closed := false
	defer func() {
		if !closed {
			err = errors.Join(err, file.Close())
		}
		if err != nil {
			err = errors.Join(err, dir.Remove("result.csv.part"))
		}
	}()
	if _, err := dir.Lstat("result.csv"); err == nil {
		return ErrOutputExists
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	writer := csv.NewWriter(&artifactWriter{ctx: ctx, dst: file, max: a.MaxTotalOutputBytes})
	var header []string
	for _, task := range tasks {
		name := artifactName("output", task.Index)
		var size int64
		if err := func() (err error) {
			part, err := dir.Open(name)
			if err != nil {
				return err
			}
			defer func() { err = errors.Join(err, part.Close()) }()
			info, err := part.Stat()
			if err != nil {
				return err
			}
			if !info.Mode().IsRegular() {
				return errors.New("output is not a regular file")
			}
			size = info.Size()
			reader := csv.NewReader(part)
			partHeader, err := artifactHeader(ctx, reader)
			if err != nil {
				return err
			}
			if header == nil {
				header = partHeader
				if err := writer.Write(header); err != nil {
					return err
				}
			} else if !slices.Equal(header, partHeader) {
				return fmt.Errorf("%w: output headers differ", ErrInvalidCSV)
			}
			for {
				record, err := artifactRecord(ctx, reader)
				if errors.Is(err, io.EOF) {
					return nil
				}
				if err != nil {
					return err
				}
				if err := writer.Write(record); err != nil {
					return err
				}
			}
		}(); err != nil {
			return err
		}
		writer.Flush()
		if err := writer.Error(); err != nil {
			return err
		}
		if err := file.Sync(); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := dir.Remove(name); err != nil {
			return err
		}
		a.mu.Lock()
		if q := a.quotas[j.ID]; q != nil {
			q.used -= size
		}
		a.mu.Unlock()
	}
	err = finishArtifactCSV(file, writer)
	closed = true
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return dir.Rename("result.csv.part", "result.csv")
}

// Cleanup is idempotent. As with job lifecycle changes, the caller must stop
// active operations for this job before cleanup or reusing its ID.
func (a *Artifacts) Cleanup(jobID string) error {
	if !validArtifactJobID(jobID) {
		return errors.New("invalid artifact job ID")
	}
	root, err := os.OpenRoot(a.Root)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return artifactError(err)
	}
	if root != nil {
		defer root.Close()
		if err := root.RemoveAll(jobID); err != nil {
			return artifactError(err)
		}
	}
	a.mu.Lock()
	delete(a.quotas, jobID)
	a.mu.Unlock()
	return nil
}

// CheckSpace is an advisory check, not a reservation. Actual write failures
// still map to ErrStorageFull. Unsupported platforms skip the disk probe.
func (a *Artifacts) CheckSpace(required int64) error {
	if required < 0 {
		return errors.New("required storage must not be negative")
	}
	available, supported, err := artifactDiskAvailable(a.Root)
	if err != nil {
		return artifactError(err)
	}
	const reserve = 16 << 20
	if supported && available < uint64(required)+reserve {
		return ErrStorageFull
	}
	return nil
}

func artifactRecord(ctx context.Context, reader *csv.Reader) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	record, err := reader.Read()
	if ctxErr := ctx.Err(); ctxErr != nil {
		return nil, ctxErr
	}
	var parseErr *csv.ParseError
	if errors.As(err, &parseErr) {
		err = fmt.Errorf("%w: %w", ErrInvalidCSV, err)
	}
	return record, err
}

func artifactHeader(ctx context.Context, reader *csv.Reader) ([]string, error) {
	header, err := artifactRecord(ctx, reader)
	if errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%w: missing header", ErrInvalidCSV)
	}
	if err != nil {
		return nil, err
	}
	for _, field := range header {
		if strings.TrimSpace(field) == "" {
			return nil, fmt.Errorf("%w: blank header field", ErrInvalidCSV)
		}
	}
	return header, nil
}

func finishArtifactCSV(file *os.File, writer *csv.Writer) error {
	writer.Flush()
	return errors.Join(writer.Error(), file.Sync(), file.Close())
}

type artifactCSVSize int64

func (s *artifactCSVSize) Write(p []byte) (int, error) {
	*s += artifactCSVSize(len(p))
	return len(p), nil
}

type artifactReader struct {
	ctx context.Context
	src io.Reader
	max int64
	n   int64
}

func (r *artifactReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	remaining := r.max - r.n
	if remaining < 0 {
		return 0, ErrArtifactTooLarge
	}
	if int64(len(p)) > remaining {
		p = p[:remaining+1]
	}
	n, err := r.src.Read(p)
	r.n += int64(n)
	if int64(n) > remaining {
		err = ErrArtifactTooLarge
	}
	return n, err
}

type artifactWriter struct {
	ctx       context.Context
	dst       io.Writer
	max       int64
	n         int64
	artifacts *Artifacts
	quota     *artifactQuota
}

func (w *artifactWriter) Write(p []byte) (int, error) {
	if err := w.ctx.Err(); err != nil {
		return 0, err
	}
	size := int64(len(p))
	if size > w.max-w.n {
		return 0, ErrArtifactTooLarge
	}
	if w.quota != nil {
		w.artifacts.mu.Lock()
		if size > w.artifacts.MaxTotalOutputBytes-w.quota.used {
			w.artifacts.mu.Unlock()
			return 0, ErrArtifactTooLarge
		}
		w.quota.used += size
		w.artifacts.mu.Unlock()
	}
	n, err := w.dst.Write(p)
	w.n += int64(n)
	if w.quota != nil && int64(n) != size {
		w.artifacts.mu.Lock()
		w.quota.used -= size - int64(n)
		w.artifacts.mu.Unlock()
	}
	if n < len(p) && err == nil {
		err = io.ErrShortWrite
	}
	return n, err
}

func artifactError(err error) error {
	if errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EDQUOT) {
		return fmt.Errorf("%w: %w", ErrStorageFull, err)
	}
	return err
}
