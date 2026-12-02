package coordinator

import (
	"context"
	"distributed-job-runner/internal/job"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func coordinatorStoreJob() job.Job {
	j := coordinatorJob("stored")
	j.Status = job.StatusQueued
	j.Tasks = []job.Task{{ID: "first", Index: 0, Status: job.TaskRunning}, {ID: "second", Index: 1, Status: job.TaskPending}}
	j.WorkerLogs = []job.WorkerLog{{WorkerID: 3, Tasks: []job.TaskLog{{TaskID: "first", Logs: "initial\n"}}}, {WorkerID: 9, Tasks: []job.TaskLog{}}}
	j.LogBytes = len("initial\n")
	return j
}

func TestMemoryJobStoreLifecycleAndDeepCopies(t *testing.T) {
	s, ctx := NewMemoryJobStore(), t.Context()
	want, input := coordinatorStoreJob(), coordinatorStoreJob()
	if err := s.Create(ctx, &input); err != nil {
		t.Fatal(err)
	}
	input.RepoURL, input.Tasks[0].Status, input.WorkerLogs[0].Tasks[0].Logs = "changed", job.TaskFailed, "changed"
	input.WorkerLogs[0].WorkerID = 99
	got, err := s.Get(ctx, want.ID)
	if err != nil || !reflect.DeepEqual(got, &want) {
		t.Fatalf("Create did not deep copy input: %+v, %v; want %+v", got, err, want)
	}
	got.DockerfilePath, got.Tasks[0].ID, got.WorkerLogs[0].Tasks[0].Logs = "changed", "changed", "changed"
	got.WorkerLogs[0].Tasks = append(got.WorkerLogs[0].Tasks, job.TaskLog{TaskID: "local"})
	duplicate := coordinatorStoreJob()
	duplicate.RepoURL = "replacement"
	if err := s.Create(ctx, &duplicate); err == nil {
		t.Error("duplicate job accepted")
	}
	snapshot, err := s.Get(ctx, want.ID)
	if err != nil || !reflect.DeepEqual(snapshot, &want) || snapshot == got {
		t.Fatalf("Get/duplicate Create changed stored job: %+v, %v", snapshot, err)
	}
	for _, err := range []error{
		s.SetImageRef(ctx, want.ID, coordinatorImage(want.ID)),
		s.UpdateStatus(ctx, want.ID, job.StatusFailed),
		s.AssignTask(ctx, want.ID, 9, "second"),
		s.AppendLog(ctx, want.ID, 9, "second", "line"),
		s.AppendLog(ctx, want.ID, 9, "second", ""),
		s.SetTaskStatus(ctx, want.ID, "second", job.TaskCompleted, ""),
		s.SetTaskStatus(ctx, want.ID, "first", job.TaskFailed, "bad output"),
		s.SetError(ctx, want.ID, "job failed"),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	want.ImageRef, want.Status, want.Error = coordinatorImage(want.ID), job.StatusFailed, "job failed"
	want.Tasks[0].Status, want.Tasks[0].Error, want.Tasks[1].Status = job.TaskFailed, "bad output", job.TaskCompleted
	want.WorkerLogs[1].Tasks = []job.TaskLog{{TaskID: "second", Logs: "line\n\n"}}
	want.LogBytes += len("line\n\n")
	updated, err := s.Get(ctx, want.ID)
	if err != nil || !reflect.DeepEqual(updated, &want) {
		t.Errorf("updated job = %+v, %v; want %+v", updated, err, want)
	}
	original := coordinatorStoreJob()
	if !reflect.DeepEqual(snapshot, &original) {
		t.Errorf("store update mutated earlier snapshot: %+v", snapshot)
	}
}

func TestMemoryJobStoreMissingAndCanceled(t *testing.T) {
	s := NewMemoryJobStore()
	want := coordinatorStoreJob()
	if err := s.Create(t.Context(), &want); err != nil {
		t.Fatal(err)
	}
	ops := []struct {
		name string
		run  func(context.Context, string) error
	}{
		{"create", func(ctx context.Context, id string) error {
			j := coordinatorJob(id)
			return s.Create(ctx, &j)
		}},
		{"get", func(ctx context.Context, id string) error {
			got, err := s.Get(ctx, id)
			if err != nil && got != nil {
				t.Errorf("Get returned a job on error: %+v", got)
			}
			return err
		}},
		{"status", func(ctx context.Context, id string) error { return s.UpdateStatus(ctx, id, job.StatusFailed) }},
		{"image", func(ctx context.Context, id string) error { return s.SetImageRef(ctx, id, "changed") }},
		{"assign", func(ctx context.Context, id string) error { return s.AssignTask(ctx, id, 9, "second") }},
		{"log", func(ctx context.Context, id string) error { return s.AppendLog(ctx, id, 3, "first", "changed") }},
		{"task status", func(ctx context.Context, id string) error {
			return s.SetTaskStatus(ctx, id, "first", job.TaskFailed, "changed")
		}},
		{"error", func(ctx context.Context, id string) error { return s.SetError(ctx, id, "changed") }},
	}
	for _, op := range ops {
		t.Run(op.name, func(t *testing.T) {
			if op.name != "create" {
				if err := op.run(t.Context(), "missing"); !errors.Is(err, ErrJobNotFound) {
					t.Errorf("missing job error = %v, want ErrJobNotFound", err)
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			for _, id := range []string{want.ID, "missing"} {
				if err := op.run(ctx, id); !errors.Is(err, context.Canceled) {
					t.Errorf("canceled operation on %s = %v", id, err)
				}
			}
		})
	}
	for _, tc := range []struct {
		name string
		err  error
		want error
	}{
		{"assign worker", s.AssignTask(t.Context(), want.ID, -1, "second"), ErrWorkerNotFound},
		{"assign task", s.AssignTask(t.Context(), want.ID, 3, "missing"), ErrTaskNotFound},
		{"log worker", s.AppendLog(t.Context(), want.ID, 99, "first", "bad"), ErrWorkerNotFound},
		{"log unassigned task", s.AppendLog(t.Context(), want.ID, 3, "second", "bad"), ErrTaskNotFound},
		{"log missing task", s.AppendLog(t.Context(), want.ID, 3, "missing", "bad"), ErrTaskNotFound},
		{"status task", s.SetTaskStatus(t.Context(), want.ID, "missing", job.TaskFailed, "bad"), ErrTaskNotFound},
	} {
		if !errors.Is(tc.err, tc.want) {
			t.Errorf("%s = %v, want %v", tc.name, tc.err, tc.want)
		}
	}
	got, err := s.Get(t.Context(), want.ID)
	if err != nil || !reflect.DeepEqual(got, &want) {
		t.Errorf("rejected operations changed job: %+v, %v", got, err)
	}
	if got, err := s.Get(t.Context(), "missing"); got != nil || !errors.Is(err, ErrJobNotFound) {
		t.Errorf("canceled Create inserted job: %+v, %v", got, err)
	}
}

func TestMemoryJobStoreTruncatesLogsAcrossWorkersAndTasks(t *testing.T) {
	s, ctx := NewMemoryJobStore(), t.Context()
	j := coordinatorStoreJob()
	if err := s.Create(ctx, &j); err != nil {
		t.Fatal(err)
	}
	large := strings.Repeat("x", MaxJobLogBytes-j.LogBytes-2)
	for _, err := range []error{
		s.AssignTask(ctx, j.ID, 9, "second"),
		s.AppendLog(ctx, j.ID, 3, "first", large),
		s.AppendLog(ctx, j.ID, 9, "second", "tail"),
		s.AppendLog(ctx, j.ID, 3, "first", "discarded"),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.Get(ctx, j.ID)
	if err != nil {
		t.Fatal(err)
	}
	first, second := got.WorkerLogs[0].Tasks[0].Logs, got.WorkerLogs[1].Tasks[0].Logs
	if first != "initial\n"+large+"\n" || second != "t" || len(first)+len(second) != MaxJobLogBytes || got.LogBytes != MaxJobLogBytes || !got.LogsTruncated {
		t.Errorf("log cap: lengths = %d/%d, bytes = %d, truncated = %v", len(first), len(second), got.LogBytes, got.LogsTruncated)
	}
}

func TestMemoryJobStoreConcurrentAccess(t *testing.T) {
	s, ctx := NewMemoryJobStore(), t.Context()
	j := coordinatorStoreJob()
	for i := range 8 {
		j.Tasks = append(j.Tasks, job.Task{ID: fmt.Sprintf("concurrent-%d", i), Index: i + 2, Status: job.TaskPending})
	}
	if err := s.Create(ctx, &j); err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	var duplicateWins atomic.Int32
	for i := range 8 {
		wg.Go(func() {
			<-start
			duplicate := coordinatorJob("duplicate")
			if err := s.Create(ctx, &duplicate); err == nil {
				duplicateWins.Add(1)
			}
			taskID := fmt.Sprintf("concurrent-%d", i)
			if err := s.AssignTask(ctx, j.ID, 9, taskID); err != nil {
				t.Error(err)
				return
			}
			for range 20 {
				for _, err := range []error{
					s.UpdateStatus(ctx, j.ID, job.StatusRunning),
					s.SetImageRef(ctx, j.ID, coordinatorImage(j.ID)),
					s.SetError(ctx, j.ID, "message"),
					s.AppendLog(ctx, j.ID, 3, "first", fmt.Sprint(i)),
				} {
					if err != nil {
						t.Error(err)
					}
				}
				got, err := s.Get(ctx, j.ID)
				if err != nil {
					t.Error(err)
					return
				}
				got.Tasks[0].Status, got.WorkerLogs[0].Tasks[0].Logs = job.TaskFailed, "local mutation"
			}
			if err := s.SetTaskStatus(ctx, j.ID, taskID, job.TaskCompleted, ""); err != nil {
				t.Error(err)
			}
		})
	}
	close(start)
	wg.Wait()
	if duplicateWins.Load() != 1 {
		t.Errorf("concurrent duplicate Create successes = %d, want 1", duplicateWins.Load())
	}
	got, err := s.Get(ctx, j.ID)
	if err != nil {
		t.Fatal(err)
	}
	logs := got.WorkerLogs[0].Tasks[0].Logs
	if got.Status != job.StatusRunning || got.ImageRef != coordinatorImage(j.ID) || got.Error != "message" || got.Tasks[0].Status != job.TaskRunning || strings.Count(logs, "\n") != 161 || got.LogBytes != len(logs) || len(got.WorkerLogs[1].Tasks) != 8 {
		t.Errorf("concurrent updates lost or snapshot mutation leaked: %+v", got)
	}
	for i := range 8 {
		if count := strings.Count(logs, fmt.Sprintf("%d\n", i)); count != 20 {
			t.Errorf("worker %d log count = %d, want 20", i, count)
		}
		if got.Tasks[i+2].Status != job.TaskCompleted {
			t.Errorf("concurrent task = %+v", got.Tasks[i+2])
		}
	}
}
