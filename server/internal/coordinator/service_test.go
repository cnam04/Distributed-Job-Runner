package coordinator

import (
	"context"
	"distributed-job-runner/internal/job"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func coordinatorJob(id string) job.Job {
	return job.Job{ID: id, RepoURL: "https://github.com/example/" + id, DockerfilePath: "docker/" + id + ".Dockerfile", RowsPerChunk: 1, ArtifactToken: "token-" + id}
}

func coordinatorImage(id string) string { return "ghcr.io/example/jobs:" + id }

type coordinatorWorkerFunc func(context.Context, job.JobSpec) error

func (f coordinatorWorkerFunc) Run(ctx context.Context, spec job.JobSpec) error { return f(ctx, spec) }

type coordinatorFake struct {
	*MemoryJobStore
	t         *testing.T
	artifacts *Artifacts
	mu        sync.Mutex
	calls     []string
	repos     []*coordinatorRepoFake
	failures  map[string]error
	before    func(context.Context, string)
	run       func(context.Context, int, job.JobSpec) error
}

func newCoordinatorFake(t *testing.T) *coordinatorFake {
	t.Helper()
	return &coordinatorFake{MemoryJobStore: NewMemoryJobStore(), t: t, artifacts: newTestArtifacts(t), failures: make(map[string]error)}
}

func (f *coordinatorFake) partition(id, data string) *job.Job {
	f.t.Helper()
	j := coordinatorJob(id)
	if err := f.artifacts.Partition(f.t.Context(), &j, strings.NewReader(data)); err != nil {
		f.t.Fatal(err)
	}
	return &j
}

func (f *coordinatorFake) call(ctx context.Context, stage string) error {
	f.mu.Lock()
	f.calls = append(f.calls, stage)
	f.mu.Unlock()
	if f.before != nil {
		f.before(ctx, stage)
	}
	if err := f.failures[stage]; err != nil {
		return err
	}
	if ctx != nil {
		return ctx.Err()
	}
	return nil
}

func (f *coordinatorFake) service(workers int) *Service {
	s := &Service{Images: f, Jobs: f, Artifacts: f.artifacts, PublicURL: "https://coordinator.example/"}
	s.NewRepo = func() RepoFetcher {
		f.call(nil, "repo")
		r := &coordinatorRepoFake{fake: f}
		f.mu.Lock()
		f.repos = append(f.repos, r)
		f.mu.Unlock()
		return r
	}
	for workerID := range workers {
		s.Workers = append(s.Workers, coordinatorWorkerFunc(func(ctx context.Context, spec job.JobSpec) error {
			return f.dispatch(ctx, workerID, spec)
		}))
	}
	return s
}

type coordinatorRepoFake struct {
	fake    *coordinatorFake
	path    string
	cleaned bool
}

func (r *coordinatorRepoFake) GetRepo(ctx context.Context, link string) (string, error) {
	r.path = "/repos/" + strings.TrimPrefix(link, "https://github.com/example/")
	return r.path, r.fake.call(ctx, "fetch")
}

func (r *coordinatorRepoFake) CleanupRepo() error {
	if r.cleaned {
		r.fake.t.Error("repository cleaned more than once")
	}
	r.cleaned = true
	return r.fake.call(nil, "cleanup")
}

func (f *coordinatorFake) Create(ctx context.Context, j *job.Job) error {
	if j.Status != job.StatusQueued {
		f.t.Errorf("created status = %q, want queued", j.Status)
	}
	if err := f.call(ctx, "queued"); err != nil {
		return err
	}
	return f.MemoryJobStore.Create(ctx, j)
}

func (f *coordinatorFake) UpdateStatus(ctx context.Context, id string, status job.Status) error {
	if err := f.call(ctx, string(status)); err != nil {
		return err
	}
	return f.MemoryJobStore.UpdateStatus(ctx, id, status)
}

func (f *coordinatorFake) SetImageRef(ctx context.Context, id, ref string) error {
	if err := f.call(ctx, "imageRef"); err != nil {
		return err
	}
	return f.MemoryJobStore.SetImageRef(ctx, id, ref)
}

func (f *coordinatorFake) AssignTask(ctx context.Context, id string, workerID int, taskID string) error {
	if err := f.call(ctx, "assign"); err != nil {
		return err
	}
	return f.MemoryJobStore.AssignTask(ctx, id, workerID, taskID)
}

func (f *coordinatorFake) SetTaskStatus(ctx context.Context, id, taskID string, status job.TaskStatus, message string) error {
	if err := f.call(ctx, "taskStatus"); err != nil {
		return err
	}
	return f.MemoryJobStore.SetTaskStatus(ctx, id, taskID, status, message)
}

func (f *coordinatorFake) SetError(ctx context.Context, id, message string) error {
	if err := f.call(ctx, "error"); err != nil {
		return err
	}
	return f.MemoryJobStore.SetError(ctx, id, message)
}

func (f *coordinatorFake) Build(ctx context.Context, repoPath, dockerfilePath, id string) (string, error) {
	if repoPath != "/repos/"+id || dockerfilePath != coordinatorJob(id).DockerfilePath {
		f.t.Errorf("build inputs = %q, %q, %q", repoPath, dockerfilePath, id)
	}
	return coordinatorImage(id), f.call(ctx, "build")
}

func (f *coordinatorFake) Push(ctx context.Context, ref string) error {
	id := strings.TrimPrefix(ref, "ghcr.io/example/jobs:")
	j, err := f.MemoryJobStore.Get(ctx, id)
	if err != nil {
		return err
	}
	if j.ImageRef != ref || j.Status != job.StatusBuilding {
		f.t.Errorf("job before push = %+v", j)
	}
	return f.call(ctx, "push")
}

func (f *coordinatorFake) dispatch(ctx context.Context, workerID int, spec job.JobSpec) error {
	j, err := f.MemoryJobStore.Get(ctx, spec.JobID)
	if err != nil {
		return err
	}
	base := "https://coordinator.example/jobs/" + j.ID + "/tasks/" + spec.TaskID
	want := job.JobSpec{JobID: j.ID, TaskID: spec.TaskID, ImageRef: coordinatorImage(j.ID), InputURL: base + "/input", OutputURL: base + "/output", ArtifactToken: j.ArtifactToken, MaxInputBytes: f.artifacts.MaxChunkBytes, MaxOutputBytes: f.artifacts.MaxTaskOutputBytes}
	index := slices.IndexFunc(j.Tasks, func(task job.Task) bool { return task.ID == spec.TaskID })
	if spec != want || j.Status != job.StatusRunning || index < 0 || j.Tasks[index].Status != job.TaskRunning {
		f.t.Errorf("dispatch spec/state = %+v, %+v", spec, j)
	}
	if err := f.MemoryJobStore.AppendLog(ctx, j.ID, workerID, spec.TaskID, "processing"); err != nil {
		return err
	}
	if err := f.call(ctx, "dispatch"); err != nil {
		return err
	}
	if f.run != nil {
		return f.run(ctx, workerID, spec)
	}
	return f.output(ctx, spec)
}

func (f *coordinatorFake) output(ctx context.Context, spec job.JobSpec) error {
	j, err := f.MemoryJobStore.Get(ctx, spec.JobID)
	if err != nil {
		return err
	}
	for _, task := range j.Tasks {
		if task.ID == spec.TaskID {
			input, err := os.Open(f.artifacts.InputPath(j.ID, task.Index))
			if err != nil {
				return err
			}
			defer input.Close()
			return f.artifacts.StoreOutput(ctx, j, task.Index, input)
		}
	}
	return ErrTaskNotFound
}

func coordinatorReceive[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Fatal("coordinator operation timed out (possible deadlock)")
		var zero T
		return zero
	}
}

func TestServiceRunLifecycleAndFailures(t *testing.T) {
	steps := []string{"queued", "repo", "cloning", "fetch", "building", "build", "imageRef", "push", "running", "assign", "dispatch", "taskStatus", "merging", "completed", "cleanup"}
	primary := errors.New("stage failed")
	for _, stage := range []string{"success", "queued", "cloning", "fetch", "building", "build", "imageRef", "push", "running", "assign", "dispatch", "taskStatus", "merging", "completed", "cleanup"} {
		t.Run(stage, func(t *testing.T) {
			f := newCoordinatorFake(t)
			if stage != "success" {
				f.failures[stage] = primary
			}
			j := f.partition("lifecycle", "value\nfirst\n")
			err := f.service(1).Run(t.Context(), j)
			success := stage == "success" || stage == "cleanup"
			wantCalls := slices.Clone(steps)
			if success {
				if err != nil {
					t.Fatal(err)
				}
			} else {
				if !errors.Is(err, primary) {
					t.Fatalf("Run = %v, want %v", err, primary)
				}
				wantCalls = wantCalls[:slices.Index(steps, stage)+1]
				if stage == "assign" || stage == "dispatch" {
					wantCalls = append(wantCalls, "taskStatus")
				}
				if stage != "queued" {
					wantCalls = append(wantCalls, "cleanup", "error", "failed")
				}
			}
			if !slices.Equal(f.calls, wantCalls) {
				t.Errorf("calls = %v, want %v", f.calls, wantCalls)
			}
			stored, getErr := f.MemoryJobStore.Get(t.Context(), j.ID)
			if stage == "queued" {
				if !errors.Is(getErr, ErrJobNotFound) || len(f.repos) != 0 {
					t.Errorf("create failure left job/repository: %+v, %v", stored, getErr)
				}
				return
			}
			if getErr != nil {
				t.Fatal(getErr)
			}
			wantStatus, wantTask := job.StatusFailed, job.TaskPending
			switch {
			case success || stage == "merging" || stage == "completed":
				wantTask = job.TaskCompleted
			case stage == "taskStatus":
				wantTask = job.TaskRunning
			case stage == "assign" || stage == "dispatch":
				wantTask = job.TaskFailed
			}
			if success {
				wantStatus = job.StatusCompleted
			} else if !strings.Contains(stored.Error, primary.Error()) {
				t.Errorf("job error = %q", stored.Error)
			}
			if stored.Status != wantStatus || j.Status != wantStatus || stored.Tasks[0].Status != wantTask || len(f.repos) != 1 || !f.repos[0].cleaned {
				t.Errorf("final state = %+v, input status = %s, repos = %+v", stored, j.Status, f.repos)
			}
			if wantTask == job.TaskFailed && !strings.Contains(stored.Tasks[0].Error, primary.Error()) {
				t.Errorf("task error = %q", stored.Tasks[0].Error)
			}
			if success {
				if got := readArtifact(t, f.artifacts.ResultPath(j.ID)); got != "value\nfirst\n" {
					t.Errorf("result = %q", got)
				}
				noArtifact(t, f.artifacts.InputPath(j.ID, 0))
				noArtifact(t, f.artifacts.OutputPath(j.ID, 0))
			} else {
				noArtifact(t, filepath.Join(f.artifacts.Root, j.ID))
			}
		})
	}
}

func TestServiceFailureRecordingErrorsAreJoined(t *testing.T) {
	f := newCoordinatorFake(t)
	primary, stateErr, statusErr := errors.New("build failed"), errors.New("error save failed"), errors.New("status save failed")
	f.failures["build"], f.failures["error"], f.failures["failed"] = primary, stateErr, statusErr
	j := f.partition("state-errors", "value\nfirst\n")
	err := f.service(1).Run(t.Context(), j)
	for _, want := range []error{primary, stateErr, statusErr} {
		if !errors.Is(err, want) {
			t.Errorf("Run = %v, missing joined error %v", err, want)
		}
	}
	noArtifact(t, filepath.Join(f.artifacts.Root, j.ID))
	if len(f.repos) != 1 || !f.repos[0].cleaned {
		t.Error("failure recording errors skipped repository cleanup")
	}
}

func TestServiceMissingOutputAndMergeFailure(t *testing.T) {
	for _, missing := range []bool{true, false} {
		t.Run(map[bool]string{true: "missing output", false: "different headers"}[missing], func(t *testing.T) {
			f := newCoordinatorFake(t)
			j := f.partition("bad-output", "value\nfirst\nsecond\n")
			f.run = func(ctx context.Context, _ int, spec job.JobSpec) error {
				if missing {
					return nil
				}
				if spec.TaskID == j.Tasks[0].ID {
					return f.output(ctx, spec)
				}
				return f.artifacts.StoreOutput(ctx, j, 1, strings.NewReader("other\nsecond\n"))
			}
			err := f.service(1).Run(t.Context(), j)
			wantErr := error(ErrInvalidCSV)
			if missing {
				wantErr = os.ErrNotExist
			}
			if !errors.Is(err, wantErr) {
				t.Fatalf("Run = %v, want %v", err, wantErr)
			}
			stored, getErr := f.MemoryJobStore.Get(t.Context(), j.ID)
			if getErr != nil {
				t.Fatal(getErr)
			}
			if stored.Status != job.StatusFailed || stored.Error == "" {
				t.Errorf("failed output job = %+v", stored)
			}
			for i, task := range stored.Tasks {
				want := job.TaskCompleted
				if missing {
					want = job.TaskPending
					if i == 0 {
						want = job.TaskFailed
					}
				}
				if task.Status != want || task.Status == job.TaskFailed && task.Error == "" {
					t.Errorf("task = %+v, want %s", task, want)
				}
			}
			noArtifact(t, filepath.Join(f.artifacts.Root, j.ID))
		})
	}
}

func TestServiceRejectsInvalidJobsAndCanceledContext(t *testing.T) {
	for _, field := range []string{"id", "repoUrl", "dockerfilePath", "artifacts", "workers", "tasks", "token", "publicURL", "canceled"} {
		t.Run(field, func(t *testing.T) {
			f := newCoordinatorFake(t)
			j := f.partition("invalid", "value\nfirst\n")
			s := f.service(1)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			switch field {
			case "id":
				j.ID = " \t\n"
			case "repoUrl":
				j.RepoURL = ""
			case "dockerfilePath":
				j.DockerfilePath = " \t\n"
			case "artifacts":
				s.Artifacts = nil
			case "workers":
				s.Workers = nil
			case "tasks":
				j.Tasks = nil
			case "token":
				j.ArtifactToken = ""
			case "publicURL":
				s.PublicURL = ""
			case "canceled":
				cancel()
			}
			original := *j
			for _, run := range []func(context.Context, *job.Job) error{s.Run, s.Submit} {
				err := run(ctx, j)
				if err == nil || field == "canceled" && !errors.Is(err, context.Canceled) {
					t.Errorf("rejected job error = %v", err)
				}
			}
			if len(f.calls) != 0 || !reflect.DeepEqual(*j, original) {
				t.Errorf("rejected job changed state: %v, %+v", f.calls, j)
			}
		})
	}
}

func TestServiceCancellationWhileTasksRunDoesNotDeadlock(t *testing.T) {
	for _, workerFails := range []bool{false, true} {
		t.Run(map[bool]string{false: "caller canceled", true: "worker failed"}[workerFails], func(t *testing.T) {
			type contextKey struct{}
			ctx, cancel := context.WithTimeout(context.WithValue(t.Context(), contextKey{}, "run"), 5*time.Second)
			defer cancel()
			f := newCoordinatorFake(t)
			j := f.partition("canceled", "value\nfirst\nsecond\nthird\nfourth\n")
			started, fail := make(chan struct{}, 2), make(chan struct{})
			workerErr := errors.New("worker failed")
			f.run = func(ctx context.Context, workerID int, _ job.JobSpec) error {
				started <- struct{}{}
				if workerFails && workerID == 0 {
					select {
					case <-fail:
						return workerErr
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				<-ctx.Done()
				return ctx.Err()
			}
			f.before = func(ctx context.Context, stage string) {
				if stage == "taskStatus" || stage == "error" || stage == "failed" {
					deadline, ok := ctx.Deadline()
					if ctx.Err() != nil || ctx.Value(contextKey{}) != "run" || !ok || !deadline.After(time.Now()) {
						t.Errorf("%s did not receive a live, bounded, value-preserving failure context", stage)
					}
				}
			}
			done := make(chan error, 1)
			s := f.service(2)
			go func() { done <- s.Run(ctx, j) }()
			for range 2 {
				coordinatorReceive(t, started)
			}
			wantErr := error(context.Canceled)
			if workerFails {
				wantErr = workerErr
				close(fail)
			} else {
				cancel()
			}
			if err := coordinatorReceive(t, done); !errors.Is(err, wantErr) {
				t.Fatalf("Run = %v, want %v", err, wantErr)
			}
			stored, err := f.MemoryJobStore.Get(t.Context(), j.ID)
			if err != nil {
				t.Fatal(err)
			}
			if stored.Status != job.StatusFailed || !strings.Contains(stored.Error, wantErr.Error()) {
				t.Errorf("canceled job = %+v", stored)
			}
			for i, task := range stored.Tasks {
				want := job.TaskPending
				if i < 2 {
					want = job.TaskFailed
					if task.Error == "" {
						t.Errorf("canceled task has no error: %+v", task)
					}
				}
				if task.Status != want {
					t.Errorf("task %d = %s, want %s", i, task.Status, want)
				}
			}
			noArtifact(t, filepath.Join(f.artifacts.Root, j.ID))
		})
	}
}

func TestServiceBoundsWorkersAndMergesInTaskOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	f := newCoordinatorFake(t)
	data := "value\nfirst\nsecond\nthird\nfourth\n"
	j := f.partition("ordered", data)
	slices.Reverse(j.Tasks)
	indices := make(map[string]int)
	release := make([]chan struct{}, len(j.Tasks))
	for _, task := range j.Tasks {
		indices[task.ID], release[task.Index] = task.Index, make(chan struct{})
	}
	started := make(chan int, len(j.Tasks))
	var mu sync.Mutex
	active, maximum := [2]int{}, [2]int{}
	f.run = func(ctx context.Context, workerID int, spec job.JobSpec) error {
		mu.Lock()
		active[workerID]++
		maximum[workerID] = max(maximum[workerID], active[workerID])
		mu.Unlock()
		defer func() {
			mu.Lock()
			active[workerID]--
			mu.Unlock()
		}()
		index := indices[spec.TaskID]
		started <- index
		select {
		case <-release[index]:
			return f.output(ctx, spec)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	done := make(chan error, 1)
	s := f.service(2)
	go func() { done <- s.Run(ctx, j) }()
	first := []int{coordinatorReceive(t, started), coordinatorReceive(t, started)}
	slices.Sort(first)
	if !slices.Equal(first, []int{2, 3}) {
		t.Fatalf("first running partitions = %v", first)
	}
	for _, index := range []int{2, 1} {
		close(release[index])
		if next := coordinatorReceive(t, started); next != index-1 {
			t.Fatalf("next partition = %d, want %d", next, index-1)
		}
	}
	interim, err := f.MemoryJobStore.Get(t.Context(), j.ID)
	if err != nil {
		t.Fatal(err)
	}
	if interim.Status != job.StatusRunning {
		t.Errorf("job with running tasks = %s", interim.Status)
	}
	for _, task := range interim.Tasks {
		want := job.TaskRunning
		if task.Index == 1 || task.Index == 2 {
			want = job.TaskCompleted
			noArtifact(t, f.artifacts.InputPath(j.ID, task.Index))
			readArtifact(t, f.artifacts.OutputPath(j.ID, task.Index))
		}
		if task.Status != want {
			t.Errorf("interim task = %+v, want %s", task, want)
		}
	}
	close(release[0])
	close(release[3])
	if err := coordinatorReceive(t, done); err != nil {
		t.Fatal(err)
	}
	if maximum != [2]int{1, 1} || active != [2]int{} {
		t.Errorf("per-worker concurrency maximum = %v, active = %v", maximum, active)
	}
	if got := readArtifact(t, f.artifacts.ResultPath(j.ID)); got != data {
		t.Errorf("merged result = %q, want %q", got, data)
	}
	stored, err := f.MemoryJobStore.Get(t.Context(), j.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Status != job.StatusCompleted || stored.Error != "" {
		t.Errorf("final job = %+v", stored)
	}
	logged := make(map[string]bool)
	for _, worker := range stored.WorkerLogs {
		for _, task := range worker.Tasks {
			if logged[task.TaskID] || task.Logs != "processing\n" {
				t.Errorf("duplicate or incorrect worker/task log: %+v", task)
			}
			logged[task.TaskID] = true
		}
	}
	for _, task := range stored.Tasks {
		if task.Status != job.TaskCompleted || task.Error != "" || !logged[task.ID] {
			t.Errorf("completed task = %+v, logged = %v", task, logged[task.ID])
		}
		noArtifact(t, f.artifacts.InputPath(j.ID, task.Index))
		noArtifact(t, f.artifacts.OutputPath(j.ID, task.Index))
	}
}

func TestServiceSubmitDetachesAndUsesRunContext(t *testing.T) {
	for _, configured := range []bool{false, true} {
		t.Run(map[bool]string{false: "background default", true: "run context cancellation"}[configured], func(t *testing.T) {
			type contextKey struct{}
			requestCtx, cancelRequest := context.WithCancel(context.WithValue(t.Context(), contextKey{}, "request"))
			defer cancelRequest()
			runCtx, cancelRun := context.WithCancel(context.WithValue(t.Context(), contextKey{}, "run"))
			defer cancelRun()
			f := newCoordinatorFake(t)
			j := f.partition("submitted", "value\nfirst\n")
			s := f.service(1)
			if configured {
				s.RunContext = runCtx
			}
			started, release := make(chan context.Context, 1), make(chan struct{}, 1)
			t.Cleanup(func() { close(release) })
			f.run = func(ctx context.Context, _ int, spec job.JobSpec) error {
				started <- ctx
				select {
				case <-release:
					return f.output(ctx, spec)
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			if err := s.Submit(requestCtx, j); err != nil {
				t.Fatal(err)
			}
			j.RepoURL, j.Tasks[0].ID, j.WorkerLogs[0].WorkerID = "changed", "changed", 99
			cancelRequest()
			workerCtx := coordinatorReceive(t, started)
			var wantValue any
			if configured {
				wantValue = "run"
			}
			if workerCtx.Err() != nil || workerCtx.Value(contextKey{}) != wantValue {
				t.Errorf("worker context inherited request cancellation/values: %v, %v", workerCtx.Err(), workerCtx.Value(contextKey{}))
			}
			want := job.StatusCompleted
			if configured {
				want = job.StatusFailed
				cancelRun()
			} else {
				release <- struct{}{}
			}
			deadline := time.After(5 * time.Second)
			for {
				stored, err := f.MemoryJobStore.Get(t.Context(), "submitted")
				_, artifactErr := os.Stat(filepath.Join(f.artifacts.Root, "submitted"))
				if err == nil && stored.Status == want && (!configured || errors.Is(artifactErr, os.ErrNotExist)) {
					if stored.Tasks[0].Status != map[bool]job.TaskStatus{false: job.TaskCompleted, true: job.TaskFailed}[configured] || j.Status != job.StatusQueued {
						t.Errorf("submitted/input states = %+v, %+v", stored, j)
					}
					break
				}
				select {
				case <-deadline:
					t.Fatalf("submitted job did not reach %s: %+v, %v", want, stored, err)
				case <-time.After(time.Millisecond):
				}
			}
			if !configured {
				if got := readArtifact(t, f.artifacts.ResultPath("submitted")); got != "value\nfirst\n" {
					t.Errorf("submitted result = %q", got)
				}
			}
		})
	}
}

func TestServiceRunConcurrentRepositoryIsolation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	f := newCoordinatorFake(t)
	fetched, release := make(chan struct{}, 2), make(chan struct{})
	f.before = func(ctx context.Context, stage string) {
		if stage == "fetch" {
			fetched <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
	}
	s := f.service(1)
	done := make(chan error, 2)
	for _, id := range []string{"job-1", "job-2"} {
		j := f.partition(id, "value\n"+id+"\n")
		go func() { done <- s.Run(ctx, j) }()
	}
	for range 2 {
		coordinatorReceive(t, fetched)
	}
	close(release)
	for range 2 {
		if err := coordinatorReceive(t, done); err != nil {
			t.Error(err)
		}
	}
	if len(f.repos) != 2 || f.repos[0] == f.repos[1] || f.repos[0].path == f.repos[1].path || !f.repos[0].cleaned || !f.repos[1].cleaned {
		t.Errorf("jobs shared a repository or skipped cleanup: %+v", f.repos)
	}
	for _, id := range []string{"job-1", "job-2"} {
		got, err := f.MemoryJobStore.Get(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
		if got.Status != job.StatusCompleted || got.ImageRef != coordinatorImage(id) {
			t.Errorf("job %s = %+v", id, got)
		}
		if result := readArtifact(t, f.artifacts.ResultPath(id)); result != "value\n"+id+"\n" {
			t.Errorf("job %s result = %q", id, result)
		}
	}
}
