package coordinator

import (
	"context"
	"distributed-job-runner/internal/job"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"time"
)

type RepoFetcher interface {
	GetRepo(ctx context.Context, link string) (string, error)
	CleanupRepo() error
}

type ImageBuilder interface {
	Build(ctx context.Context, repoPath, dockerfilePath, jobID string) (string, error)
	Push(ctx context.Context, imageRef string) error
}

type WorkerClient interface {
	Run(ctx context.Context, spec job.JobSpec) error
}

type JobStore interface {
	Create(ctx context.Context, j *job.Job) error
	UpdateStatus(ctx context.Context, jobID string, status job.Status) error
	SetImageRef(ctx context.Context, jobID, imageRef string) error
	AssignTask(ctx context.Context, jobID string, workerID int, taskID string) error
	AppendLog(ctx context.Context, jobID string, workerID int, taskID, line string) error
	SetTaskStatus(ctx context.Context, jobID, taskID string, status job.TaskStatus, message string) error
	SetError(ctx context.Context, jobID, message string) error
	Get(ctx context.Context, jobID string) (*job.Job, error)
}

type Service struct {
	NewRepo         func() RepoFetcher
	Images          ImageBuilder
	Workers         []WorkerClient
	Jobs            JobStore
	RunContext      context.Context
	Artifacts       *Artifacts
	PublicURL       string
	TransferTimeout time.Duration
	runs            sync.WaitGroup
}

func (s *Service) create(ctx context.Context, j *job.Job) error {
	if strings.TrimSpace(j.ID) == "" || strings.TrimSpace(j.RepoURL) == "" || strings.TrimSpace(j.DockerfilePath) == "" {
		return errors.New("id, repoUrl, and dockerfilePath are required")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.Artifacts == nil || len(s.Workers) == 0 || len(j.Tasks) == 0 || j.ArtifactToken == "" || s.PublicURL == "" {
		return errors.New("CSV artifacts, tasks, token, public URL, and at least one worker are required")
	}
	j.Status = job.StatusQueued
	j.WorkerLogs = make([]job.WorkerLog, len(s.Workers))
	for workerID := range s.Workers {
		j.WorkerLogs[workerID] = job.WorkerLog{WorkerID: workerID, Tasks: []job.TaskLog{}}
	}
	if err := s.Jobs.Create(ctx, j); err != nil {
		return err
	}
	log.Printf("Job queued: id=%s", j.ID)
	return nil
}

func (s *Service) Submit(ctx context.Context, j *job.Job) error {
	if err := s.create(ctx, j); err != nil {
		return err
	}
	runCtx := s.RunContext
	if runCtx == nil {
		runCtx = context.Background()
	}

	backgroundJob := cloneJob(*j)
	s.runs.Go(func() {
		if err := s.execute(runCtx, &backgroundJob); err != nil {
			log.Printf("Job failed: id=%s error=%v", backgroundJob.ID, err)
		}
	})
	return nil
}

// Wait drains accepted jobs before the process removes its artifact directory.
func (s *Service) Wait() { s.runs.Wait() }

func (s *Service) Run(ctx context.Context, j *job.Job) error {
	if err := s.create(ctx, j); err != nil {
		return err
	}
	return s.execute(ctx, j)
}

func (s *Service) execute(ctx context.Context, j *job.Job) (err error) {
	// Each job owns its source directory, even when requests run concurrently.
	repo := s.NewRepo()
	defer func() {
		// A source cleanup failure must not invalidate an already-published result.
		if cleanupErr := repo.CleanupRepo(); cleanupErr != nil {
			log.Printf("Source cleanup: job=%s error=%v", j.ID, cleanupErr)
		}
		if err != nil {
			stateCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancel()
			err = errors.Join(err, s.Jobs.SetError(stateCtx, j.ID, err.Error()), s.setStatus(stateCtx, j, job.StatusFailed))
			if cleanupErr := s.Artifacts.Cleanup(j.ID); cleanupErr != nil {
				log.Printf("Artifact cleanup: job=%s error=%v", j.ID, cleanupErr)
			}
		}
	}()

	// set the status of the job in the store
	if err = s.setStatus(ctx, j, job.StatusCloning); err != nil {
		return err
	}
	repoPath, err := repo.GetRepo(ctx, j.RepoURL)
	if err != nil {
		return err
	}
	if err = s.setStatus(ctx, j, job.StatusBuilding); err != nil {
		return err
	}
	// ponytail: images are retained on hosts and GHCR; add retention when storage becomes a limit.
	j.ImageRef, err = s.Images.Build(ctx, repoPath, j.DockerfilePath, j.ID)
	if err != nil {
		return err
	}
	if err = s.Jobs.SetImageRef(ctx, j.ID, j.ImageRef); err != nil {
		return err
	}
	if err = s.Images.Push(ctx, j.ImageRef); err != nil {
		return err
	}
	if err = s.setStatus(ctx, j, job.StatusRunning); err != nil {
		return err
	}

	if err := s.ManageTasks(ctx, j); err != nil {
		return err
	}
	if err := s.setStatus(ctx, j, job.StatusMerging); err != nil {
		return err
	}
	if err := s.Artifacts.Merge(ctx, j); err != nil {
		return err
	}
	return s.setStatus(ctx, j, job.StatusCompleted)
}

func (s *Service) setStatus(ctx context.Context, j *job.Job, status job.Status) error {
	j.Status = status
	return s.Jobs.UpdateStatus(ctx, j.ID, status)
}

// One goroutine per worker bounds scheduling memory even with many partitions.
// Workers also enforce a process-wide capacity across concurrent jobs.
func (s *Service) ManageTasks(ctx context.Context, j *job.Job) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	tasks := make(chan job.Task, len(j.Tasks))
	for _, task := range j.Tasks {
		tasks <- task
	}
	close(tasks)
	errs := make(chan error, len(s.Workers))
	var wg sync.WaitGroup
	for workerID, worker := range s.Workers {
		wg.Go(func() {
			for task := range tasks {
				if ctx.Err() != nil {
					return
				}
				err := s.Jobs.AssignTask(ctx, j.ID, workerID, task.ID)
				if err == nil {
					base := strings.TrimRight(s.PublicURL, "/") + "/jobs/" + j.ID + "/tasks/" + task.ID
					err = worker.Run(ctx, job.JobSpec{
						JobID: j.ID, TaskID: task.ID, ImageRef: j.ImageRef,
						InputURL: base + "/input", OutputURL: base + "/output", ArtifactToken: j.ArtifactToken,
						MaxInputBytes: s.Artifacts.MaxChunkBytes, MaxOutputBytes: s.Artifacts.MaxTaskOutputBytes,
					})
				}
				if err == nil {
					_, err = os.Stat(s.Artifacts.OutputPath(j.ID, task.Index))
				}
				status, message := job.TaskCompleted, ""
				if err != nil {
					status, message = job.TaskFailed, err.Error()
					cancel()
				}
				stateCtx, stop := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
				err = errors.Join(err, s.Jobs.SetTaskStatus(stateCtx, j.ID, task.ID, status, message))
				stop()
				if err != nil {
					cancel()
					errs <- fmt.Errorf("task %d: %w", task.Index, err)
					return
				}
				if err := os.Remove(s.Artifacts.InputPath(j.ID, task.Index)); err != nil {
					log.Printf("Input cleanup: job=%s task=%s error=%v", j.ID, task.ID, err)
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	failures := []error{ctx.Err()}
	for err := range errs {
		failures = append(failures, err)
	}
	return errors.Join(failures...)
}
