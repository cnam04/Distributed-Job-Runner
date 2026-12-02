package worker

import (
	"context"
	"distributed-job-runner/internal/job"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"
)

type ContainerRunner interface {
	Pull(ctx context.Context, imageRef string) error
	Create(ctx context.Context, imageRef string) (string, error)
	CopyTo(ctx context.Context, containerID, path string, content io.Reader) error
	CopyFrom(ctx context.Context, containerID, path string) (io.ReadCloser, error)
	Start(ctx context.Context, containerIDs []string) error
	Logs(ctx context.Context, containerID, jobID string, sink LogSink) error
	Wait(ctx context.Context, containerIDs []string) error
	Remove(ctx context.Context, containerIDs []string) error
}

type ExitError struct {
	ContainerID string
	StatusCode  int64
}

func (e *ExitError) Error() string {
	return fmt.Sprintf("container %s exited with status %d", e.ContainerID, e.StatusCode)
}

type LogSink interface {
	Write(ctx context.Context, jobID, line string) error
}

type ConsoleLogSink struct{}

func (ConsoleLogSink) Write(ctx context.Context, jobID, line string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	log.Printf("[%s] %s", jobID, line)
	return nil
}

type Service struct {
	Runner          ContainerRunner
	Logs            LogSink
	Tasks           TaskStore
	HTTP            *http.Client
	TransferTimeout time.Duration
	TaskTimeout     time.Duration
	MaxInputBytes   int64
	MaxOutputBytes  int64
}

type TaskStore interface {
	Create(ctx context.Context, t *job.Task) error
	UpdateStatus(ctx context.Context, taskID string, status job.TaskStatus) error
	AppendLog(ctx context.Context, taskID, line string) error
	Get(ctx context.Context, taskID string) (*job.Task, error)
}

func (s *Service) Run(ctx context.Context, spec job.JobSpec) (err error) {
	if err = ValidateSpec(spec); err != nil {
		return err
	}
	timeout := s.TaskTimeout
	if timeout <= 0 {
		timeout = DefaultTaskTimeout
	}
	ctx, stop := context.WithTimeout(ctx, timeout)
	defer stop()
	if err = ctx.Err(); err != nil {
		return err
	}
	if err = s.Runner.Pull(ctx, spec.ImageRef); err != nil {
		return err
	}
	containerID, err := s.Runner.Create(ctx, spec.ImageRef)
	if err != nil {
		return err
	}

	containerIDs := []string{containerID}
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		err = errors.Join(err, s.Runner.Remove(cleanupCtx, containerIDs))
	}()
	if err = s.stageInput(ctx, containerID, spec); err != nil {
		return fmt.Errorf("stage input: %w", err)
	}
	if err = s.Runner.Start(ctx, containerIDs); err != nil {
		return err
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	logErrors := make(chan error, 1)
	// async logging using logsink function
	go func() {
		logErr := s.Runner.Logs(runCtx, containerID, spec.JobID, s.Logs)
		if logErr != nil {
			cancel()
		}
		logErrors <- logErr
	}()
	waitErr := s.Runner.Wait(runCtx, containerIDs)
	var exitErr *ExitError
	// An observed nonzero exit still leaves final logs to drain.
	if waitErr != nil && !errors.As(waitErr, &exitErr) {
		cancel()
	}
	if err = errors.Join(waitErr, <-logErrors); err != nil {
		return err
	}
	if err = s.uploadOutput(ctx, containerID, spec); err != nil {
		return fmt.Errorf("upload output: %w", err)
	}
	return nil
}
