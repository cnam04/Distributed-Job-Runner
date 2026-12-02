package coordinator

import (
	"context"
	"distributed-job-runner/internal/job"
	"errors"
	"slices"
	"sync"
)

var ErrJobNotFound = errors.New("job not found")
var ErrWorkerNotFound = errors.New("worker not found")
var ErrTaskNotFound = errors.New("task not found")

const MaxJobLogBytes = 1 << 20

// ponytail: process-local jobs have no retention limit; add persistent storage and retention when durability or capacity requires it.
type MemoryJobStore struct {
	mu   sync.RWMutex
	jobs map[string]job.Job
}

func NewMemoryJobStore() *MemoryJobStore {
	return &MemoryJobStore{jobs: make(map[string]job.Job)}
}

func (s *MemoryJobStore) Create(ctx context.Context, j *job.Job) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.jobs[j.ID]; exists {
		return errors.New("job already exists")
	}
	s.jobs[j.ID] = cloneJob(*j)
	return nil
}

func (s *MemoryJobStore) UpdateStatus(ctx context.Context, jobID string, status job.Status) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	j, exists := s.jobs[jobID]
	if !exists {
		return ErrJobNotFound
	}
	j.Status = status
	s.jobs[jobID] = j
	return nil
}

func (s *MemoryJobStore) SetImageRef(ctx context.Context, jobID, imageRef string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	j, exists := s.jobs[jobID]
	if !exists {
		return ErrJobNotFound
	}
	j.ImageRef = imageRef
	s.jobs[jobID] = j
	return nil
}

// Assign a task to the logs for a specific worker
func (s *MemoryJobStore) AssignTask(ctx context.Context, jobID string, workerID int, taskID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	j, exists := s.jobs[jobID]
	if !exists {
		return ErrJobNotFound
	}
	taskIndex := slices.IndexFunc(j.Tasks, func(t job.Task) bool { return t.ID == taskID })
	if taskIndex < 0 {
		return ErrTaskNotFound
	}
	for i := range j.WorkerLogs {
		if j.WorkerLogs[i].WorkerID == workerID {
			j.Tasks[taskIndex].Status = job.TaskRunning
			j.WorkerLogs[i].Tasks = append(j.WorkerLogs[i].Tasks, job.TaskLog{TaskID: taskID})
			s.jobs[jobID] = j
			return nil
		}
	}
	return ErrWorkerNotFound
}

func (s *MemoryJobStore) AppendLog(ctx context.Context, jobID string, workerID int, taskID, line string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	j, exists := s.jobs[jobID]
	if !exists {
		return ErrJobNotFound
	}
	// Add log line to the task logs for that worker's task
	for i := range j.WorkerLogs {
		if j.WorkerLogs[i].WorkerID != workerID {
			continue
		}
		for k := range j.WorkerLogs[i].Tasks {
			if j.WorkerLogs[i].Tasks[k].TaskID == taskID {
				text := line + "\n"
				remaining := MaxJobLogBytes - j.LogBytes
				if len(text) > remaining {
					text = text[:remaining]
					j.LogsTruncated = true
				}
				j.WorkerLogs[i].Tasks[k].Logs += text
				j.LogBytes += len(text)
				s.jobs[jobID] = j
				return nil
			}
		}
		return ErrTaskNotFound
	}
	return ErrWorkerNotFound
}

func cloneJob(j job.Job) job.Job {
	workerLogs := make([]job.WorkerLog, len(j.WorkerLogs))
	copy(workerLogs, j.WorkerLogs)
	for i := range workerLogs {
		workerLogs[i].Tasks = append([]job.TaskLog{}, j.WorkerLogs[i].Tasks...)
	}
	j.WorkerLogs = workerLogs
	j.Tasks = slices.Clone(j.Tasks)
	return j
}

func (s *MemoryJobStore) SetTaskStatus(ctx context.Context, jobID, taskID string, status job.TaskStatus, message string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	j, exists := s.jobs[jobID]
	if !exists {
		return ErrJobNotFound
	}
	for i := range j.Tasks {
		if j.Tasks[i].ID == taskID {
			j.Tasks[i].Status, j.Tasks[i].Error = status, message
			s.jobs[jobID] = j
			return nil
		}
	}
	return ErrTaskNotFound
}

func (s *MemoryJobStore) SetError(ctx context.Context, jobID, message string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	j, exists := s.jobs[jobID]
	if !exists {
		return ErrJobNotFound
	}
	j.Error = message
	s.jobs[jobID] = j
	return nil
}

func (s *MemoryJobStore) Get(ctx context.Context, jobID string) (*job.Job, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	j, exists := s.jobs[jobID]
	if !exists {
		return nil, ErrJobNotFound
	}
	j = cloneJob(j)
	return &j, nil
}
