package worker

import (
	"archive/tar"
	"context"
	"distributed-job-runner/internal/job"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	DefaultTransferTimeout       = 4 * time.Hour
	DefaultTaskTimeout           = 24 * time.Hour
	DefaultMaxBytes        int64 = 4 << 30
)

var artifactHTTP = &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}}

func ValidateSpec(spec job.JobSpec) error {
	if strings.TrimSpace(spec.JobID) == "" || strings.TrimSpace(spec.TaskID) == "" || strings.TrimSpace(spec.ImageRef) == "" || spec.ArtifactToken == "" {
		return errors.New("jobId, taskId, imageRef, and artifactToken are required")
	}
	for _, c := range spec.ArtifactToken {
		if c <= ' ' || c >= 127 {
			return errors.New("invalid artifactToken")
		}
	}
	for _, raw := range []string{spec.InputURL, spec.OutputURL} {
		u, err := url.Parse(raw)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.Fragment != "" {
			return errors.New("inputUrl and outputUrl must be absolute HTTP(S) URLs without credentials or fragments")
		}
	}
	if spec.MaxInputBytes <= 0 || spec.MaxOutputBytes <= 0 {
		return errors.New("maxInputBytes and maxOutputBytes must be positive")
	}
	return nil
}

func (s *Service) artifactClient() *http.Client {
	if s.HTTP == nil {
		return artifactHTTP
	}
	client := *s.HTTP
	// Even same-host redirects must not forward the artifact credential.
	client.CheckRedirect = artifactHTTP.CheckRedirect
	return &client
}

func (s *Service) transferContext(ctx context.Context) (context.Context, context.CancelFunc) {
	timeout := s.TransferTimeout
	if timeout <= 0 {
		timeout = DefaultTransferTimeout
	}
	return context.WithTimeout(ctx, timeout)
}

func transferLimit(specLimit, workerLimit int64) int64 {
	if workerLimit <= 0 {
		workerLimit = DefaultMaxBytes
	}
	return min(specLimit, workerLimit)
}

func (s *Service) stageInput(ctx context.Context, containerID string, spec job.JobSpec) error {
	ctx, cancel := s.transferContext(ctx)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, spec.InputURL, nil)
	if err != nil {
		return err
	}
	request.Header.Set("Authorization", "Bearer "+spec.ArtifactToken)
	request.Header.Set("Accept-Encoding", "identity")
	response, err := s.artifactClient().Do(request)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("input returned %s", response.Status)
	}
	if response.ContentLength < 0 || response.ContentLength > transferLimit(spec.MaxInputBytes, s.MaxInputBytes) {
		return errors.New("input Content-Length is missing or exceeds the byte limit")
	}
	reader, writer := io.Pipe()
	finished := make(chan error, 1)
	go func() {
		archive := tar.NewWriter(writer)
		err := archive.WriteHeader(&tar.Header{Name: "data/", Typeflag: tar.TypeDir, Mode: 0o777})
		if err == nil {
			err = archive.WriteHeader(&tar.Header{Name: "data/input.csv", Typeflag: tar.TypeReg, Mode: 0o444, Size: response.ContentLength})
		}
		if err == nil {
			_, err = io.CopyN(archive, response.Body, response.ContentLength)
		}
		if err == nil {
			var n int64
			n, err = io.CopyN(io.Discard, response.Body, 1)
			if n == 0 && errors.Is(err, io.EOF) {
				err = archive.Close()
			} else if err == nil {
				err = errors.New("input exceeds Content-Length")
			}
		}
		writer.CloseWithError(err)
		finished <- err
	}()
	copyErr := s.Runner.CopyTo(ctx, containerID, "/", reader)
	reader.CloseWithError(copyErr)
	response.Body.Close()
	return errors.Join(copyErr, <-finished)
}

func (s *Service) uploadOutput(ctx context.Context, containerID string, spec job.JobSpec) error {
	ctx, cancel := s.transferContext(ctx)
	defer cancel()
	source, err := s.Runner.CopyFrom(ctx, containerID, "/data/output.csv")
	if err != nil {
		return err
	}
	defer source.Close()
	// Bound TAR metadata/padding independently of the allowed CSV size.
	limit := &io.LimitedReader{R: source, N: 1 << 20}
	archive := tar.NewReader(limit)
	header, err := archive.Next()
	if err != nil {
		return fmt.Errorf("read output header: %w", err)
	}
	if header.Name != "output.csv" || header.Typeflag != tar.TypeReg || header.Linkname != "" {
		return errors.New("output must be a regular file named output.csv")
	}
	if header.Size < 0 || header.Size > transferLimit(spec.MaxOutputBytes, s.MaxOutputBytes) || header.Size > (1<<63-1)-(1<<20) {
		return errors.New("output exceeds the byte limit")
	}
	limit.N += header.Size
	reader, writer := io.Pipe()
	request, err := http.NewRequestWithContext(ctx, http.MethodPut, spec.OutputURL, reader)
	if err != nil {
		reader.Close()
		writer.Close()
		return err
	}
	request.Header.Set("Authorization", "Bearer "+spec.ArtifactToken)
	request.Header.Set("Content-Type", "text/csv")
	// Chunked EOF is sent only after the entire archive has been validated.
	request.ContentLength = -1
	finished := make(chan error, 1)
	go func() {
		_, err := io.CopyN(writer, archive, header.Size)
		if err == nil {
			before := limit.N
			_, err = archive.Next()
			if err == nil {
				err = errors.New("unexpected output archive entry")
			} else if !errors.Is(err, io.EOF) {
				err = fmt.Errorf("unexpected output archive entry: %w", err)
			} else if before-limit.N < (512-header.Size%512)%512+1024 {
				err = errors.New("truncated output archive trailer")
			} else {
				err = nil
				var padding [512]byte
				for err == nil {
					n, readErr := limit.Read(padding[:])
					if strings.Trim(string(padding[:n]), "\x00") != "" || limit.N == 0 {
						err = errors.New("unexpected output archive trailing data")
					} else if errors.Is(readErr, io.EOF) {
						break
					} else {
						err = readErr
					}
				}
			}
		}
		writer.CloseWithError(err)
		finished <- err
	}()
	response, uploadErr := s.artifactClient().Do(request)
	reader.CloseWithError(uploadErr)
	source.Close()
	if response != nil {
		response.Body.Close()
		if response.StatusCode != http.StatusNoContent {
			uploadErr = errors.Join(uploadErr, fmt.Errorf("output returned %s, want 204", response.Status))
		}
	}
	return errors.Join(uploadErr, <-finished)
}
