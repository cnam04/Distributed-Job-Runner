# Distributed CSV Runner

The coordinator builds a repository image, streams uploaded CSV into indexed
partitions, dispatches them to workers, and merges their outputs in input order.
Workers use HTTP and Docker archive streams; no shared filesystem is required.

See [the CSV milestone implementation log](../docs/csv-processing.md) for the
container contract, multipart API, configuration flags, storage lifecycle,
large-upload guidance, test results, and remaining limitations.

## Run

From `server/`, in separate terminals, with Docker and existing GHCR credentials:

```sh
# Worker: export READ_ONLY_GHCR_TOKEN first.
go run ./cmd/worker -addr :8081

# Coordinator: export READ_WRITE_GHCR_TOKEN first.
go run ./cmd/coordinator -worker-url http://localhost:8081 \
  -public-url http://localhost:3000 -artifact-dir ./artifacts
```

Credentials must grant access to `ghcr.io/cnam04/distributed-job-runner`. The
services do not load `.env` files. Standard Docker environment variables,
including remote `DOCKER_HOST`, are supported. For multiple machines, configure
both worker URLs and `-public-url` with addresses reachable by the other peers.

From `client/`, run `npm run dev`. Its `/api` proxy defaults to port 3000;
`COORDINATOR_URL` overrides the target. Job submission now requires a CSV file.

## Test

```sh
go test -race ./...
go vet ./...
go build ./...
```

Tests use stdlib `testing`, fakes, and `httptest`. Docker integration tests skip
when Docker or the already-installed `python:3.13-slim` image is unavailable.
Registry tests additionally require `RUN_GHCR_TESTS=1`; they push/delete real
test images. No registry tests are enabled by default.

## Deliberate Limits

- Job state is process-local. Results last until coordinator shutdown.
- One upload at a time; worker capacity defaults to one task across all jobs.
- CSV output concatenation only; no retries or restart recovery.
- Logs are limited to 1 MiB per job. Job metadata and retained results have no TTL.
- CSV memory is proportional to the largest record, not total dataset size.
- Images remain on Docker hosts and GHCR; retention is not implemented.
- Trusted jobs/networks only; no user authentication or Docker build isolation.
