#!/usr/bin/env bash
set -eo pipefail

if [[ $# == 1 && $1 == --help ]]; then
  printf 'Usage: %s [workers: 1-32, default 2]\n' "$0"
  exit 0
fi
workers=${1-2}
if [[ $# -gt 1 || ! $workers =~ ^([1-9]|[12][0-9]|3[0-2])$ ]]; then
  printf 'Usage: %s [workers: 1-32, default 2]\n' "$0" >&2
  exit 2
fi

root="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$root"
umask 077

# Only source a trusted, shell-compatible .env; never print its credentials.
if [[ -f .env ]]; then
  set -a
  source .env
  set +a
fi
: "${READ_ONLY_GHCR_TOKEN:?Set READ_ONLY_GHCR_TOKEN in .env or export it first}"
: "${READ_WRITE_GHCR_TOKEN:?Set READ_WRITE_GHCR_TOKEN in .env or export it first}"
for command in go node npm docker curl; do
  command -v "$command" >/dev/null || { printf 'Missing command: %s\n' "$command" >&2; exit 1; }
done

if [[ -z ${DOCKER_HOST:-} ]]; then
  DOCKER_HOST="$(docker context inspect --format '{{.Endpoints.docker.Host}}')"
  export DOCKER_HOST
fi
if ! docker info >/dev/null 2>&1; then
  printf 'Docker is unavailable. Start Docker Desktop or check DOCKER_HOST.\n' >&2
  exit 1
fi

ports=(3000 5173)
worker_urls=""
for ((i = 1; i <= workers; i++)); do
  port=$((8080 + i))
  ports+=("$port")
  worker_urls="${worker_urls:+$worker_urls,}http://127.0.0.1:$port"
done
# Refuse occupied ports rather than accidentally using another running stack.
node - "${ports[@]}" <<'NODE'
const net = require('node:net')
for (const port of process.argv.slice(2)) {
  const server = net.createServer()
  server.on('error', (error) => {
    console.error(`Cannot use local port ${port}: ${error.message}`)
    process.exit(1)
  })
  server.listen(Number(port), '127.0.0.1', () => server.close())
}
NODE

run="$root/.local-run"
mkdir -p "$run/logs"
printf 'Building coordinator and worker...\n'
# Running binaries directly avoids go run leaving server grandchildren behind.
go -C "$root/server" build -o "$run/" ./cmd/coordinator ./cmd/worker
if [[ ! -f "$root/client/node_modules/vite/bin/vite.js" ]]; then
  npm --prefix "$root/client" ci
fi

pids=()
names=()
cleanup() {
  trap - EXIT INT TERM
  printf '\nStopping local services...\n'
  for pid in "${pids[@]}"; do kill -TERM "$pid" 2>/dev/null || true; done
  for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

start() {
  local name=$1 url=$2
  shift 2
  "$@" >"$run/logs/$name.log" 2>&1 &
  local pid=$!
  pids+=("$pid")
  names+=("$name")
  for ((attempt = 0; attempt < 100; attempt++)); do
    if ! kill -0 "$pid" 2>/dev/null; then break; fi
    # Workers/coordinator return 404 at /; any HTTP response proves listening.
    if curl --silent --output /dev/null --max-time 1 "$url"; then
      printf '%s ready: %s\n' "$name" "$url"
      return
    fi
    sleep 0.1
  done
  printf '%s failed to start. See %s/logs/%s.log\n' "$name" "$run" "$name" >&2
  exit 1
}

for ((i = 1; i <= workers; i++)); do
  port=$((8080 + i))
  start "worker-$i" "http://127.0.0.1:$port/" \
    env -u READ_WRITE_GHCR_TOKEN "$run/worker" -addr "127.0.0.1:$port"
done
start coordinator http://127.0.0.1:3000/ \
  env -u READ_ONLY_GHCR_TOKEN "$run/coordinator" -addr 127.0.0.1:3000 \
  -public-url http://127.0.0.1:3000 -worker-url "$worker_urls" \
  -artifact-dir "${ARTIFACT_DIR:-$root/server/artifacts}"
start client http://127.0.0.1:5173/ \
  env -u READ_ONLY_GHCR_TOKEN -u READ_WRITE_GHCR_TOKEN COORDINATOR_URL=http://127.0.0.1:3000 \
  node "$root/client/node_modules/vite/bin/vite.js" "$root/client" \
  --host 127.0.0.1 --port 5173 --strictPort

printf '\nLocal services ready: http://127.0.0.1:5173\nLogs: %s/logs\nPress Ctrl+C to stop everything.\n' "$run"
while sleep 1; do
  for ((i = 0; i < ${#pids[@]}; i++)); do
    if ! kill -0 "${pids[i]}" 2>/dev/null; then
      printf '%s exited. See %s/logs/%s.log\n' "${names[i]}" "$run" "${names[i]}" >&2
      exit 1
    fi
  done
done
