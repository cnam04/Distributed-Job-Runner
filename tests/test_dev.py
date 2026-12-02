"""Run with python3 tests/test_dev.py; no Docker, installs, or Go builds."""

from contextlib import contextmanager
import json
import os
from pathlib import Path
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest


LAUNCHER = Path(__file__).resolve().parents[1] / "dev.sh"
NODE = shutil.which("node")
TOKENS = {"READ_ONLY_GHCR_TOKEN": "fake-read-token", "READ_WRITE_GHCR_TOKEN": "fake-write-token"}
SERVICES = ("worker", "coordinator", "client")

# One executable, copied/symlinked under the tool names the launcher uses.
FAKE_TOOL = r'''
import json, os, shutil, signal, sys
from pathlib import Path

root = Path(os.environ["DEV_TEST_ROOT"])
name, args = Path(sys.argv[0]).name, sys.argv[1:]
if name == "node":
    name = "preflight" if args[0] == "-" else "client"
keys = ("READ_ONLY_GHCR_TOKEN", "READ_WRITE_GHCR_TOKEN", "DOCKER_HOST",
        "COORDINATOR_URL", "DEV_FROM_ENV")
event = dict(name=name, args=args, pid=os.getpid(), ppid=os.getppid(),
             env={key: os.environ[key] for key in keys if key in os.environ})
fd = os.open(root / "events", os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
os.write(fd, (json.dumps(event) + "\n").encode())
os.close(fd)
failure = os.environ.get("DEV_TEST_FAIL")

if name == "docker":
    if args == ["context", "inspect", "--format", "{{.Endpoints.docker.Host}}"]:
        print("unix:///fake/docker.sock")
    else:
        assert args == ["info"], args
        sys.exit(1 if failure == "docker" else 0)
elif name == "preflight":
    if os.environ.get("DEV_TEST_NODE"):
        os.execv(os.environ["DEV_TEST_NODE"], ["node", *args])
elif name == "go":
    assert args[2:4] == ["build", "-o"] and "run" not in args, args
    for binary in ("coordinator", "worker"):
        shutil.copy(__file__, Path(args[4]) / binary)
elif name == "npm":
    assert args == ["--prefix", str(root / "client"), "ci"], args
    vite = root / "client/node_modules/vite/bin/vite.js"
    vite.parent.mkdir(parents=True)
    vite.touch()
elif name == "curl":
    port = args[-1].rsplit(":", 1)[1].rstrip("/")
    try:
        os.kill(int((root / ("ready-" + port)).read_text()), 0)
    except (OSError, ValueError):
        sys.exit(1)
elif name in ("worker", "coordinator", "client"):
    port = "5173" if name == "client" else args[args.index("-addr") + 1].rsplit(":", 1)[1]
    if failure == port:
        sys.exit(9)
    (root / ("ready-" + port)).write_text(str(os.getpid()))
    while True:
        signal.pause()
else:
    raise AssertionError(name)
'''


def records(root, services=False):
    path = root / "events"
    events = [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []
    return [event for event in events if event["name"] in SERVICES] if services else events


class DevLauncherTest(unittest.TestCase):
    @contextmanager
    def launch(self, *args, **settings):
        with tempfile.TemporaryDirectory(prefix="dev launcher ") as directory:
            root = Path(directory)
            shutil.copyfile(LAUNCHER, root / "dev.sh")
            for name in ("bin", "client", "server", "elsewhere"):
                (root / name).mkdir()
            (root / ".env").write_text(
                "".join(f"{key}={value}\n" for key, value in TOKENS.items())
                + "DEV_FROM_ENV=autoexported\n"
            )
            tool = root / "bin/tool.py"
            tool.write_text(f"#!{sys.executable}\n" + FAKE_TOOL)
            tool.chmod(0o700)
            for name in ("go", "node", "npm", "docker", "curl"):
                (root / "bin" / name).symlink_to(tool)
            # Do not inherit host credentials, Docker context, or client settings.
            env = dict(PATH=str(root / "bin") + os.pathsep + os.defpath,
                       HOME=str(root), DEV_TEST_ROOT=str(root), **settings)
            with (root / "output").open("w") as output:
                process = subprocess.Popen(
                    ["/bin/bash", str(root / "dev.sh"), *args],
                    cwd=root / "elsewhere", env=env, stdout=output,
                    stderr=subprocess.STDOUT, start_new_session=True,
                )
                try:
                    yield root, process
                finally:
                    # Fallback cleanup runs AFTER assertions about launcher cleanup.
                    if process.poll() is None:
                        process.terminate()
                    try:
                        process.wait(timeout=3)
                    except subprocess.TimeoutExpired:
                        pass
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    process.wait(timeout=3)

    def ready(self, root, process):
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            output = (root / "output").read_text()
            if "Local services ready:" in output:
                return
            if process.poll() is not None:
                self.fail(output)
            time.sleep(0.02)
        self.fail("Launcher never became ready:\n" + output)

    def stopped(self, root, process, status):
        try:
            result = process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.fail(f"Expected exit {status}, but launcher kept running:\n"
                      + (root / "output").read_text())
        self.assertEqual(result, status, (root / "output").read_text())
        for child in records(root, services=True):
            with self.assertRaises(ProcessLookupError, msg=f"Leaked child: {child}"):
                os.kill(child["pid"], 0)

    def test_lifecycle(self):
        for args, count, stop in (((), 2, signal.SIGINT), (("3",), 3, signal.SIGTERM),
                                  (("1",), 1, signal.SIGTERM)):
            with self.subTest(workers=count, signal=stop), self.launch(*args) as (root, process):
                self.ready(root, process)
                events = records(root)
                children = records(root, services=True)
                self.assertEqual([child["name"] for child in children],
                                 ["worker"] * count + ["coordinator", "client"])
                for child in children:
                    expected = {} if child["name"] == "client" else {
                        key: value for key, value in TOKENS.items()
                        if ("ONLY" in key) == (child["name"] == "worker")
                    }
                    self.assertEqual({key: child["env"][key] for key in TOKENS if key in child["env"]},
                                     expected)
                    self.assertEqual(child["env"]["DEV_FROM_ENV"], "autoexported")
                    self.assertEqual(child["env"]["DOCKER_HOST"], "unix:///fake/docker.sock")
                    self.assertEqual(child["ppid"], process.pid)
                for i, child in enumerate(children[:count], 1):
                    self.assertEqual(child["args"], ["-addr", f"127.0.0.1:{8080 + i}"])
                urls = ",".join(f"http://127.0.0.1:{8080 + i}" for i in range(1, count + 1))
                self.assertEqual(children[-2]["args"], [
                    "-addr", "127.0.0.1:3000", "-public-url", "http://127.0.0.1:3000",
                    "-worker-url", urls, "-artifact-dir", str(root / "server/artifacts"),
                ])
                self.assertEqual(children[-1]["args"], [
                    str(root / "client/node_modules/vite/bin/vite.js"), str(root / "client"),
                    "--host", "127.0.0.1", "--port", "5173", "--strictPort",
                ])
                self.assertEqual(children[-1]["env"]["COORDINATOR_URL"], "http://127.0.0.1:3000")
                self.assertEqual([e["args"] for e in events if e["name"] == "preflight"],
                                 [["-", "3000", "5173", *[str(8080 + i) for i in range(1, count + 1)]]])
                self.assertEqual([e["args"] for e in events if e["name"] == "go"], [[
                    "-C", str(root / "server"), "build", "-o", str(root / ".local-run") + "/",
                    "./cmd/coordinator", "./cmd/worker",
                ]])
                self.assertEqual(len([e for e in events if e["name"] == "npm"]), 1)
                process.send_signal(stop)
                self.stopped(root, process, 130 if stop == signal.SIGINT else 143)
                output = (root / "output").read_text()
                logs = "".join(path.read_text() for path in (root / ".local-run/logs").iterdir())
                for token in TOKENS.values():
                    self.assertNotIn(token, output + logs)

    def test_unexpected_exit_stops_siblings(self):
        with self.launch() as (root, process):
            self.ready(root, process)
            coordinator = next(child for child in records(root, True) if child["name"] == "coordinator")
            os.kill(coordinator["pid"], signal.SIGTERM)
            self.stopped(root, process, 1)
            self.assertIn("coordinator exited", (root / "output").read_text())

    def test_arguments(self):
        cases = [(("--help",), 0)] + [
            ((value,), 2) for value in ("", "0", "33", "-1", "01", "1.5", "abc")
        ] + [(("1", "2"), 2), (("--help", "1"), 2)]
        for args, status in cases:
            with self.subTest(args=args), self.launch(*args) as (root, process):
                self.stopped(root, process, status)
                self.assertIn("Usage:", (root / "output").read_text())
                self.assertEqual(records(root), [])

    def test_startup_failures_clean_partial_stack(self):
        for failure, expected in (("docker", []), ("8082", ["worker"] * 2),
                                  ("3000", ["worker"] * 2 + ["coordinator"]),
                                  ("5173", ["worker"] * 2 + ["coordinator", "client"])):
            with self.subTest(failure=failure), self.launch(DEV_TEST_FAIL=failure) as (root, process):
                self.stopped(root, process, 1)
                self.assertEqual([child["name"] for child in records(root, True)], expected)
                self.assertIn("Docker is unavailable" if failure == "docker" else "failed to start",
                              (root / "output").read_text())

    @unittest.skipUnless(NODE, "Node is needed only for the real port preflight")
    def test_occupied_port_aborts_before_build(self):
        with socket.socket() as listener:
            try:
                listener.bind(("127.0.0.1", 3000))
            except OSError as error:
                self.skipTest(f"Cannot reserve test port: {error}")
            listener.listen()
            with self.launch("1", DEV_TEST_NODE=NODE) as (root, process):
                self.stopped(root, process, 1)
                self.assertIn("Cannot use local port 3000", (root / "output").read_text())
                self.assertFalse((root / ".local-run").exists())
                self.assertFalse(any(e["name"] in (*SERVICES, "go", "npm") for e in records(root)))


if __name__ == "__main__":
    unittest.main(verbosity=2)
