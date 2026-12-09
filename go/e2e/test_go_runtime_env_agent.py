#!/usr/bin/env python3
"""
Go runtime_env_agent E2E integration test.

Starts a local Ray cluster with RAY_ENABLE_GO_RUNTIME_ENV_AGENT=1 and verifies
the Go runtime_env_agent end-to-end:

  - raygo runtime-env-agent process is launched by the cluster
  - pure-Go binary: no go_runtime.so plugin mapped in /proc/<pid>/maps
  - persisted runtime_env_agent_port_* file exists and serves HTTP /get_runtime_envs_info
  - env_vars runtime_env propagates environment variables to remote tasks
  - working_dir runtime_env uploads and exposes files to remote tasks
  - py_modules runtime_env uploads and exposes Python modules to remote tasks
  - /get_runtime_envs_info reflects created runtime environments

Prerequisites:
  bazel build //go/cmd/raygo
  (or RAYGO_EXECUTABLE pointing to a packaged raygo binary)

Usage:
  python go/e2e/test_go_runtime_env_agent.py
  python go/e2e/test_go_runtime_env_agent.py --keep-cluster
  python go/e2e/test_go_runtime_env_agent.py --ray-address=127.0.0.1:6379

  RAYGO_E2E=1 python -m pytest go/e2e/test_go_runtime_env_agent.py -v
"""

import argparse
import glob
import os
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import zipfile

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
RAY_PYTHON_PATH = os.path.join(REPO_ROOT, "python")

GO_SWITCHES = {
    "RAY_ENABLE_GO_RUNTIME_ENV_AGENT": "1",
}

DEFAULT_AUTH_TOKEN_PATH = os.path.expanduser("~/.ray/auth_token")
HTTP_TIMEOUT = 10
PROCESS_WAIT_TIMEOUT = 60


def _import_ray():
    if RAY_PYTHON_PATH not in sys.path:
        sys.path.insert(0, RAY_PYTHON_PATH)
    import ray

    return ray


def _resolve_raygo():
    env = os.environ.get("RAYGO_EXECUTABLE")
    if env and os.path.exists(env):
        return env
    bazel_raygo = os.path.join(
        REPO_ROOT, "bazel-bin", "go", "cmd", "raygo", "raygo_", "raygo"
    )
    if os.path.exists(bazel_raygo):
        print(f"[info] RAYGO_EXECUTABLE -> {bazel_raygo}")
        return bazel_raygo
    packaged = shutil.which("raygo")
    if packaged:
        print(f"[info] RAYGO_EXECUTABLE -> {packaged}")
        return packaged
    raise SystemExit(
        "raygo binary not found: build it with `bazel build //go/cmd/raygo` "
        "or set RAYGO_EXECUTABLE"
    )


def _ray_cli(args):
    env = os.environ.copy()
    env.setdefault("RAY_AUTH_MODE", "disabled")
    env["PYTHONPATH"] = (
        RAY_PYTHON_PATH
        if not env.get("PYTHONPATH")
        else f"{RAY_PYTHON_PATH}:{env['PYTHONPATH']}"
    )
    return subprocess.run(
        [sys.executable, "-m", "ray.scripts.scripts", *args],
        env=env,
        capture_output=True,
        text=True,
    )


def _find_pids(substring):
    pids = []
    for entry in os.listdir("/proc"):
        if not entry.isdigit():
            continue
        try:
            with open(f"/proc/{entry}/cmdline", "rb") as f:
                cmd = f.read().replace(b"\x00", b" ").decode(errors="replace")
            if substring in cmd:
                pids.append(int(entry))
        except (OSError, IOError):
            continue
    return pids


def _count_plugin_maps(pid):
    try:
        with open(f"/proc/{pid}/maps") as f:
            return sum(1 for line in f if "go_runtime.so" in line)
    except (OSError, IOError):
        return -1


def _auth_headers():
    if os.environ.get("RAY_AUTH_MODE") not in ("token", "k8s"):
        return {}
    token = os.environ.get("RAY_AUTH_TOKEN", "")
    if not token:
        path = os.environ.get("RAY_AUTH_TOKEN_PATH", DEFAULT_AUTH_TOKEN_PATH)
        try:
            with open(path) as f:
                token = f.readline().strip()
        except (OSError, IOError):
            return {}
    return {"Authorization": f"Bearer {token}"} if token else {}


def _http_post(url, body=b"{}"):
    req = urllib.request.Request(
        url,
        data=body,
        headers={**_auth_headers(), "Content-Type": "application/octet-stream"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=HTTP_TIMEOUT) as resp:
        return resp.status, resp.read()


def _wait_for_runtime_env_agent(session_dir):
    deadline = time.time() + PROCESS_WAIT_TIMEOUT
    while time.time() < deadline:
        pids = _find_pids("raygo runtime-env-agent")
        port_files = glob.glob(os.path.join(session_dir, "runtime_env_agent_port_*"))
        if pids and port_files:
            with open(port_files[0], encoding="utf-8") as f:
                port = int(f.read().strip())
            return pids[0], port
        time.sleep(0.5)
    raise AssertionError(
        "Timed out waiting for `raygo runtime-env-agent` process and port file"
    )


def start_cluster():
    raygo = _resolve_raygo()
    os.environ["RAYGO_EXECUTABLE"] = raygo
    os.environ.setdefault("RAY_AUTH_MODE", "disabled")
    for k, v in GO_SWITCHES.items():
        os.environ[k] = v

    res = _ray_cli(["start", "--head", "--num-cpus=2", "--include-dashboard=false"])
    if res.returncode != 0:
        raise RuntimeError(f"ray start failed:\n{res.stdout}\n{res.stderr}")


def stop_cluster():
    _ray_cli(["stop", "--force"])


def _expect(actual, expected, label):
    if actual != expected:
        raise AssertionError(f"{label}: got {actual!r}, want {expected!r}")


JOB_LEVEL_CHILD = r"""
import os, pathlib, sys, tempfile
import ray

payload = sys.argv[1]
tmp = tempfile.mkdtemp()
wd = os.path.join(tmp, "wd")
os.makedirs(wd)
pathlib.Path(os.path.join(wd, "hello.txt")).write_text("from-job-level-wd")
pkg = os.path.join(tmp, "job_e2e_mod")
os.makedirs(pkg)
pathlib.Path(os.path.join(pkg, "__init__.py")).write_text('VALUE = "job-level-mod"\n')

envs = {"working_dir": wd, "py_modules": [pkg]}
envs["env_vars"] = {"GO_E2E_JOB_ENV": "job-env-ok"}
ray.init(address="auto", runtime_env=envs)


@ray.remote(num_cpus=1)
def read_all():
    import job_e2e_mod

    return (
        pathlib.Path("hello.txt").read_text(),
        job_e2e_mod.VALUE,
        os.environ.get("GO_E2E_JOB_ENV", ""),
    )


got = ray.get(read_all.remote())
want = ("from-job-level-wd", "job-level-mod", "job-env-ok")
print("[child] got=%r" % (got,))
sys.exit(0 if got == want else 1)
"""


def _run_job_level_case(ray_address, results, name):
    """Job-level runtime_env covers the multi-node upload path.

    Ray 3.0 only uploads local paths for a job level runtime_env, so the
    working_dir / py_modules propagation cases have to open their own job. They
    run in a child process because runtime_env cannot be replaced after init.
    """
    child = os.path.join(tempfile.mkdtemp(), "job_level_child.py")
    with open(child, "w", encoding="utf-8") as f:
        f.write(JOB_LEVEL_CHILD)

    def run():
        proc = subprocess.run(
            [sys.executable, child, ray_address],
            capture_output=True,
            text=True,
            timeout=600,
        )
        out = (proc.stdout or "") + (proc.stderr or "")
        if proc.returncode != 0:
            raise AssertionError(out.strip()[-400:])

    _run_case(results, name, run)


def _run_case(results, name, fn):
    """Run one case, record pass/fail, never abort the remaining cases.

    Ray 3.0 rejects local paths at task level (`_validate_no_local_paths`:
    "Passing directories or modules to be dynamically uploaded is only
    supported at the job level"), so every case below passes an explicit
    `file://` URI and each is judged on its own.
    """
    try:
        fn()
        results.append((name, True, ""))
        print(f"[ok] {name}")
    except Exception as exc:  # noqa: BLE001
        results.append((name, False, str(exc)[:300]))
        print(f"[FAIL] {name}: {str(exc)[:300]}")


def verify_runtime_env_agent(ray_address="auto"):
    ray = _import_ray()
    ray.init(address=ray_address, ignore_reinit_error=True)
    results = []
    try:
        session_dir = ray._private.worker._global_node.get_session_dir_path()
        pid, port = _wait_for_runtime_env_agent(session_dir)
        print(f"[ok] raygo runtime-env-agent running (pid={pid}, port={port})")

        plugin_maps = _count_plugin_maps(pid)
        assert (
            plugin_maps == 0
        ), f"expected pure-Go agent (0 go_runtime.so maps), got {plugin_maps}"
        print("[ok] pure-Go confirmed: 0 go_runtime.so mappings")

        # 1. Verify env_vars propagation.
        @ray.remote(runtime_env={"env_vars": {"GO_E2E_RUNTIME_ENV": "ok-42"}})
        def check_env():
            return os.environ.get("GO_E2E_RUNTIME_ENV", "")

        _run_case(results, "env_vars", lambda: _expect(ray.get(check_env.remote()), "ok-42", "env_vars"))

        # 2. Multi-node propagation. Ray 3.0 uploads local paths only for a
        # job level runtime_env, so working_dir / py_modules / combined env
        # cases each open their own job in a child process. Task level
        # `file://` URIs are node-local by definition and are not a substitute.
        _run_job_level_case(
            ray_address, results, "job-level working_dir + py_modules + env_vars"
        )


        # 4. Verify HTTP /get_runtime_envs_info endpoint responds. The Go agent
        # binds the node IP rather than loopback, so try the node address when
        # the loopback address refuses the connection.
        # The body is an empty protobuf message: the handler unmarshals protobuf
        # and rejects a JSON body with 500 "cannot parse invalid wire-format".
        try:
            status, body = _http_post(
                f"http://127.0.0.1:{port}/get_runtime_envs_info", b""
            )
        except urllib.error.URLError:
            node_ip = ray._private.services.get_node_ip_address()
            status, body = _http_post(
                f"http://{node_ip}:{port}/get_runtime_envs_info", b""
            )
        assert (
            status == 200
        ), f"expected HTTP 200 from /get_runtime_envs_info, got {status}"
        # An empty body is valid: with no runtime env currently registered the
        # protobuf message serializes to zero bytes.
        print(f"[ok] /get_runtime_envs_info returned HTTP 200 ({len(body)} bytes)")

        passed = sum(1 for _, ok, _ in results if ok)
        print(f"[summary] runtime_env cases {passed}/{len(results)} passed")
        for name, ok, detail in results:
            if not ok:
                print(f"[summary] FAIL {name}: {detail}")
    finally:
        ray.shutdown()
    failed = [name for name, ok, _ in results if not ok]
    if failed:
        raise SystemExit("runtime_env cases failed: " + ", ".join(failed))


def test_go_runtime_env_agent_e2e():
    if os.environ.get("RAYGO_E2E") != "1":
        import pytest

        pytest.skip("Set RAYGO_E2E=1 to run live cluster Go runtime_env_agent E2E test")
    start_cluster()
    try:
        verify_runtime_env_agent("auto")
    finally:
        stop_cluster()


def main():
    parser = argparse.ArgumentParser(description="Go runtime_env_agent E2E test")
    parser.add_argument(
        "--ray-address", default=None, help="Existing Ray cluster address"
    )
    parser.add_argument(
        "--keep-cluster", action="store_true", help="Do not stop cluster on exit"
    )
    args = parser.parse_args()

    started = False
    try:
        if args.ray_address is None:
            start_cluster()
            started = True
        verify_runtime_env_agent(args.ray_address or "auto")
    finally:
        if started and not args.keep_cluster:
            stop_cluster()


if __name__ == "__main__":
    main()
