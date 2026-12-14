"""CLI contract tests for the memtest entry script.

They run the entry script against a deterministic kubectl stub so the
contract (exit codes, dry-run behaviour, parameter propagation, provenance)
is exercised without a cluster.
"""

import os
import subprocess

TESTS = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(TESTS)
MEMTEST = os.path.join(ROOT, "memtest")
STUBBIN = os.path.join(TESTS, "bin")


def run_memtest(args, with_stub=True, extra_env=None):
    env = dict(os.environ)
    if with_stub:
        env["PATH"] = STUBBIN + os.pathsep + env["PATH"]
    if extra_env:
        env.update(extra_env)
    return subprocess.run([MEMTEST] + args, capture_output=True, text=True, env=env)


BASE = [
    "--batch",
    "t1",
    "--kubeconfig",
    "/nonexistent",
    "--namespace",
    "test",
    "--cr-py",
    "/tmp/py.yaml",
    "--cr-go",
    "/tmp/go.yaml",
    "--outdir",
    "/tmp/o",
]
COLLECT = BASE + ["--impl", "py", "--repeat", "1"]


def test_missing_required_flag_exits_2():
    r = run_memtest(
        ["collect-worker", "--batch", "t1", "--outdir", "/tmp/o", "--impl", "py"]
    )
    assert r.returncode == 2
    assert "kubeconfig" in r.stderr


def test_dry_run_needs_no_cluster():
    r = run_memtest(["collect-worker", "--dry-run"] + COLLECT)
    assert r.returncode == 0
    assert "PLAN:" in r.stdout


def test_topology_match_passes():
    # Pins that the tests really resolve the stub kubectl; a vacuous pass
    # through an unreachable real cluster would fail here.
    r = run_memtest(["precheck"] + BASE)
    assert r.returncode == 0
    assert "raylet present" in r.stdout


def test_topology_mismatch_aborts():
    # The stub reports exactly 1 head + 1 worker ready.
    r = run_memtest(["precheck"] + BASE + ["--num-workers", "2"])
    assert r.returncode == 1
    assert "worker" in r.stdout


def test_collect_worker_accepts_and_forwards_crd_group():
    # The benchmark CRDs live under a non-default group; the entry must pass
    # the group through so the collect script polls the right resource.
    r = run_memtest(
        ["collect-worker", "--dry-run", "--crd-group", "custom.ray.io"] + COLLECT
    )
    assert r.returncode == 0, r.stderr
    assert "effective: crd_group=custom.ray.io" in r.stdout


def test_collect_head_entry_forwards_only_its_own_flags():
    # Regression: the entry once forwarded worker-only flags to collect-head,
    # which rejected them with exit 2.
    r = run_memtest(
        [
            "collect-head",
            "--dry-run",
            "--target",
            "worker",
            "--probe",
            "--profiles",
            "3",
        ]
        + COLLECT
    )
    assert r.returncode == 0
    assert "PLAN:" in r.stdout


def test_window_override_propagates():
    r = run_memtest(
        ["collect-worker", "--dry-run", "--startup-window", "600"] + COLLECT
    )
    assert r.returncode == 0
    # The effective-parameters echo is the provenance source of truth.
    assert "startup_window=600" in r.stdout
    # The collection plan itself carries the derived phase name.
    assert "startup_600s" in r.stdout


def test_archive_folds_run_params_and_commit(tmp_path):
    outdir = str(tmp_path)
    stress = os.path.join(outdir, "evidence-t1", "mem", "stress")
    os.makedirs(stress)
    with open(os.path.join(stress, "params-head-b-2.txt"), "w") as fh:
        fh.write("impl=go\nload_duration=600\nload_tasks=7\n")
    r = run_memtest(["archive", "--batch", "t1", "--outdir", outdir])
    assert r.returncode == 0
    text = open(os.path.join(outdir, "provenance-t1.txt")).read()
    # The run's own parameter file is the provenance of record.
    assert "load_duration=600" in text and "load_tasks=7" in text
    assert "commit=" in text


def test_thp_phase_dry_run_needs_no_cluster():
    r = run_memtest(
        ["thp", "--batch", "t1", "--kubeconfig", "/nonexistent",
         "--namespace", "test", "--outdir", "/tmp/o", "--thp-action", "set",
         "--dry-run"]
    )
    assert r.returncode == 0
    assert "PLAN:" in r.stdout and "mem_thp.py" in r.stdout


def test_precheck_fails_when_nodes_are_not_at_the_declared_mode():
    # The suite defaults to never; a node at always must stop the run and point
    # at the thp phase rather than quietly collecting inflated numbers.
    env = {"STUB_THP_MODE": "always"}
    r = run_memtest(["precheck"] + BASE, extra_env=env)
    assert r.returncode == 2
    assert "THP caliber check failed" in r.stdout
    assert "--thp-action set" in r.stdout


def test_precheck_accepts_an_explicit_control_group():
    # Passing --thp-mode always is how a control group is declared: the run
    # proceeds and says so, so the batch is not mistaken for the default caliber.
    env = {"STUB_THP_MODE": "always"}
    r = run_memtest(["precheck", "--thp-mode", "always"] + BASE, extra_env=env)
    assert r.returncode == 0
    assert "control group" in r.stdout


def test_precheck_passes_at_never():
    r = run_memtest(["precheck"] + BASE)
    assert r.returncode == 0
    assert "thp caliber" in r.stdout
