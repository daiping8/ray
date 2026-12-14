"""Unit tests for live anomaly watch and fail-fast mode."""

import json
import os
import subprocess
import sys

TOOLS_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "tools"))
MEMTEST_BIN = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "memtest"))
if TOOLS_DIR not in sys.path:
    sys.path.insert(0, TOOLS_DIR)

import mem_sampler  # noqa: E402
import mem_watch  # noqa: E402


def test_read_cgroup_v1_and_v2_limits_and_oom(tmp_path):
    v2 = tmp_path / "cg2"
    v2.mkdir()
    (v2 / "memory.current").write_text("524288000\n")
    (v2 / "memory.max").write_text("1073741824\n")
    (v2 / "memory.events").write_text("low 0\nhigh 1\noom 0\noom_kill 2\n")
    got2 = mem_sampler.read_cgroup(str(v2))
    assert got2["mem_limit_bytes"] == 1073741824
    assert got2["oom_kill"] == 2

    v1 = tmp_path / "cg1"
    (v1 / "memory").mkdir(parents=True)
    (v1 / "memory" / "memory.usage_in_bytes").write_text("1000\n")
    (v1 / "memory" / "memory.limit_in_bytes").write_text(str(1 << 62) + "\n")
    (v1 / "memory" / "memory.oom_control").write_text(
        "oom_kill_disable 0\noom_kill 1\n"
    )
    got1 = mem_sampler.read_cgroup(str(v1))
    assert "mem_limit_bytes" not in got1
    assert got1["oom_kill"] == 1


def test_live_watcher_cgroup_high_water_and_oom():
    cfg = mem_sampler.WatchConfig(
        cgroup_warn_pct=80.0,
        cgroup_crit_pct=92.0,
        container_limit_bytes=1000,
    )
    watcher = mem_sampler.LiveWatcher(cfg)

    alerts1 = watcher.observe(
        [
            {
                "category": "__cgroup__",
                "epoch_ms": 1000,
                "ts_iso": "t1",
                "mem_current_bytes": 850,
                "oom_kill": 0,
            }
        ],
        pod="head-pod",
    )
    assert len(alerts1) == 1
    assert alerts1[0]["kind"] == "cgroup_high_water"
    assert alerts1[0]["severity"] == "warning"

    # Same warning severity does not spam repeatedly.
    alerts2 = watcher.observe(
        [
            {
                "category": "__cgroup__",
                "epoch_ms": 2000,
                "ts_iso": "t2",
                "mem_current_bytes": 860,
                "oom_kill": 0,
            }
        ],
        pod="head-pod",
    )
    assert alerts2 == []

    # Escalation to critical + oom_kill fires immediately.
    alerts3 = watcher.observe(
        [
            {
                "category": "__cgroup__",
                "epoch_ms": 3000,
                "ts_iso": "t3",
                "mem_current_bytes": 950,
                "oom_kill": 1,
            }
        ],
        pod="head-pod",
    )
    kinds = {(a["kind"], a["severity"]) for a in alerts3}
    assert ("cgroup_high_water", "critical") in kinds
    assert ("cgroup_oom", "critical") in kinds


def test_live_watcher_slope_and_cat_rss_and_control_exit():
    cfg = mem_sampler.WatchConfig(
        slope_window=4,
        slope_warn_kb_min=100.0,
        slope_crit_kb_min=500.0,
        min_growth_kb=200.0,
        cat_rss_crit_mb={"runtime_env_agent": 50.0},
    )
    watcher = mem_sampler.LiveWatcher(cfg)

    # Ramp runtime_env_agent by 200 KB/min across 4 minutes (warning slope),
    # then jump past 50 MB (cat_rss_exceeded), and drop raylet pid (control_process_exit).
    for i in range(4):
        alerts = watcher.observe(
            [
                {
                    "category": "__cgroup__",
                    "epoch_ms": i * 60000,
                    "ts_iso": "t",
                    "mem_current_bytes": 1024,
                },
                {
                    "category": "raylet",
                    "pid": 100,
                    "epoch_ms": i * 60000,
                    "ts_iso": "t",
                    "rss_kb": 10240,
                },
                {
                    "category": "runtime_env_agent",
                    "pid": 200,
                    "epoch_ms": i * 60000,
                    "ts_iso": "t",
                    "rss_kb": 10000 + i * 200,
                },
            ],
            pod="p1",
        )
    assert any(
        a["kind"] == "memory_slope"
        and a["severity"] == "warning"
        and a["category"] == "runtime_env_agent"
        for a in alerts
    )

    alerts_end = watcher.observe(
        [
            {
                "category": "__cgroup__",
                "epoch_ms": 240000,
                "ts_iso": "t4",
                "mem_current_bytes": 1024,
            },
            {
                "category": "runtime_env_agent",
                "pid": 200,
                "epoch_ms": 240000,
                "ts_iso": "t4",
                "rss_kb": 60000,
            },
        ],
        pod="p1",
    )
    kinds = {a["kind"] for a in alerts_end}
    assert "cat_rss_exceeded" in kinds
    assert "control_process_exit" in kinds


def test_sampler_main_fail_fast_exit_code(tmp_path):
    cg = tmp_path / "cg"
    cg.mkdir()
    (cg / "memory.current").write_text("9500\n")
    (cg / "memory.max").write_text("10000\n")
    proc = tmp_path / "proc"
    proc.mkdir()

    out_csv = tmp_path / "out.csv"
    watch_jsonl = tmp_path / "alerts.jsonl"
    rc = mem_sampler.main(
        [
            "--out",
            str(out_csv),
            "--arm",
            "b",
            "--repeat",
            "1",
            "--scenario",
            "soak",
            "--phase",
            "load",
            "--pod",
            "head-1",
            "--interval",
            "0.1",
            "--duration",
            "5.0",
            "--proc-root",
            str(proc),
            "--cgroup-root",
            str(cg),
            "--watch-jsonl",
            str(watch_jsonl),
            "--fail-fast",
            "--cgroup-crit-pct",
            "90",
        ]
    )
    assert rc == mem_sampler.LIVE_ANOMALY_EXIT_CODE
    lines = [
        json.loads(line)
        for line in watch_jsonl.read_text().splitlines()
        if line.strip()
    ]
    assert len(lines) == 1
    assert lines[0]["kind"] == "cgroup_high_water"
    assert lines[0]["severity"] == "critical"


def test_evaluate_pod_statuses_oom_and_restart():
    baseline = {}
    pods1 = {
        "items": [
            {
                "metadata": {"name": "w1", "labels": {"ray.io/node-type": "worker"}},
                "spec": {"nodeName": "n1"},
                "status": {
                    "phase": "Running",
                    "containerStatuses": [{"name": "ray-worker", "restartCount": 0}],
                },
            }
        ]
    }
    alerts1, targets1 = mem_watch.evaluate_pod_statuses(pods1, baseline)
    assert alerts1 == []
    assert targets1 == [("w1", "ray-worker", "n1")]

    pods2 = {
        "items": [
            {
                "metadata": {"name": "w1", "labels": {"ray.io/node-type": "worker"}},
                "spec": {"nodeName": "n1"},
                "status": {
                    "phase": "Running",
                    "containerStatuses": [
                        {
                            "name": "ray-worker",
                            "restartCount": 1,
                            "lastState": {"terminated": {"reason": "OOMKilled"}},
                        }
                    ],
                },
            }
        ]
    }
    alerts2, _ = mem_watch.evaluate_pod_statuses(pods2, baseline)
    assert len(alerts2) == 1
    assert alerts2[0]["kind"] == "pod_oom_killed"
    assert alerts2[0]["severity"] == "critical"


def test_memtest_watch_dry_run(tmp_path):
    res = subprocess.run(
        [
            MEMTEST_BIN,
            "watch",
            "--batch",
            "b-watch",
            "--outdir",
            str(tmp_path),
            "--kubeconfig",
            "/tmp/kc.yaml",
            "--namespace",
            "ray-ns",
            "--pod-label",
            "ray.io/cluster=test",
            "--fail-fast",
            "--dry-run",
        ],
        capture_output=True,
        text=True,
    )
    assert res.returncode == 0, res.stderr
    assert "PLAN: python3" in res.stdout
    assert "mem_watch.py" in res.stdout


def test_evaluate_pod_statuses_pending_stuck_warns_once():
    pods = {
        "items": [
            {
                "metadata": {"name": "w2", "labels": {"ray.io/node-type": "worker"}},
                "spec": {},
                "status": {"phase": "Pending"},
            }
        ]
    }
    baseline = {}
    pending = {}
    kinds = lambda alerts: sorted(a["kind"] for a in alerts)  # noqa: E731

    a0, _ = mem_watch.evaluate_pod_statuses(
        pods, baseline, pending, pending_stuck_s=600, now_mono=1000.0
    )
    assert kinds(a0) == ["pod_not_running"]

    a1, _ = mem_watch.evaluate_pod_statuses(
        pods, baseline, pending, pending_stuck_s=600, now_mono=1700.0
    )
    assert kinds(a1) == ["pod_not_running", "pod_pending_stuck"]
    stuck = [a for a in a1 if a["kind"] == "pod_pending_stuck"][0]
    assert stuck["severity"] == "warning"
    assert stuck["pending_s"] == 700

    a2, _ = mem_watch.evaluate_pod_statuses(
        pods, baseline, pending, pending_stuck_s=600, now_mono=1800.0
    )
    assert kinds(a2) == ["pod_not_running"]

    # Once the pod is gone its tracking entry is dropped.
    mem_watch.evaluate_pod_statuses(
        {"items": []}, baseline, pending, pending_stuck_s=600, now_mono=1900.0
    )
    assert pending == {}
