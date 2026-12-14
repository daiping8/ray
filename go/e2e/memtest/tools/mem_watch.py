#!/usr/bin/env python3
"""Cluster-wide live memory and health watcher for long-running Ray tests.

Polls Ray Head and Worker Pods on a fixed interval, runs sliding-window leak
and cgroup high-water detection mid-run, captures forensic snapshots on
anomalies, and optionally exits immediately (--fail-fast) with code 3.
"""

import argparse
import csv
import json
import os
import signal
import subprocess
import sys
import time

SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
if SCRIPT_DIR not in sys.path:
    sys.path.insert(0, SCRIPT_DIR)

import mem_sampler  # noqa: E402


def _kubectl_cmd(kubeconfig, namespace, kubectl_server=""):
    cmd = ["kubectl"]
    if kubeconfig:
        cmd.extend(["--kubeconfig", kubeconfig])
    if kubectl_server:
        cmd.extend(["--server=" + kubectl_server, "--insecure-skip-tls-verify"])
    if namespace:
        cmd.extend(["-n", namespace])
    return cmd


def evaluate_pod_statuses(
    pods_json,
    baseline_restarts,
    pending_since=None,
    pending_stuck_s=0.0,
    now_mono=None,
):
    """Detect pod restarts, OOMKilled terminations, and non-Running phases.

    When ``pending_since`` (a dict owned by the caller) and a positive
    ``pending_stuck_s`` are given, a pod that stays Pending longer than the
    threshold raises a single ``pod_pending_stuck`` warning. Durations are
    measured on the watcher's own monotonic clock from the first poll that saw
    the pod Pending, so clock skew between the collector and the cluster does
    not matter.
    """
    alerts = []
    if now_mono is None:
        now_mono = time.monotonic()
    seen_pending = set()
    running_targets = []
    now_iso = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime())
    epoch_ms = int(time.time() * 1000)

    for item in pods_json.get("items", []):
        meta = item.get("metadata", {})
        pod = meta.get("name", "")
        labels = meta.get("labels", {})
        node = item.get("spec", {}).get("nodeName", "")
        status = item.get("status", {})
        phase = status.get("phase", "")
        # A pod with deletionTimestamp is being scaled down or replaced: its
        # processes exit before the pod object disappears, so neither a
        # non-Running phase nor a vanished process means a crash. Skip it.
        deleting = bool(meta.get("deletionTimestamp"))

        if phase == "Pending" and not deleting and pending_since is not None:
            seen_pending.add(pod)
            first = pending_since.setdefault(pod, [now_mono, False])
            waited = now_mono - first[0]
            if pending_stuck_s > 0 and waited >= pending_stuck_s and not first[1]:
                first[1] = True
                alerts.append(
                    {
                        "ts_iso": now_iso,
                        "epoch_ms": epoch_ms,
                        "pod": pod,
                        "severity": "warning",
                        "kind": "pod_pending_stuck",
                        "category": "__pod__",
                        "message": "pod %s has been Pending for %d s"
                        % (pod, int(waited)),
                        "phase": phase,
                        "pending_s": int(waited),
                    }
                )

        if phase != "Running" and not deleting:
            # A scale-out pod that is still starting shows up as Pending. That
            # is normal churn for an autoscaling group, so it is a warning: it
            # stays in anomalies.jsonl but does not trip the fail-fast watch,
            # which would otherwise stop a multi-day soak on every surge. A pod
            # that never becomes ready still leaves a visible record here, and
            # real crashes surface through pod_restart / OOM detection.
            alerts.append(
                {
                    "ts_iso": now_iso,
                    "epoch_ms": epoch_ms,
                    "pod": pod,
                    "severity": "warning",
                    "kind": "pod_not_running",
                    "category": "__pod__",
                    "message": "pod %s phase=%s" % (pod, phase),
                    "phase": phase,
                }
            )

        for cs in status.get("containerStatuses", []):
            cname = cs.get("name", "")
            restarts = int(cs.get("restartCount", 0))
            key = (pod, cname)
            prev = baseline_restarts.get(key)
            if prev is None:
                baseline_restarts[key] = restarts
            elif restarts > prev:
                baseline_restarts[key] = restarts
                reason = cs.get("lastState", {}).get("terminated", {}).get("reason", "")
                kind = "pod_oom_killed" if reason == "OOMKilled" else "pod_restart"
                alerts.append(
                    {
                        "ts_iso": now_iso,
                        "epoch_ms": epoch_ms,
                        "pod": pod,
                        "severity": "critical",
                        "kind": kind,
                        "category": "__pod__",
                        "message": "container %s/%s restarted (%d -> %d, reason=%s)"
                        % (pod, cname, prev, restarts, reason or "unknown"),
                        "container": cname,
                        "restarts": restarts,
                        "reason": reason,
                    }
                )

            term_reason = cs.get("state", {}).get("terminated", {}).get("reason", "")
            if term_reason == "OOMKilled":
                alerts.append(
                    {
                        "ts_iso": now_iso,
                        "epoch_ms": epoch_ms,
                        "pod": pod,
                        "severity": "critical",
                        "kind": "pod_oom_killed",
                        "category": "__pod__",
                        "message": "container %s/%s terminated with OOMKilled"
                        % (pod, cname),
                        "container": cname,
                    }
                )

        if phase == "Running" and not deleting:
            node_type = labels.get("ray.io/node-type", "")
            container = "ray-head" if node_type == "head" else "ray-worker"
            running_targets.append((pod, container, node))

    if pending_since is not None:
        for pod in [p for p in pending_since if p not in seen_pending]:
            del pending_since[pod]

    return alerts, running_targets


def _capture_snapshot(
    snap_dir, base_cmd, pod, container, alert, rows, pods_json, dry_run=False
):
    """Write forensic evidence for an anomaly immediately when detected."""
    if dry_run:
        return
    os.makedirs(snap_dir, exist_ok=True)
    with open(os.path.join(snap_dir, "alert.json"), "w") as f:
        json.dump(alert, f, indent=2, ensure_ascii=False)
    if pods_json is not None:
        with open(os.path.join(snap_dir, "pods.json"), "w") as f:
            json.dump(pods_json, f, indent=2, ensure_ascii=False)
    if rows:
        proc_rows = [r for r in rows if r.get("category") != "__cgroup__"]
        proc_rows.sort(key=lambda r: r.get("rss_kb") or 0, reverse=True)
        with open(os.path.join(snap_dir, "top_rss.json"), "w") as f:
            json.dump(proc_rows[:30], f, indent=2, ensure_ascii=False)
    if pod and container:
        try:
            res = subprocess.run(
                base_cmd + ["logs", pod, "-c", container, "--tail=200"],
                capture_output=True,
                text=True,
                timeout=15,
            )
            with open(os.path.join(snap_dir, "pod.log"), "w") as f:
                f.write(res.stdout or "")
                if res.stderr:
                    f.write("\n--- stderr ---\n" + res.stderr)
        except Exception as exc:
            with open(os.path.join(snap_dir, "pod.log.err"), "w") as f:
                f.write(str(exc))


def _inject_sampler(base_cmd, pod, container, sampler_path):
    with open(sampler_path, "rb") as f:
        payload = f.read()
    subprocess.run(
        base_cmd
        + [
            "exec",
            "-i",
            pod,
            "-c",
            container,
            "--",
            "sh",
            "-c",
            "cat > /tmp/mem_sampler.py",
        ],
        input=payload,
        check=True,
        timeout=30,
    )


def _sample_pod(base_cmd, pod, container, node, pod_python, arm="b", scenario="soak"):
    code = (
        "import json, sys; sys.path.insert(0, '/tmp'); "
        "import mem_sampler as m; "
        "ctx = m.Context(%r, 1, %r, 'load', %r, %r); "
        "print(json.dumps(m.sample_once(ctx)))" % (arm, scenario, pod, node)
    )
    res = subprocess.run(
        base_cmd + ["exec", pod, "-c", container, "--", pod_python, "-c", code],
        capture_output=True,
        text=True,
        timeout=30,
    )
    if res.returncode != 0:
        return None, res.stderr.strip()
    try:
        return json.loads(res.stdout), ""
    except ValueError as exc:
        return None, str(exc)


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--kubeconfig", required=True)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--pod-label", required=True)
    parser.add_argument("--kubectl-server", default="")
    parser.add_argument("--pod-python", default="/opt/python/bin/python3")
    parser.add_argument("--outdir", required=True)
    parser.add_argument("--interval", type=float, default=30.0)
    parser.add_argument("--duration", type=float, default=0.0)
    parser.add_argument("--fail-fast", action="store_true")
    parser.add_argument("--cgroup-warn-pct", type=float, default=80.0)
    parser.add_argument("--cgroup-crit-pct", type=float, default=92.0)
    parser.add_argument("--container-limit-bytes", type=int, default=0)
    parser.add_argument("--slope-window", type=int, default=12)
    parser.add_argument("--slope-warn-kb-min", type=float, default=2048.0)
    parser.add_argument("--slope-crit-kb-min", type=float, default=10240.0)
    parser.add_argument("--min-growth-kb", type=float, default=20480.0)
    parser.add_argument("--cat-rss-crit-mb", default="")
    parser.add_argument(
        "--pending-stuck-s",
        type=float,
        default=600.0,
        help="Warn once when a pod stays Pending this long (0 disables).",
    )
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)

    base_cmd = _kubectl_cmd(args.kubeconfig, args.namespace, args.kubectl_server)
    if args.dry_run:
        print(
            "PLAN: poll %s get pods -l %s -o json every %.1fs"
            % (" ".join(base_cmd), args.pod_label, args.interval)
        )
        print(
            "PLAN: write live-samples.csv, live-cgroup.csv, anomalies.jsonl under %s"
            % args.outdir
        )
        return 0

    os.makedirs(args.outdir, exist_ok=True)
    proc_csv_path = os.path.join(args.outdir, "live-samples.csv")
    cg_csv_path = os.path.join(args.outdir, "live-cgroup.csv")
    alerts_path = os.path.join(args.outdir, "anomalies.jsonl")
    sampler_path = os.path.join(SCRIPT_DIR, "mem_sampler.py")

    watch_cfg = mem_sampler.WatchConfig(
        watch_jsonl=alerts_path,
        fail_fast=args.fail_fast,
        cgroup_warn_pct=args.cgroup_warn_pct,
        cgroup_crit_pct=args.cgroup_crit_pct,
        container_limit_bytes=args.container_limit_bytes or None,
        slope_window=args.slope_window,
        slope_warn_kb_min=args.slope_warn_kb_min,
        slope_crit_kb_min=args.slope_crit_kb_min,
        min_growth_kb=args.min_growth_kb,
        cat_rss_crit_mb=mem_sampler.parse_cat_limits(args.cat_rss_crit_mb),
    )

    watchers = {}
    injected = set()
    baseline_restarts = {}
    pending_since = {}
    stop_flag = [False]

    def _handle_sig(_signum, _frame):
        stop_flag[0] = True

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    with (
        open(proc_csv_path, "w", newline="") as pf,
        open(cg_csv_path, "w", newline="") as cf,
        open(alerts_path, "a") as af,
    ):
        proc_writer = csv.DictWriter(
            pf, fieldnames=mem_sampler.PROCESS_COLUMNS, extrasaction="ignore"
        )
        cg_writer = csv.DictWriter(
            cf, fieldnames=mem_sampler.CGROUP_COLUMNS, extrasaction="ignore"
        )
        proc_writer.writeheader()
        cg_writer.writeheader()

        start_mono = time.monotonic()
        tick = 0
        while not stop_flag[0]:
            res = subprocess.run(
                base_cmd + ["get", "pods", "-l", args.pod_label, "-o", "json"],
                capture_output=True,
                text=True,
                timeout=30,
            )
            if res.returncode != 0:
                sys.stderr.write(
                    "[watch] kubectl get pods failed: %s\n" % res.stderr.strip()
                )
                sys.stderr.flush()
            else:
                pods_json = json.loads(res.stdout)
                pod_alerts, targets = evaluate_pod_statuses(
                    pods_json,
                    baseline_restarts,
                    pending_since=pending_since,
                    pending_stuck_s=args.pending_stuck_s,
                )
                for alert in pod_alerts:
                    sys.stderr.write(
                        "[ALERT][%s][%s] %s: %s\n"
                        % (
                            alert["severity"].upper(),
                            alert["pod"],
                            alert["kind"],
                            alert["message"],
                        )
                    )
                    sys.stderr.flush()
                    af.write(json.dumps(alert, ensure_ascii=False) + "\n")
                    af.flush()
                    snap = os.path.join(
                        args.outdir,
                        "snapshots",
                        "%s-%s-%s"
                        % (time.strftime("%Y%m%d-%H%M%S"), alert["pod"], alert["kind"]),
                    )
                    _capture_snapshot(
                        snap,
                        base_cmd,
                        alert["pod"],
                        alert.get("container", ""),
                        alert,
                        [],
                        pods_json,
                    )
                    if args.fail_fast and alert["severity"] == "critical":
                        return mem_sampler.LIVE_ANOMALY_EXIT_CODE

                for pod, container, node in targets:
                    if (pod, container) not in injected:
                        try:
                            _inject_sampler(base_cmd, pod, container, sampler_path)
                            injected.add((pod, container))
                        except Exception as exc:
                            sys.stderr.write(
                                "[watch] inject %s failed: %s\n" % (pod, exc)
                            )
                            continue

                    rows, err = _sample_pod(
                        base_cmd, pod, container, node, args.pod_python
                    )
                    if rows is None:
                        sys.stderr.write("[watch] sample %s failed: %s\n" % (pod, err))
                        continue
                    for row in rows:
                        if row.get("category") == "__cgroup__":
                            cg_writer.writerow(row)
                        else:
                            proc_writer.writerow(row)
                    pf.flush()
                    cf.flush()

                    watcher = watchers.setdefault(
                        pod, mem_sampler.LiveWatcher(watch_cfg)
                    )
                    alerts = watcher.observe(rows, pod=pod)
                    for alert in alerts:
                        sys.stderr.write(
                            "[ALERT][%s][%s] %s: %s\n"
                            % (
                                alert["severity"].upper(),
                                pod,
                                alert["kind"],
                                alert["message"],
                            )
                        )
                        sys.stderr.flush()
                        af.write(json.dumps(alert, ensure_ascii=False) + "\n")
                        af.flush()
                        snap = os.path.join(
                            args.outdir,
                            "snapshots",
                            "%s-%s-%s"
                            % (time.strftime("%Y%m%d-%H%M%S"), pod, alert["kind"]),
                        )
                        _capture_snapshot(
                            snap, base_cmd, pod, container, alert, rows, pods_json
                        )
                        if args.fail_fast and alert["severity"] == "critical":
                            return mem_sampler.LIVE_ANOMALY_EXIT_CODE

            tick += 1
            if args.duration > 0 and (time.monotonic() - start_mono) >= args.duration:
                break
            next_at = start_mono + tick * args.interval
            sleep_for = next_at - time.monotonic()
            if sleep_for > 0:
                time.sleep(sleep_for)
    return 0


if __name__ == "__main__":
    sys.exit(main())
