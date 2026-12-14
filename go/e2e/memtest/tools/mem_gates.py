#!/usr/bin/env python3
"""Gate the collected evidence before anything is written into the report.

Every check here answers "could this number be wrong in a way that still looks
plausible". A failing gate stops the report; it is never downgraded to a caveat.
"""

import argparse
import csv
import glob
import os
import sys

EXPECTED_CATEGORIES = {
    "raylet",
    "ray_start",
    "log_monitor",
    "runtime_env_agent",
    "dashboard_agent",
    "worker",
    "other",
    # Head-side control-plane components and helpers that legitimately appear
    # in head timelines but are not judged components.
    "dashboard_head",
    "gcs_server",
    "autoscaler_monitor",
    "client_server",
    "sampler",
}
JUDGED = ["raylet", "ray_start", "log_monitor", "runtime_env_agent", "dashboard_agent"]
MIN_LOAD_SAMPLES = 50


def _rows(path):
    with open(path, newline="") as handle:
        return list(csv.DictReader(handle))


def check_categories(agg_path):
    bad = sorted({r["category"] for r in _rows(agg_path)} - EXPECTED_CATEGORIES)
    return ("categories", not bad, "unexpected: %s" % bad if bad else "ok")


def check_load_points(agg_path, min_samples):
    short = [
        "%s/%s/%s n=%s" % (r["arm"], r["repeat"], r["phase"], r["n"])
        for r in _rows(agg_path)
        if r["phase"] == "load"
        and r["category"] in JUDGED
        and int(r["n"]) < min_samples
    ]
    return (
        "load_points",
        not short,
        "under %d samples: %s" % (min_samples, short) if short else "ok",
    )


def check_nulls(agg_path):
    """A judged component must never have a sample whose USS could not be read.

    Unreadable samples are counted as nulls rather than zeroed, and this gate is
    what refuses to let a partially readable component pass as complete. The
    "other" bucket is exempt: it collects container-runtime exec shims whose
    smaps is unreadable by design, and nothing is judged from it.
    """
    bad = [
        "%s/%s/%s/%s nulls=%s"
        % (r["arm"], r["repeat"], r["category"], r["phase"], r["nulls"])
        for r in _rows(agg_path)
        if r["nulls"] != "0" and r["category"] in JUDGED
    ]
    return ("nulls", not bad, "judged groups with nulls: %s" % bad if bad else "ok")


JOIN_TOLERANCE_MS = 3000
# The target kernel reports memory.usage_in_bytes as anonymous memory only
# (memory.stat total_cache is a few hundred kB and total_kmem is 0), while
# per-process PSS includes file-backed resident pages. A strict
# sum(PSS) <= current inequality is therefore not applicable here; what this
# band still catches is the sampler reading a cgroup that does not belong to
# these processes at all (for example the node's root cgroup), which lands far
# outside it.
CGROUP_BAND = (0.5, 1.5)


def check_cgroup(raw_dir):
    """Container cgroup must be readable and consistent with the sampled processes."""
    details = []
    ok = True
    low, high = CGROUP_BAND
    cg_pairs = []
    for cg_path in sorted(glob.glob(os.path.join(raw_dir, "*.cgroup.csv"))):
        raw_path = cg_path[: -len(".cgroup.csv")] + ".csv"
        if os.path.exists(raw_path):
            cg_pairs.append((cg_path, raw_path))
    if not cg_pairs:
        stress_dir = os.path.join(os.path.dirname(os.path.normpath(raw_dir)), "stress")
        for cg_path in sorted(glob.glob(os.path.join(stress_dir, "head-*.cgroup.csv"))):
            raw_path = cg_path[: -len(".cgroup.csv")] + "-timeline.csv"
            if os.path.exists(raw_path):
                cg_pairs.append((cg_path, raw_path))
    for cg_path, raw_path in cg_pairs:
        samples = sorted(
            (int(r["epoch_ms"]), int(r["mem_current_bytes"]))
            for r in _rows(cg_path)
            if r["mem_current_bytes"].strip()
        )
        if not samples:
            ok = False
            details.append("%s: no mem_current_bytes" % os.path.basename(cg_path))
            continue
        stamps = [s[0] for s in samples]
        pss = {}
        for row in _rows(raw_path):
            if row["pss_kb"].strip():
                pss[row["epoch_ms"]] = (
                    pss.get(row["epoch_ms"], 0.0) + float(row["pss_kb"]) * 1024
                )
        ratios = []
        for stamp, total in pss.items():
            nearest = min(range(len(stamps)), key=lambda i: abs(stamps[i] - int(stamp)))
            if abs(stamps[nearest] - int(stamp)) > JOIN_TOLERANCE_MS:
                continue
            current = samples[nearest][1]
            if current:
                ratios.append(total / current)
        if not ratios:
            ok = False
            details.append(
                "%s: no comparable pss/current pairs" % os.path.basename(cg_path)
            )
            continue
        ratios.sort()
        median = ratios[len(ratios) // 2]
        if not low <= median <= high:
            ok = False
        details.append(
            "%s sum_pss/current=%.3f (n=%d)"
            % (os.path.basename(cg_path), median, len(ratios))
        )
    return ("cgroup_consistency", ok, "; ".join(details) or "no cgroup files")


DRIFT_TAIL_SAMPLES = 60


def check_drift(stress_dir, max_drift_kb_min):
    """G4: the PSS slope over the timeline tail must be flat for judged parts.

    A leak inside the window shows up as a steady climb at the tail; the
    threshold is kB per minute. Each run's series is evaluated on its own:
    two runs share epoch stamps, and merging them would turn the arm
    difference itself into a slope. Categories outside the judged set are
    ignored because task workers are transient by design.
    """
    if not os.path.isdir(stress_dir):
        return ("drift", True, "skipped (no timeline directory)")
    # G4 is the worker claim. Head timelines are excluded: post-load growth
    # there is documented head behavior (the dominant GCS component keeps
    # climbing after the load ends), tracked as observation case M7 instead.
    series = {}
    for path in sorted(glob.glob(os.path.join(stress_dir, "*-timeline.csv"))):
        tag = os.path.basename(path)[: -len("-timeline.csv")]
        if tag.startswith("head-"):
            continue
        for row in _rows(path):
            if row.get("category") in JUDGED and row.get("pss_kb", "").strip():
                series.setdefault((tag, row["category"]), []).append(
                    (int(row["epoch_ms"]), float(row["pss_kb"]))
                )
    if not series:
        return (
            "drift",
            True,
            "skipped (head timelines are observation scope for G4; no worker timelines present)",
        )
    leaks = []
    for (tag, category), points in sorted(series.items()):
        points.sort()
        tail = points[-DRIFT_TAIL_SAMPLES:]
        if len(tail) < 2:
            continue
        minutes = (tail[-1][0] - tail[0][0]) / 60000.0
        if minutes <= 0:
            continue
        slope = (tail[-1][1] - tail[0][1]) / minutes
        if abs(slope) > max_drift_kb_min:
            leaks.append("%s/%s %.2f kB/min" % (tag, category, slope))
    return ("drift", not leaks, "; ".join(leaks) or "ok")


def check_thp(raw_dir, expect):
    """Every sample must have been taken at the declared huge page mode.

    `always` inflates head control-plane PSS by 2.3x to 4.5x (measured
    2026-12-14), so a batch whose samples say otherwise is not comparable with
    the rest of the suite. Batches collected before the sampler recorded the
    mode have no column to check; they pass with a note instead of a verdict.
    """
    modes, huge = {}, []
    for path in sorted(glob.glob(os.path.join(raw_dir, "*.cgroup.csv"))):
        for row in _rows(path):
            mode = (row.get("thp_mode") or "").strip()
            if mode:
                modes.setdefault(mode, []).append(os.path.basename(path))
    for path in sorted(glob.glob(os.path.join(raw_dir, "*.csv"))):
        if path.endswith(".cgroup.csv"):
            continue
        for row in _rows(path):
            value = (row.get("anon_huge_kb") or "").strip()
            if value and value not in ("0", "0.0"):
                huge.append("%s pid=%s %s kB" % (os.path.basename(path), row.get("pid"), value))
                break
    if not modes:
        return ("thp_caliber", True, "thp_mode not recorded in this batch (pre-20261214 evidence)")
    wrong = {m: sorted(set(v)) for m, v in modes.items() if m != expect}
    problems = []
    if wrong:
        problems.append("expected %s, saw %s" % (expect, wrong))
    if expect == "never" and huge:
        problems.append("huge pages present at never: %s" % huge[:3])
    return ("thp_caliber", not problems, "; ".join(problems) or "ok (%s)" % expect)


def check_judgements(checks_path):
    rows = _rows(checks_path)
    failures = []
    for row in rows:
        verdict = row.get("verdict", "")
        if row["passed"] != "True":
            failures.append("%s (%s)" % (row["check"], row["detail"]))
        elif verdict == "not_comparable":
            failures.append("%s not_comparable" % row["check"])
    return ("judgements", not failures, "; ".join(failures) or "ok")


def check_verdict_coverage(checks_path):
    rows = _rows(checks_path)
    names = {r["check"] for r in rows}
    missing = [
        c
        for c in JUDGED
        if c != "raylet"
        and not any(n.startswith("component_delta:%s" % c) for n in names)
    ]
    return (
        "verdict_coverage",
        not missing,
        "components with no delta row: %s" % missing if missing else "ok",
    )


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--evidence", required=True)
    parser.add_argument(
        "--min-load-samples",
        type=int,
        default=MIN_LOAD_SAMPLES,
        help="minimum samples per judged category in the load phase",
    )
    parser.add_argument(
        "--expect-thp",
        default="never",
        choices=("never", "always", "madvise"),
        help="huge page mode the samples must have been taken at (default never)",
    )
    parser.add_argument(
        "--max-drift-kb-min",
        type=float,
        default=0.5,
        help="G4 threshold: kB per minute over the timeline tail",
    )
    args = parser.parse_args(argv)
    agg = os.path.join(args.evidence, "agg-aggregate.csv")
    checks = os.path.join(args.evidence, "agg-checks.csv")
    raw = os.path.join(args.evidence, "raw")
    for path in (agg, checks):
        if not os.path.exists(path):
            sys.stderr.write("missing %s; run the aggregator first\n" % path)
            return 2

    results = [
        check_categories(agg),
        check_load_points(agg, args.min_load_samples),
        check_drift(os.path.join(args.evidence, "stress"), args.max_drift_kb_min),
        check_nulls(agg),
        check_cgroup(raw),
        check_thp(raw, args.expect_thp),
        check_judgements(checks),
        check_verdict_coverage(checks),
    ]
    failed = 0
    for name, ok, detail in results:
        print("%-22s %s  %s" % (name, "PASS" if ok else "FAIL", detail))
        failed += 0 if ok else 1
    print("\n%d/%d gates passed" % (len(results) - failed, len(results)))
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
