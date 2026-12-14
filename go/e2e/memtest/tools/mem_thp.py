#!/usr/bin/env python3
"""Read or set the transparent huge page mode on every node of a cluster.

Memory readings depend on this setting: with `enabled=always` an anonymous
mapping is backed by whole 2 MiB pages on first touch, which raised head
control-plane PSS by 2.3x to 4.5x in the 2026-12-14 measurement. The suite
therefore runs at `never` by default and treats `always` as an explicit control
group.

Two actions:

  --check   read /sys/kernel/mm/transparent_hugepage/enabled on every node by
            exec'ing into a running pod on that node (read-only, no new pods).
  --set     apply a one-shot privileged DaemonSet, verify the per-node result
            from its logs, then delete it. The image's default user is often not
            root while the sysfs file is root-owned, so the setter runs as
            runAsUser 0.

The knob is not namespaced: reading it from inside a pod reports the node value.
Changing it affects only mappings created afterwards, so Ray pods must be
restarted before sampling to get a clean caliber.
"""

import argparse
import json
import os
import subprocess
import sys
import tempfile
import time

KNOB = "/sys/kernel/mm/transparent_hugepage/enabled"
MODES = ("always", "madvise", "never")
DEFAULT_IMAGE = "swr:2512/zenap/ray:v3.0.0.dev0-go-100core-1208a"
DS_NAME = "memtest-thp-setter"

SETTER_MANIFEST = """\
apiVersion: apps/v1
kind: DaemonSet
metadata:
  name: {name}
  namespace: {ns}
  labels:
    app: {name}
spec:
  selector:
    matchLabels:
      app: {name}
  template:
    metadata:
      labels:
        app: {name}
    spec:
      hostPID: true
      tolerations:
        - operator: Exists
      containers:
        - name: setter
          image: {image}
          imagePullPolicy: IfNotPresent
          securityContext:
            privileged: true
            runAsUser: 0
            runAsNonRoot: false
          env:
            - name: NODE_NAME
              valueFrom:
                fieldRef:
                  fieldPath: spec.nodeName
            - name: MODE
              value: {mode}
          command:
            - /bin/sh
            - -c
            - |
              KN={knob}
              before=$(cat $KN 2>/dev/null)
              echo "$MODE" > $KN 2>/dev/null
              if ! grep -q "\\[$MODE\\]" $KN 2>/dev/null; then
                nsenter -t 1 -m -- sh -c "echo $MODE > $KN" 2>/dev/null
              fi
              after=$(cat $KN 2>/dev/null)
              echo "RESULT node=$NODE_NAME mode=$MODE before=[$before] after=[$after]"
              sleep 900
"""


def kubectl_base(args):
    cmd = ["kubectl"]
    if args.kubeconfig:
        cmd += ["--kubeconfig", args.kubeconfig]
    if args.kubectl_server:
        cmd += ["--server", args.kubectl_server, "--insecure-skip-tls-verify"]
    return cmd


def run(cmd, timeout=60):
    try:
        return subprocess.run(
            cmd, capture_output=True, text=True, timeout=timeout
        )
    except subprocess.TimeoutExpired:
        out = subprocess.CompletedProcess(cmd, 124, "", "timeout after %ss" % timeout)
        return out


def parse_mode(text):
    """Return the bracketed active choice from the knob, or None."""
    if not text:
        return None
    start = text.find("[")
    end = text.find("]", start + 1) if start >= 0 else -1
    if start < 0 or end < 0:
        return None
    return text[start + 1:end].strip() or None


def nodes(kc):
    res = run(kc + ["get", "nodes", "-o", "json"])
    if res.returncode != 0:
        sys.exit("cannot list nodes: %s" % (res.stderr.strip() or res.stdout.strip()))
    return sorted(item["metadata"]["name"] for item in json.loads(res.stdout)["items"])


def _matches_label(labels, spec):
    """spec is "key" or "key=value"; empty spec matches nothing."""
    if not spec:
        return False
    if "=" in spec:
        key, value = spec.split("=", 1)
        return labels.get(key) == value
    return spec in labels


def pods_by_node(kc, prefer_label):
    """Map node -> [pod specs], preferring pods that carry the given label."""
    res = run(kc + ["get", "pods", "--all-namespaces",
                    "--field-selector", "status.phase=Running", "-o", "json"])
    if res.returncode != 0:
        sys.exit("cannot list pods: %s" % (res.stderr.strip() or res.stdout.strip()))
    preferred, others = {}, {}
    for item in json.loads(res.stdout)["items"]:
        node = item.get("spec", {}).get("nodeName")
        if not node:
            continue
        entry = (item["metadata"]["namespace"], item["metadata"]["name"],
                 [c["name"] for c in item["spec"].get("containers", [])])
        bucket = preferred if _matches_label(item["metadata"].get("labels", {}), prefer_label) else others
        bucket.setdefault(node, []).append(entry)
    merged = {}
    for node in set(preferred) | set(others):
        merged[node] = preferred.get(node, []) + others.get(node, [])
    return merged


def read_knob(kc, node, pods):
    """Read the knob from the first pod on this node that answers."""
    for ns, pod, containers in pods.get(node, []):
        for container in containers:
            res = run(kc + ["exec", "-n", ns, pod, "-c", container,
                            "--", "cat", KNOB], timeout=30)
            if res.returncode == 0:
                mode = parse_mode(res.stdout)
                if mode:
                    return mode, "%s/%s" % (ns, pod)
    return None, None


def action_check(args):
    kc = kubectl_base(args)
    node_list = nodes(kc)
    pods = pods_by_node(kc, args.pod_label)
    print("%-22s %-34s %-10s %s" % ("node", "read through pod", "mode", "verdict"))
    bad, unknown = [], []
    for node in node_list:
        mode, source = read_knob(kc, node, pods)
        if mode is None:
            unknown.append(node)
            verdict = "UNKNOWN (no pod could read it)"
        elif mode == args.mode:
            verdict = "ok"
        else:
            bad.append(node)
            verdict = "MISMATCH"
        print("%-22s %-34s %-10s %s" % (node, source or "-", mode or "-", verdict))
    print()
    if bad:
        print("%d/%d nodes are not at %s: %s" % (len(bad), len(node_list), args.mode, ", ".join(bad)))
        print("fix with: memtest thp --thp-action set --thp-mode %s ..." % args.mode)
    if unknown:
        print("%d/%d nodes could not be read (no exec-able pod): %s"
              % (len(unknown), len(node_list), ", ".join(unknown)))
    if not bad and not unknown:
        print("all %d nodes report %s" % (len(node_list), args.mode))
    if bad or (unknown and not args.allow_unknown):
        return 1
    return 0


def action_set(args):
    kc = kubectl_base(args)
    node_list = nodes(kc)
    manifest = SETTER_MANIFEST.format(name=DS_NAME, ns=args.namespace, image=args.image,
                                      mode=args.mode, knob=KNOB)
    with tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False) as handle:
        handle.write(manifest)
        path = handle.name
    try:
        res = run(kc + ["apply", "-f", path], timeout=120)
        if res.returncode != 0:
            sys.exit("apply failed: %s" % res.stderr.strip())
        print("applied %s/%s; waiting for %d setter pods"
              % (args.namespace, DS_NAME, len(node_list)))
        selector = "app=%s" % DS_NAME
        deadline = time.time() + args.timeout
        while time.time() < deadline:
            res = run(kc + ["get", "pods", "-n", args.namespace, "-l", selector,
                            "-o", "json"], timeout=60)
            if res.returncode == 0:
                items = json.loads(res.stdout)["items"]
                running = sum(1 for p in items
                              if p.get("status", {}).get("phase") == "Running")
                if running >= len(node_list):
                    break
            time.sleep(5)
        else:
            print("timed out after %ss waiting for setter pods" % args.timeout)

        results = {}
        res = run(kc + ["get", "pods", "-n", args.namespace, "-l", selector,
                        "-o", "json"], timeout=60)
        for item in json.loads(res.stdout).get("items", []) if res.returncode == 0 else []:
            node = item.get("spec", {}).get("nodeName")
            logs = run(kc + ["logs", "-n", args.namespace, item["metadata"]["name"]],
                       timeout=60)
            line = next((l for l in logs.stdout.splitlines() if l.startswith("RESULT")),
                        None)
            results[node] = line or "no RESULT line: %s" % logs.stderr.strip()[:80]
        for node in node_list:
            print("  %-22s %s" % (node, results.get(node, "no setter pod")))
    finally:
        run(kc + ["delete", "daemonset", "-n", args.namespace, DS_NAME,
                  "--wait=false"], timeout=120)
        os.unlink(path)

    missing = [n for n in node_list if not results.get(n, "").startswith("RESULT")]
    unset = [n for n in node_list
             if n in results and ("[%s]" % args.mode) not in results[n]]
    if missing or unset:
        print("\nnot confirmed: %s" % ", ".join(missing + unset))
        return 1
    print("\nall %d nodes now report %s; restart the Ray pods before sampling"
          % (len(node_list), args.mode))
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--kubeconfig", required=True)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--kubectl-server", default="")
    parser.add_argument("--mode", choices=MODES, default="never",
                        help="expected mode for --check, target mode for --set (default never)")
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--set", dest="do_set", action="store_true")
    parser.add_argument("--image", default=DEFAULT_IMAGE,
                        help="image for the one-shot setter DaemonSet")
    parser.add_argument("--pod-label", default="",
                        help="prefer pods carrying this label key when reading the knob")
    parser.add_argument("--allow-unknown", action="store_true",
                        help="do not fail when a node has no pod that can read the knob")
    parser.add_argument("--timeout", type=int, default=300)
    args = parser.parse_args(argv)
    if args.check == args.do_set:
        parser.error("choose exactly one of --check or --set")
    return action_check(args) if args.check else action_set(args)


if __name__ == "__main__":
    sys.exit(main())
