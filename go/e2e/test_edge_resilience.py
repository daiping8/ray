#!/usr/bin/env python3
"""Edge-case resilience E2E test suite for Ray clusters.

Covers edge failure and recovery scenarios observed during multi-node evaluation:
  - Worker process os._exit(1) crash reporting and worker pool recovery
  - Bulk ray.cancel(..., force=True) task cancellation
  - Async actor max_concurrency saturation and completion
  - Runtime context node_id lookup via ray.get_runtime_context().get_node_id()

Usage:
  python go/e2e/test_edge_resilience.py --ray-address=auto
  RAYGO_E2E=1 python -m pytest go/e2e/test_edge_resilience.py -v
"""

import argparse
import asyncio
import os
import sys
import time

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
RAY_PYTHON_PATH = os.path.join(REPO_ROOT, "python")


def _import_ray():
    if RAY_PYTHON_PATH not in sys.path:
        sys.path.insert(0, RAY_PYTHON_PATH)
    import ray

    return ray


def verify_worker_crash_and_pool_recovery(ray, count=6):
    """Verify os._exit(1) surfaces WorkerCrashedError and subsequent tasks succeed."""

    @ray.remote(max_retries=0)
    def crash_worker():
        os._exit(1)

    @ray.remote
    def healthy_task(x):
        return x * 2, ray.get_runtime_context().get_node_id()

    refs = [crash_worker.remote() for _ in range(count)]
    crashed = 0
    for ref in refs:
        try:
            ray.get(ref)
        except ray.exceptions.WorkerCrashedError:
            crashed += 1
    assert crashed == count, f"expected {count} WorkerCrashedError, got {crashed}"

    results = ray.get([healthy_task.remote(i) for i in range(count)])
    assert [r[0] for r in results] == [i * 2 for i in range(count)]
    assert all(r[1] for r in results)
    print(f"[ok] worker crash & pool recovery verified ({count}/{count})")


def verify_force_cancel_tasks(ray, count=20):
    """Verify bulk ray.cancel(..., force=True) cancels running tasks cleanly."""

    @ray.remote
    def sleeper():
        time.sleep(60)
        return "done"

    refs = [sleeper.remote() for _ in range(count)]
    time.sleep(1.0)
    for ref in refs:
        ray.cancel(ref, force=True)

    cancelled = 0
    for ref in refs:
        try:
            ray.get(ref, timeout=15)
        except (ray.exceptions.TaskCancelledError, ray.exceptions.WorkerCrashedError):
            cancelled += 1
    assert cancelled == count, f"expected {count} cancelled tasks, got {cancelled}"
    print(f"[ok] bulk force-cancel verified ({count}/{count})")


def verify_async_actor_concurrency(ray, concurrency=20, calls=100):
    """Verify async actor max_concurrency saturation completes without deadlock."""

    @ray.remote(max_concurrency=concurrency)
    class AsyncEcho:
        async def ping(self, idx):
            await asyncio.sleep(0.05)
            return idx

    actor = AsyncEcho.remote()
    results = ray.get([actor.ping.remote(i) for i in range(calls)], timeout=30)
    assert results == list(range(calls))
    print(f"[ok] async actor concurrency verified ({calls}/{calls})")


def run_all(ray_address="auto"):
    ray = _import_ray()
    ray.init(address=ray_address, ignore_reinit_error=True)
    try:
        verify_worker_crash_and_pool_recovery(ray)
        verify_force_cancel_tasks(ray)
        verify_async_actor_concurrency(ray)
    finally:
        ray.shutdown()


def test_edge_resilience_e2e():
    if os.environ.get("RAYGO_E2E") != "1":
        import pytest

        pytest.skip("Set RAYGO_E2E=1 to run live cluster edge resilience E2E test")
    run_all(os.environ.get("RAY_ADDRESS", "auto"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ray-address", default="auto", help="Ray cluster address")
    args = parser.parse_args()
    run_all(args.ray_address)


if __name__ == "__main__":
    main()
