"""Repeatable P95 allocation benchmark with and without reconciliation noise."""

from __future__ import annotations

import gc
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List

from .ipam_core import AddressBlock, IPAMControlPlane, IPAMLimits, percentile


def benchmark_blocks() -> List[AddressBlock]:
    blocks: List[AddressBlock] = []
    for cni_index, cni in enumerate(("calico", "cilium")):
        for family in ("ipv4", "ipv6"):
            for block_index in range(2):
                if family == "ipv4":
                    cidr = "10.%d.%d.0/22" % (20 + cni_index, block_index * 4)
                else:
                    cidr = "fd00:%x:%x::/118" % (20 + cni_index, block_index * 4)
                blocks.append(
                    AddressBlock(
                        block_id="bench-%s-%s-%d" % (cni, family, block_index),
                        family=family,
                        cni=cni,
                        cidr=cidr,
                    )
                )
    return blocks


def _worker_samples(
    control_plane: IPAMControlPlane,
    prefix: str,
    worker_id: int,
    requests_per_worker: int,
) -> List[float]:
    samples: List[float] = []
    for index in range(requests_per_worker):
        key = "%s-%d-%d" % (prefix, worker_id, index)
        started = time.perf_counter()
        control_plane.allocate(
            pod_uid=key,
            cni="calico",
            node_id="bench-node-%d" % worker_id,
        )
        samples.append((time.perf_counter() - started) * 1000.0)
    return samples


def _measure_phase(
    control_plane: IPAMControlPlane,
    prefix: str,
    requests: int,
    workers: int,
) -> Dict[str, Any]:
    requests_per_worker = max(1, requests // workers)
    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = [
            executor.submit(
                _worker_samples,
                control_plane,
                prefix,
                worker_id,
                requests_per_worker,
            )
            for worker_id in range(workers)
        ]
        samples: List[float] = []
        for future in futures:
            samples.extend(future.result())
    return {
        "samples": len(samples),
        "p50_ms": percentile(samples, 0.50),
        "p95_ms": percentile(samples, 0.95),
        "p99_ms": percentile(samples, 0.99),
        "max_ms": max(samples),
    }


def run_p95_benchmark(requests: int = 1000, workers: int = 1) -> Dict[str, Any]:
    limits = IPAMLimits(max_state_bytes=128 * 1024 * 1024)
    gc.collect()
    gc.disable()
    try:
        baseline_cp = IPAMControlPlane(blocks=benchmark_blocks(), limits=limits)
        for index in range(40):
            baseline_cp.allocate(
                "warm-base-%d" % index,
                cni="calico",
                node_id="warm-node",
            )
        baseline = _measure_phase(baseline_cp, "baseline", requests, workers)

        fault_cp = IPAMControlPlane(blocks=benchmark_blocks(), limits=limits)
        for index in range(40):
            fault_cp.allocate(
                "warm-fault-%d" % index,
                cni="calico",
                node_id="warm-node",
            )

        stop_noise = threading.Event()
        noise_iterations = 0

        def reconciliation_noise() -> None:
            nonlocal noise_iterations
            while not stop_noise.wait(0.05):
                fault_cp.tick(check_invariants=False)
                noise_iterations += 1
                if noise_iterations % 10 == 0:
                    fault_cp.pool_utilization()

        noise_thread = threading.Thread(
            target=reconciliation_noise,
            name="ipam-benchmark-reconciler",
            daemon=True,
        )
        noise_thread.start()
        try:
            fault = _measure_phase(fault_cp, "fault", requests, workers)
        finally:
            stop_noise.set()
            noise_thread.join(timeout=2.0)
    finally:
        gc.enable()
        gc.collect()

    ratio = fault["p95_ms"] / baseline["p95_ms"] if baseline["p95_ms"] > 0 else 0.0
    return {
        "ok": ratio <= 1.20,
        "limit_ratio": 1.20,
        "requests_per_phase": baseline["samples"],
        "workers": workers,
        "measurement": "in-process allocation latency; concurrency is covered separately",
        "baseline": baseline,
        "fault_with_background_reconcile": fault,
        "p95_ratio": ratio,
        "memory_baseline_bytes": baseline_cp.memory_usage()["estimated_bytes"],
        "memory_fault_bytes": fault_cp.memory_usage()["estimated_bytes"],
    }
