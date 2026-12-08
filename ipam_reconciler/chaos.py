"""Deterministic chaos and continuous invariant validation."""

from __future__ import annotations

import random
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from .ipam_core import (
    AllocationResult,
    IPAMControlPlane,
    IPAMLimits,
    NodeObservation,
    NodeReport,
    VirtualClock,
    default_blocks,
)


@dataclass
class ChaosConfig:
    seed: int = 72424
    duration_s: float = 120.0
    tick_s: float = 0.2
    report_interval_s: float = 1.0
    churn_interval_s: float = 1.0
    target_utilization: float = 0.85
    node_count: int = 6
    cnis: Tuple[str, ...] = ("calico", "cilium")
    blocks_per_family: int = 5
    offline_node_index: int = 2
    offline_start_s: float = 20.0
    offline_duration_s: float = 35.0
    partition_start_s: float = 45.0
    partition_duration_s: float = 20.0
    response_loss_at_s: float = 48.0
    response_loss_jobs: int = 10
    del_failure_at_s: float = 12.0
    migration_times: Tuple[float, ...] = (10.0, 40.0, 70.0, 105.0)
    convergence_deadline_s: float = 15.0


@dataclass
class SimPod:
    key: str
    pod_uid: str
    network: str
    cni: str
    node_id: str
    allocation: AllocationResult
    sandbox_id: str
    sandbox_state: str = "READY"
    route_present: bool = True
    active: bool = True
    phase: str = "RUNNING"
    generation: int = 1
    protected: bool = False
    created_at: float = 0.0
    termination_at: Optional[float] = None


class ChaosDeleteHandler:
    """Deterministic CNI DEL failure injector keyed by allocation business key."""

    def __init__(self) -> None:
        self.failing_remaining: Dict[str, int] = {}
        self.attempts = 0
        self.failures = 0
        self.successes = 0

    def fail_key(self, key: str, attempts: int = 2) -> None:
        self.failing_remaining[key] = attempts

    def __call__(self, lease: Any, allocation: Any) -> None:
        self.attempts += 1
        remaining = self.failing_remaining.get(allocation.key, 0)
        if remaining > 0:
            self.failing_remaining[allocation.key] = remaining - 1
            self.failures += 1
            raise RuntimeError(
                "simulated CNI DEL timeout for %s %s" % (allocation.key, lease.address)
            )
        self.successes += 1


class ChaosHarness:
    def __init__(self, config: Optional[ChaosConfig] = None):
        self.cfg = config or ChaosConfig()
        self.rng = random.Random(self.cfg.seed)
        self.clock = VirtualClock(1_000_000.0)
        self.delete_handler = ChaosDeleteHandler()
        self.limits = IPAMLimits(
            lease_ttl_s=10.0,
            observation_fresh_s=3.0,
            dead_node_reclaim_delay_s=10.0,
            released_retention_s=20.0,
            convergence_deadline_s=self.cfg.convergence_deadline_s,
            max_state_bytes=128 * 1024 * 1024,
        )
        self.cp = IPAMControlPlane(
            blocks=self._build_blocks(),
            limits=self.limits,
            clock=self.clock,
            delete_handler=self.delete_handler,
        )
        self.t0 = self.clock.now()
        self.nodes: List[str] = []
        self.node_cni: Dict[str, str] = {}
        self.node_online: Dict[str, bool] = {}
        self.node_cache: Dict[str, Dict[str, CacheEntry]] = {}
        self.pods: Dict[str, SimPod] = {}
        self.util_samples: List[Dict[str, float]] = []
        self.events: List[Dict[str, Any]] = []
        self.violations: List[str] = []
        self.recovery_starts: Dict[str, float] = {}
        self.recovery_times: List[float] = []
        self.recovery_converged: Dict[str, bool] = {}
        self.recovery_timeouts: set[str] = set()
        self.loss_jobs: List[Dict[str, Any]] = []
        self.pending_creations: List[Dict[str, str]] = []
        self.migration_jobs: List[Dict[str, Any]] = []
        self.global_partition = False
        self.offline_node: Optional[str] = None
        self.pod_sequence = 0
        self._setup_nodes_and_initial_pods()

    def _build_blocks(self) -> List[Any]:
        blocks: List[Any] = []
        for cni_index, cni in enumerate(self.cfg.cnis):
            for family in ("ipv4", "ipv6"):
                for block_index in range(self.cfg.blocks_per_family):
                    if family == "ipv4":
                        cidr = "10.%d.%d.0/26" % (30 + cni_index, block_index + 1)
                    else:
                        cidr = "fd00:%x:%x::/122" % (
                            30 + cni_index,
                            block_index + 1,
                        )
                    from .ipam_core import AddressBlock

                    blocks.append(
                        AddressBlock(
                            block_id="chaos-%s-%s-%d" % (cni, family, block_index),
                            family=family,
                            cni=cni,
                            cidr=cidr,
                        )
                    )
        return blocks

    def _setup_nodes_and_initial_pods(self) -> None:
        for index in range(self.cfg.node_count):
            node_id = "node-%d" % index
            cni = self.cfg.cnis[index % len(self.cfg.cnis)]
            self.nodes.append(node_id)
            self.node_cni[node_id] = cni
            self.node_online[node_id] = True
            self.node_cache[node_id] = {}
            self.cp.register_node(node_id, cni, now=self.clock.now())

        stats = self.cp.all_block_stats()
        family_capacity: Dict[str, int] = {}
        for stat in stats:
            family_capacity[stat.family] = (
                family_capacity.get(stat.family, 0) + stat.capacity
            )
        target = int(min(family_capacity.values()) * self.cfg.target_utilization)
        for index in range(target):
            node_id = self.nodes[index % self.cfg.node_count]
            uid = "init-pod-%d-%d" % (self.cfg.seed, index)
            self._add_pod(uid, node_id, request_id="init-%d-%d" % (self.cfg.seed, index))
        self._sample_utilization()
        self._check_invariants()

    def elapsed(self) -> float:
        return self.clock.now() - self.t0

    def _add_pod(
        self,
        uid: str,
        node_id: str,
        protected: bool = False,
        request_id: Optional[str] = None,
    ) -> SimPod:
        now = self.clock.now()
        cni = self.node_cni[node_id]
        result = self.cp.allocate(
            pod_uid=uid,
            network="podnet",
            cni=cni,
            node_id=node_id,
            request_id=request_id or "alloc-%s" % uid,
            now=now,
        )
        pod = SimPod(
            key=result.key,
            pod_uid=uid,
            network="podnet",
            cni=cni,
            node_id=node_id,
            allocation=result,
            sandbox_id="sbx-%s" % uid,
            created_at=now,
            protected=protected,
        )
        self.pods[result.key] = pod
        self.node_cache[node_id][result.key] = result.to_cache_entry()
        return pod

    def _send_report(self, node_id: str, now: Optional[float] = None) -> Any:
        timestamp = self.clock.now() if now is None else now
        entries = list(self.node_cache[node_id].values())
        observations: List[NodeObservation] = []
        for pod in self.pods.values():
            if pod.node_id != node_id:
                continue
            observations.append(
                NodeObservation(
                    key=pod.key,
                    pod_uid=pod.pod_uid,
                    network=pod.network,
                    cni=pod.cni,
                    active=pod.active,
                    sandbox_id=pod.sandbox_id,
                    sandbox_state=pod.sandbox_state,
                    route_present=pod.route_present,
                    generation=pod.generation,
                    observed_at=timestamp,
                )
            )
        report = NodeReport(
            node_id=node_id,
            entries=entries,
            observations=observations,
            cache_version=len(entries),
            reported_at=timestamp,
        )
        result = self.cp.handle_report(report)
        self.node_cache[node_id] = {
            item.key: item.to_cache_entry() for item in result.allocations
        }
        return result

    def _send_all_reports(self, now: float) -> None:
        for node_id in self.nodes:
            if self.node_online[node_id]:
                self._send_report(node_id, now)

    def _terminate_pod(self, pod: SimPod, now: Optional[float] = None) -> None:
        timestamp = self.clock.now() if now is None else now
        pod.phase = "TERMINATING"
        pod.active = False
        pod.sandbox_state = "REMOVED"
        pod.route_present = False
        pod.termination_at = timestamp
        self._send_report(pod.node_id, timestamp)
        self.cp.request_release(pod.key, now=timestamp)
        self._send_report(pod.node_id, timestamp)

    def _create_replacement(self, node_id: str) -> SimPod:
        if self.global_partition:
            from .ipam_core import PartitionError

            raise PartitionError("control plane partition blocks new allocation")
        self.pod_sequence += 1
        uid = "churn-pod-%d-%d" % (self.cfg.seed, self.pod_sequence)
        return self._add_pod(uid, node_id)

    def _sample_utilization(self) -> None:
        utilization = self.cp.pool_utilization()
        self.util_samples.append(
            {
                "elapsed_s": self.elapsed(),
                "utilization": float(utilization["utilization"]),
                "ipv4": float(utilization["by_family"].get("ipv4", 0.0)),
                "ipv6": float(utilization["by_family"].get("ipv6", 0.0)),
            }
        )

    def _check_invariants(self) -> None:
        for violation in self.cp.assert_invariants():
            if violation not in self.violations:
                self.violations.append(violation)
        memory = self.cp.memory_usage()
        if memory["estimated_bytes"] > self.limits.max_state_bytes:
            message = "state memory cap exceeded: %s" % memory
            if message not in self.violations:
                self.violations.append(message)
        if memory["inflight_requests"] > self.limits.max_inflight:
            message = "request concurrency cap exceeded: %s" % memory
            if message not in self.violations:
                self.violations.append(message)

    def _record_event(self, event_type: str, **details: Any) -> None:
        event = {"at_s": round(self.elapsed(), 3), "type": event_type}
        event.update(details)
        self.events.append(event)

    def _inject_del_failure(self, now: float) -> None:
        node_id = self.nodes[0]
        pod = self._add_pod(
            "special-del-failure-%d" % self.cfg.seed,
            node_id,
            protected=True,
        )
        self.delete_handler.fail_key(pod.key, attempts=2)
        self._terminate_pod(pod, now)
        self._record_event(
            "cni_del_failure_injected",
            key=pod.key,
            node=node_id,
        )

    def _start_migration(self, index: int, now: float) -> None:
        candidates = [
            stat
            for stat in self.cp.all_block_stats()
            if stat.used > 0 and stat.state == "ACTIVE"
        ]
        if not candidates:
            self.violations.append("no occupied block available for migration")
            return
        family = self.rng.choice(("ipv4", "ipv6"))
        family_stats = [stat for stat in candidates if stat.family == family]
        owner_counts: Dict[str, int] = {}
        for stat in family_stats:
            owner_counts[stat.owner_cni] = owner_counts.get(stat.owner_cni, 0) + 1
        source_cni = max(self.cfg.cnis, key=lambda cni: owner_counts.get(cni, 0))
        source_candidates = [
            stat for stat in family_stats if stat.owner_cni == source_cni
        ]
        if not source_candidates:
            self.violations.append("no migration candidate for source CNI %s" % source_cni)
            return
        block = self.rng.choice(source_candidates)
        target_cni = next(cni for cni in self.cfg.cnis if cni != source_cni)
        migration = self.cp.migrate_block(block.block_id, target_cni, now)
        source_nodes = [
            node_id
            for node_id in self.nodes
            if self.node_cni[node_id] == migration.from_cni
            and self.node_online[node_id]
        ]
        temp_keys: List[str] = []
        for temp_index in range(3):
            node_id = source_nodes[temp_index % max(1, len(source_nodes))]
            pod = self._add_pod(
                "mig-temp-%d-%d-%d" % (self.cfg.seed, index, temp_index),
                node_id,
                protected=True,
            )
            temp_keys.append(pod.key)
        self.migration_jobs.append(
            {
                "migration_id": migration.migration_id,
                "block_id": block.block_id,
                "due": now + 2.0,
                "temp_keys": temp_keys,
            }
        )
        self._record_event(
            "block_migration_started",
            migration_id=migration.migration_id,
            block=block.block_id,
            from_cni=migration.from_cni,
            to_cni=migration.to_cni,
            active_leases=migration.active_leases,
        )

    def _process_migrations(self, now: float) -> None:
        remaining: List[Dict[str, Any]] = []
        for job in self.migration_jobs:
            if now < job["due"]:
                remaining.append(job)
                continue
            migration = self.cp.complete_migration(job["migration_id"], now)
            for key in job["temp_keys"]:
                pod = self.pods.get(key)
                if pod is not None and pod.phase == "RUNNING":
                    self._terminate_pod(pod, now)
            self._record_event(
                "block_migration_completed",
                migration_id=migration.migration_id,
                block=migration.block_id,
                owner=migration.to_cni,
            )
        self.migration_jobs = remaining

    def _start_response_loss_jobs(self, now: float) -> None:
        for index in range(self.cfg.response_loss_jobs):
            node_id = self.nodes[(index + 1) % self.cfg.node_count]
            uid = "loss-pod-%d-%d" % (self.cfg.seed, index)
            pod = self._add_pod(uid, node_id, protected=True)
            self.loss_jobs.append(
                {
                    "uid": uid,
                    "key": pod.key,
                    "cni": pod.cni,
                    "node_id": node_id,
                    "set_id": pod.allocation.alloc_set_id,
                    "next_at_s": self.elapsed() + 1.0,
                    "attempts": 0,
                }
            )
        self._record_event(
            "response_loss_jobs_started",
            count=self.cfg.response_loss_jobs,
        )

    def _process_loss_jobs(self) -> None:
        remaining: List[Dict[str, Any]] = []
        for job in self.loss_jobs:
            if self.elapsed() < job["next_at_s"]:
                remaining.append(job)
                continue
            result = self.cp.allocate(
                pod_uid=job["uid"],
                network="podnet",
                cni=job["cni"],
                node_id=job["node_id"],
                request_id="retry-%s" % job["uid"],
                now=self.clock.now(),
            )
            job["attempts"] += 1
            if result.alloc_set_id != job["set_id"]:
                self.violations.append(
                    "response-loss retry changed allocation: %s -> %s"
                    % (job["set_id"], result.alloc_set_id)
                )
            self._record_event(
                "response_loss_retry_idempotent",
                key=job["key"],
                set_id=result.alloc_set_id,
                idempotent=result.idempotent,
            )
        self.loss_jobs = remaining

    def _process_pending_creations(self) -> None:
        remaining: List[Dict[str, str]] = []
        for job in self.pending_creations:
            try:
                self._create_replacement(job["node_id"])
            except Exception:
                remaining.append(job)
        self.pending_creations = remaining

    def _churn_once(self) -> None:
        candidates = [
            pod
            for pod in self.pods.values()
            if pod.phase == "RUNNING"
            and not pod.protected
            and self.node_online[pod.node_id]
        ]
        if not candidates:
            return
        victim = self.rng.choice(candidates)
        self._terminate_pod(victim)
        online_nodes = [node_id for node_id in self.nodes if self.node_online[node_id]]
        node_id = self.rng.choice(online_nodes)
        try:
            self._create_replacement(node_id)
        except Exception:
            self.pending_creations.append({"node_id": node_id})

    def _process_scheduled_events(self, elapsed: float, now: float, fired: set[str]) -> None:
        cfg = self.cfg
        if elapsed >= cfg.del_failure_at_s and "del-failure" not in fired:
            fired.add("del-failure")
            self._inject_del_failure(now)

        for index, scheduled_at in enumerate(cfg.migration_times):
            marker = "migration-%d" % index
            if elapsed >= scheduled_at and marker not in fired:
                fired.add(marker)
                self._start_migration(index, now)

        if elapsed >= cfg.offline_start_s and "offline-start" not in fired:
            fired.add("offline-start")
            node_id = self.nodes[cfg.offline_node_index % len(self.nodes)]
            self.offline_node = node_id
            self.node_online[node_id] = False
            self.cp.disconnect_node(node_id, now)
            self._record_event("node_long_offline_started", node=node_id, duration_s=cfg.offline_duration_s)

        if elapsed >= cfg.partition_start_s and "partition-start" not in fired:
            fired.add("partition-start")
            self.global_partition = True
            self._record_event("control_plane_partition_started")

        if elapsed >= cfg.response_loss_at_s and "response-loss" not in fired:
            fired.add("response-loss")
            self._start_response_loss_jobs(now)

        offline_end = cfg.offline_start_s + cfg.offline_duration_s
        if elapsed >= offline_end and "offline-recovery" not in fired:
            fired.add("offline-recovery")
            assert self.offline_node is not None
            self.node_online[self.offline_node] = True
            self.recovery_starts[self.offline_node] = elapsed
            self._record_event("node_reconnected_waiting_for_control_plane", node=self.offline_node)
            if not self.global_partition:
                self._send_report(self.offline_node, now)

        partition_end = cfg.partition_start_s + cfg.partition_duration_s
        if elapsed >= partition_end and "partition-end" not in fired:
            fired.add("partition-end")
            self.global_partition = False
            self._record_event("control_plane_partition_healed")
            self._send_all_reports(now)

    def _check_recovery(self, elapsed: float) -> None:
        for node_id, start in self.recovery_starts.items():
            if self.recovery_converged.get(node_id):
                continue
            converged, reasons = self.cp.is_node_converged(node_id, self.clock.now())
            if converged:
                recovery_time = elapsed - start
                self.recovery_times.append(recovery_time)
                self.recovery_converged[node_id] = True
                self._record_event(
                    "node_recovery_converged",
                    node=node_id,
                    recovery_seconds=round(recovery_time, 3),
                )
            elif elapsed - start > self.cfg.convergence_deadline_s and node_id not in self.recovery_timeouts:
                self.recovery_timeouts.add(node_id)
                self.violations.append(
                    "node %s did not converge within %.1fs: %s"
                    % (node_id, self.cfg.convergence_deadline_s, "; ".join(reasons))
                )

    def _utilization_summary(self) -> Dict[str, Any]:
        values = [sample["utilization"] for sample in self.util_samples]
        if not values:
            return {"samples": 0, "min": 0.0, "avg": 0.0, "max_low_duration_s": 0.0}
        max_low_duration = 0.0
        current_low = 0.0
        for value in values:
            if value < 0.80:
                current_low += self.cfg.report_interval_s
                max_low_duration = max(max_low_duration, current_low)
            else:
                current_low = 0.0
        return {
            "samples": len(values),
            "min": min(values),
            "avg": sum(values) / len(values),
            "max_low_duration_s": max_low_duration,
            "low_samples": sum(1 for value in values if value < 0.80),
        }

    def run(self) -> Dict[str, Any]:
        steps = int(self.cfg.duration_s / self.cfg.tick_s)
        report_every = max(1, int(round(self.cfg.report_interval_s / self.cfg.tick_s)))
        churn_every = max(1, int(round(self.cfg.churn_interval_s / self.cfg.tick_s)))
        fired: set[str] = set()

        for step in range(steps):
            now = self.clock.now()
            elapsed = self.elapsed()
            self._process_scheduled_events(elapsed, now, fired)
            self._process_migrations(now)
            self._process_loss_jobs()
            self._process_pending_creations()
            if step > 0 and step % churn_every == 0:
                self._churn_once()
            if step % report_every == 0:
                if not self.global_partition:
                    self._send_all_reports(now)
                self._sample_utilization()
                self._check_invariants()
            self.cp.tick(now, check_invariants=False)
            self._check_recovery(elapsed)
            self.clock.advance(self.cfg.tick_s)

        now = self.clock.now()
        self.global_partition = False
        if self.offline_node is not None:
            self.node_online[self.offline_node] = True
        self._process_migrations(now)
        self._process_loss_jobs()
        self._process_pending_creations()
        self._send_all_reports(now)
        self.cp.tick(now, check_invariants=False)
        self._sample_utilization()
        self._check_invariants()
        self._check_recovery(self.cfg.duration_s)

        utilization = self._utilization_summary()
        memory = self.cp.memory_usage()
        criteria = {
            "zero_invariant_violations": not self.violations,
            "recovery_within_15s": bool(self.recovery_times)
            and all(item <= self.cfg.convergence_deadline_s for item in self.recovery_times),
            "utilization_never_below_80pct": utilization["min"] >= 0.80,
            "no_long_low_utilization": utilization["max_low_duration_s"] <= self.cfg.report_interval_s,
            "no_pending_jobs": not self.loss_jobs
            and not self.pending_creations
            and not self.migration_jobs,
            "state_memory_hard_cap": memory["estimated_bytes"] <= self.limits.max_state_bytes,
            "request_concurrency_hard_cap": memory["inflight_requests"] <= self.limits.max_inflight,
            "no_permanent_del_failure": self.delete_handler.failures >= 2
            and self.cp.metrics.delete_failures > 0,
        }
        return {
            "ok": all(criteria.values()),
            "violations": list(self.violations),
            "criteria": criteria,
            "config": asdict(self.cfg),
            "duration_s": self.cfg.duration_s,
            "utilization": utilization,
            "recovery_times_s": self.recovery_times,
            "events": self.events,
            "metrics": asdict(self.cp.metrics),
            "delete_handler": {
                "attempts": self.delete_handler.attempts,
                "failures": self.delete_handler.failures,
                "successes": self.delete_handler.successes,
            },
            "memory": memory,
            "final_pool": self.cp.pool_utilization(),
            "block_stats": [asdict(stat) for stat in self.cp.all_block_stats()],
        }


def run_chaos(seed: int = 72424, duration_s: float = 120.0, **kwargs: Any) -> Dict[str, Any]:
    config = ChaosConfig(seed=seed, duration_s=duration_s, **kwargs)
    return ChaosHarness(config).run()


def run_concurrent_retry_check(
    seed: int = 1,
    keys: int = 24,
    threads_per_key: int = 8,
) -> Dict[str, Any]:
    control_plane = IPAMControlPlane(
        blocks=default_blocks(),
        limits=IPAMLimits(max_inflight=512),
    )
    total_tasks = keys * threads_per_key
    barrier = threading.Barrier(total_tasks)

    def allocate_same_key(key: str) -> AllocationResult:
        barrier.wait(timeout=10.0)
        return control_plane.allocate(
            pod_uid=key,
            network="podnet",
            cni="calico",
            node_id="concurrent-node",
            request_id="retry-%s-%d" % (key, threading.get_ident()),
        )

    with ThreadPoolExecutor(max_workers=total_tasks) as executor:
        futures = [
            executor.submit(allocate_same_key, "concurrent-%d-%d" % (seed, index))
            for index in range(keys)
            for _ in range(threads_per_key)
        ]
        results = [future.result() for future in futures]

    owners: Dict[str, set[str]] = {}
    addresses: Dict[Tuple[str, str], str] = {}
    for result in results:
        owners.setdefault(result.key, set()).add(result.alloc_set_id)
        for family, address in result.addresses.items():
            address_key = (family, address)
            previous = addresses.get(address_key)
            if previous is not None and previous != result.alloc_set_id:
                raise AssertionError("concurrent duplicate address: %s" % (address_key,))
            addresses[address_key] = result.alloc_set_id

    violations = control_plane.assert_invariants()
    duplicate_keys = {key: sorted(owners_set) for key, owners_set in owners.items() if len(owners_set) != 1}
    return {
        "ok": not violations and not duplicate_keys and len(results) == total_tasks,
        "tasks": total_tasks,
        "keys": keys,
        "threads_per_key": threads_per_key,
        "unique_allocation_sets": len({result.alloc_set_id for result in results}),
        "duplicate_keys": duplicate_keys,
        "violations": violations,
    }
