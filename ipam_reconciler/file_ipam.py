"""File-backed IPAM store for real multi-process allocation checks.

The in-memory control plane is useful for deterministic chaos, but production
multi-process safety also needs an OS-level serialization boundary.  This
module uses ``fcntl.flock`` around a read-modify-write JSON transaction and
atomic ``os.replace`` publication.  Worker processes can therefore allocate
the same business key concurrently without creating duplicate addresses.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import multiprocessing
import os
import shutil
import tempfile
import time
from contextlib import contextmanager
from dataclasses import asdict
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from .ipam_core import AddressBlock, PoolExhausted, StateCapacity, business_key, default_blocks


class FileIPAM:
    def __init__(self, state_path: str | os.PathLike[str]):
        self.path = Path(state_path)
        self.lock_path = Path(str(self.path) + ".lock")
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def initialize(self) -> None:
        with self._transaction() as state:
            state.setdefault("version", 1)
            state.setdefault("next_set_id", 1)
            state.setdefault("blocks", [asdict(block) for block in default_blocks()])
            state.setdefault("sets", {})
            state.setdefault("keys", {})
            state.setdefault("addresses", {})

    def load_state(self) -> Dict[str, Any]:
        if not self.path.exists():
            return self._default_state()
        with self.path.open("r", encoding="utf-8") as handle:
            return json.load(handle)

    @staticmethod
    def _default_state() -> Dict[str, Any]:
        return {
            "version": 1,
            "next_set_id": 1,
            "blocks": [asdict(block) for block in default_blocks()],
            "sets": {},
            "keys": {},
            "addresses": {},
        }

    @contextmanager
    def _transaction(self):
        lock_fd = os.open(str(self.lock_path), os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX)
            state = self.load_state()
            yield state
            self._write_atomic(state)
        finally:
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
            finally:
                os.close(lock_fd)

    def _write_atomic(self, state: Dict[str, Any]) -> None:
        temporary = self.path.with_name(
            ".%s.%d.tmp" % (self.path.name, os.getpid())
        )
        with temporary.open("w", encoding="utf-8") as handle:
            json.dump(state, handle, ensure_ascii=False, sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(str(temporary), str(self.path))
        directory_fd = os.open(str(self.path.parent), os.O_RDONLY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)

    def allocate(
        self,
        pod_uid: str,
        network: str = "podnet",
        cni: str = "calico",
        families: Tuple[str, ...] = ("ipv4", "ipv6"),
        key: Optional[str] = None,
    ) -> Tuple[Dict[str, Any], bool]:
        idempotency_key = key or business_key(pod_uid, network, cni)
        with self._transaction() as state:
            existing_id = state["keys"].get(idempotency_key)
            if existing_id is not None:
                return dict(state["sets"][existing_id]), True
            if len(state["sets"]) >= 10_000:
                raise StateCapacity("file IPAM set cap reached")

            addresses: Dict[str, str] = {}
            for family in families:
                addresses[family] = self._choose_address(state, family, cni)

            set_id = "fs-%08d" % state["next_set_id"]
            state["next_set_id"] += 1
            record = {
                "set_id": set_id,
                "key": idempotency_key,
                "pod_uid": pod_uid,
                "network": network,
                "cni": cni,
                "addresses": addresses,
                "created_at": time.time(),
            }
            state["sets"][set_id] = record
            state["keys"][idempotency_key] = set_id
            for family, address in addresses.items():
                state["addresses"]["%s:%s" % (family, address)] = set_id
            return dict(record), False

    @staticmethod
    def _choose_address(state: Dict[str, Any], family: str, cni: str) -> str:
        for block in state["blocks"]:
            if block["family"] != family or block["cni"] != cni:
                continue
            for address in block["addresses"]:
                address_key = "%s:%s" % (family, address)
                if address_key not in state["addresses"]:
                    return address
        raise PoolExhausted("no file-store address for %s/%s" % (family, cni))

    def verify(self) -> Dict[str, Any]:
        state = self.load_state()
        violations: List[str] = []
        for set_id, record in state["sets"].items():
            if state["keys"].get(record["key"]) != set_id:
                violations.append("business key index mismatch for %s" % set_id)
            for family, address in record["addresses"].items():
                address_key = "%s:%s" % (family, address)
                owner = state["addresses"].get(address_key)
                if owner != set_id:
                    violations.append(
                        "address %s owner=%s expected=%s" % (address_key, owner, set_id)
                    )
        return {
            "ok": not violations,
            "violations": violations,
            "allocations": len(state["sets"]),
            "addresses": len(state["addresses"]),
        }


def _mp_worker(payload: Tuple[str, int, int]) -> Dict[str, Any]:
    state_path, worker_index, per_process = payload
    ipam = FileIPAM(state_path)
    shared_results = [
        ipam.allocate(
            "shared-retry-pod",
            key="shared-retry-key",
            cni="calico",
        )
        for _ in range(3)
    ]
    shared = shared_results[0][0]
    unique: List[Dict[str, Any]] = []
    for index in range(per_process):
        record, _ = ipam.allocate(
            "mp-pod-%d-%d" % (worker_index, index),
            key="mp-key-%d-%d" % (worker_index, index),
            cni="calico",
        )
        unique.append(record)
    return {"shared": shared, "shared_calls": len(shared_results), "unique": unique}


def run_multiprocess_check(
    processes: int = 8,
    per_process: int = 8,
    state_path: Optional[str] = None,
) -> Dict[str, Any]:
    temporary_directory: Optional[tempfile.TemporaryDirectory[str]] = None
    if state_path is None:
        temporary_directory = tempfile.TemporaryDirectory(prefix="ipam-mp-")
        state_path = os.path.join(temporary_directory.name, "ipam-state.json")
    assert state_path is not None
    FileIPAM(state_path).initialize()

    context = multiprocessing.get_context("fork")
    with context.Pool(processes=processes) as pool:
        rows = pool.map(
            _mp_worker,
            [(state_path, index, per_process) for index in range(processes)],
        )

    ipam = FileIPAM(state_path)
    verification = ipam.verify()
    shared_set_ids = {row["shared"]["set_id"] for row in rows}
    shared_address_sets = {
        tuple(sorted(row["shared"]["addresses"].items())) for row in rows
    }
    unique_count = sum(len(row["unique"]) for row in rows)
    expected_sets = 1 + processes * per_process
    actual_sets = verification["allocations"]
    violations = list(verification["violations"])
    if len(shared_set_ids) != 1:
        violations.append("concurrent shared retries created %d sets" % len(shared_set_ids))
    if len(shared_address_sets) != 1:
        violations.append("concurrent shared retries returned different addresses")
    if actual_sets != expected_sets:
        violations.append("expected %d sets, found %d" % (expected_sets, actual_sets))

    report = {
        "ok": not violations,
        "processes": processes,
        "shared_retry_calls": processes * 3,
        "unique_allocations": unique_count,
        "expected_sets": expected_sets,
        "actual_sets": actual_sets,
        "shared_set_id": next(iter(shared_set_ids), None),
        "violations": violations,
    }
    if temporary_directory is not None:
        temporary_directory.cleanup()
    return report


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="Multi-process file-backed IPAM helper")
    parser.add_argument("--state", required=True, help="JSON state file path")
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("init", help="initialize state and default blocks")
    allocate_parser = subparsers.add_parser("allocate", help="allocate dual-stack addresses")
    allocate_parser.add_argument("--pod", required=True)
    allocate_parser.add_argument("--network", default="podnet")
    allocate_parser.add_argument("--cni", default="calico")
    allocate_parser.add_argument("--key")
    allocate_parser.add_argument("--families", default="ipv4,ipv6")
    verify_parser = subparsers.add_parser("verify", help="verify address ownership")

    args = parser.parse_args(argv)
    ipam = FileIPAM(args.state)
    if args.command == "init":
        ipam.initialize()
        print(json.dumps({"ok": True, "state": args.state}, ensure_ascii=False))
        return 0
    if args.command == "verify":
        print(json.dumps(ipam.verify(), ensure_ascii=False, indent=2))
        return 0 if ipam.verify()["ok"] else 1

    families = tuple(item.strip() for item in args.families.split(",") if item.strip())
    record, idempotent = ipam.allocate(
        pod_uid=args.pod,
        network=args.network,
        cni=args.cni,
        families=families,
        key=args.key,
    )
    print(json.dumps({"idempotent": idempotent, "allocation": record}, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
