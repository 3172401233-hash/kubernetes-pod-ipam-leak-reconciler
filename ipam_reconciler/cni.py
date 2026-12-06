"""CNI client boundary.

The real product would shell out to a CNI plugin (CNI DEL command). This
project only ships a simulated client so the whole reconciliation flow can be
demonstrated and unit-tested without touching a node, container runtime or
network namespace.
"""
import abc
from typing import Set

from .models import Allocation


class CniDeleteError(Exception):
    """Raised when a simulated or real CNI DEL cannot complete."""


class CniClient(abc.ABC):
    """Minimal interface required by the reconciler."""

    @abc.abstractmethod
    def delete(self, allocation: Allocation) -> None:
        """Send CNI DEL for one allocation.

        Implementations raise :class:`CniDeleteError` on failure; the
        reconciler treats that as "keep the reference and retry later".
        """


class SimulatedCniClient(CniClient):
    """Deterministic in-memory CNI DEL used by the demo and unit tests.

    Allocation ids passed to :meth:`fail_for` always fail until removed from
    the failure set, which models a transient plugin/network timeout.
    """

    def __init__(self, failing_alloc_ids: Set[str] = None):
        self._failing = set(failing_alloc_ids or set())
        self.deleted: list = []
        self.attempts: list = []

    def fail_for(self, alloc_id: str) -> None:
        self._failing.add(alloc_id)

    def recover(self, alloc_id: str) -> None:
        self._failing.discard(alloc_id)

    def delete(self, allocation: Allocation) -> None:
        self.attempts.append(allocation.alloc_id)
        if allocation.alloc_id in self._failing:
            raise CniDeleteError(
                "simulated CNI DEL timeout for %s (%s)"
                % (allocation.alloc_id, allocation.ip)
            )
        self.deleted.append(allocation.alloc_id)
