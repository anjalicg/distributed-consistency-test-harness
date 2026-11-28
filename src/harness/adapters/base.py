from __future__ import annotations

from abc import ABC, abstractmethod
from pydantic import BaseModel

from harness.history import OperationRecord


class NodeStatus(BaseModel):
    node_name: str
    endpoint: str
    is_leader: bool
    raft_term: int | None = None
    revision: int | None = None
    healthy: bool = True
    error: str | None = None


class DistributedStoreAdapter(ABC):
    @abstractmethod
    async def put(self, key: str, value: str, node_name: str | None = None) -> OperationRecord:
        """Write a key-value pair and log the operation result."""

    @abstractmethod
    async def get(
        self,
        key: str,
        node_name: str | None = None,
        serializable: bool = False,
    ) -> OperationRecord:
        """Read a key (linearizable by default, or serializable/stale if True)."""

    @abstractmethod
    async def cluster_status(self) -> list[NodeStatus]:
        """Return health, leader, term, and revision info for all cluster nodes."""

    @abstractmethod
    async def get_leader(self) -> str | None:
        """Return the node_name of the current leader, or None if no leader exists."""

    @abstractmethod
    async def close(self) -> None:
        """Clean up underlying HTTP/network clients."""