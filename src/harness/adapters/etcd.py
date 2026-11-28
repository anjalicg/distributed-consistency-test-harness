from __future__ import annotations

import base64
import itertools
import time
import httpx

from harness.adapters.base import DistributedStoreAdapter, NodeStatus
from harness.history import HistoryLogger, OperationRecord

DEFAULT_NODES: dict[str, str] = {
    "etcd1": "http://127.0.0.1:2379",
    "etcd2": "http://127.0.0.1:22379",
    "etcd3": "http://127.0.0.1:32379",
}


def _b64_encode(text: str) -> str:
    return base64.b64encode(text.encode("utf-8")).decode("ascii")


def _b64_decode(encoded: str) -> str:
    return base64.b64decode(encoded.encode("ascii")).decode("utf-8")


class EtcdAdapter(DistributedStoreAdapter):
    def __init__(
        self,
        nodes: dict[str, str] | None = None,
        history: HistoryLogger | None = None,
        timeout_s: float = 2.0,
    ) -> None:
        self.nodes = nodes or DEFAULT_NODES
        self.history = history or HistoryLogger()
        self._node_cycle = itertools.cycle(self.nodes.keys())
        self._client = httpx.AsyncClient(timeout=timeout_s)

    def _pick_node(self, node_name: str | None) -> tuple[str, str]:
        name = node_name or next(self._node_cycle)
        return name, self.nodes[name]

    async def put(self, key: str, value: str, node_name: str | None = None) -> OperationRecord:
        target, base_url = self._pick_node(node_name)
        op_id = self.history.next_op_id()
        start_ts = time.time()

        try:
            resp = await self._client.post(
                f"{base_url}/v3/kv/put",
                json={"key": _b64_encode(key), "value": _b64_encode(value)},
            )
            end_ts = time.time()
            resp.raise_for_status()
            data = resp.json()
            revision = int(data["header"]["revision"])
            rec = OperationRecord(
                op_id=op_id,
                start_ts=start_ts,
                end_ts=end_ts,
                op_type="PUT",
                key=key,
                value=value,
                revision=revision,
                status="OK",
                target_node=target,
            )
        except httpx.TimeoutException as exc:
            rec = OperationRecord(
                op_id=op_id,
                start_ts=start_ts,
                end_ts=time.time(),
                op_type="PUT",
                key=key,
                value=value,
                status="TIMEOUT",
                target_node=target,
                error=str(exc),
            )
        except Exception as exc:
            rec = OperationRecord(
                op_id=op_id,
                start_ts=start_ts,
                end_ts=time.time(),
                op_type="PUT",
                key=key,
                value=value,
                status="ERROR",
                target_node=target,
                error=str(exc),
            )

        self.history.record(rec)
        return rec

    async def get(
        self,
        key: str,
        node_name: str | None = None,
        serializable: bool = False,
    ) -> OperationRecord:
        target, base_url = self._pick_node(node_name)
        op_id = self.history.next_op_id()
        start_ts = time.time()

        try:
            resp = await self._client.post(
                f"{base_url}/v3/kv/range",
                json={"key": _b64_encode(key), "serializable": serializable},
            )
            end_ts = time.time()
            resp.raise_for_status()
            data = resp.json()
            revision = int(data["header"]["revision"])
            kvs = data.get("kvs", [])
            val = _b64_decode(kvs[0]["value"]) if kvs else None
            rec = OperationRecord(
                op_id=op_id,
                start_ts=start_ts,
                end_ts=end_ts,
                op_type="GET",
                key=key,
                value=val,
                revision=revision,
                status="OK",
                target_node=target,
                serializable=serializable,
            )
        except httpx.TimeoutException as exc:
            rec = OperationRecord(
                op_id=op_id,
                start_ts=start_ts,
                end_ts=time.time(),
                op_type="GET",
                key=key,
                status="TIMEOUT",
                target_node=target,
                serializable=serializable,
                error=str(exc),
            )
        except Exception as exc:
            rec = OperationRecord(
                op_id=op_id,
                start_ts=start_ts,
                end_ts=time.time(),
                op_type="GET",
                key=key,
                status="ERROR",
                target_node=target,
                serializable=serializable,
                error=str(exc),
            )

        self.history.record(rec)
        return rec

    async def cluster_status(self) -> list[NodeStatus]:
        statuses: list[NodeStatus] = []
        for name, base_url in self.nodes.items():
            try:
                resp = await self._client.post(f"{base_url}/v3/maintenance/status", json={})
                resp.raise_for_status()
                data = resp.json()
                header = data.get("header", {})
                member_id = header.get("member_id")
                leader_id = data.get("leader")
                statuses.append(
                    NodeStatus(
                        node_name=name,
                        endpoint=base_url,
                        is_leader=bool(member_id and member_id == leader_id),
                        raft_term=int(data["raftTerm"]) if "raftTerm" in data else None,
                        revision=int(header["revision"]) if "revision" in header else None,
                        healthy=True,
                    )
                )
            except Exception as exc:
                statuses.append(
                    NodeStatus(
                        node_name=name,
                        endpoint=base_url,
                        is_leader=False,
                        healthy=False,
                        error=str(exc),
                    )
                )
        return statuses

    async def get_leader(self) -> str | None:
        for status in await self.cluster_status():
            if status.healthy and status.is_leader:
                return status.node_name
        return None

    async def close(self) -> None:
        await self._client.aclose()