from __future__ import annotations

import time
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator, Literal

import docker
from pydantic import BaseModel

DEFAULT_NODE_IPS: dict[str, str] = {
    "etcd1": "172.28.0.11",
    "etcd2": "172.28.0.12",
    "etcd3": "172.28.0.13",
}


class FaultEvent(BaseModel):
    timestamp: float
    action: Literal["INJECT", "HEAL"]
    fault_type: str
    targets: list[str]
    details: str


class FaultLogger:
    def __init__(self, path: str | Path = "artifacts/faults.jsonl") -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def reset(self) -> None:
        if self.path.exists():
            self.path.unlink()

    def record(self, event: FaultEvent) -> None:
        with self.path.open("a", encoding="utf-8") as f:
            f.write(event.model_dump_json() + "\n")

    def load(self) -> list[FaultEvent]:
        if not self.path.exists():
            return []
        with self.path.open("r", encoding="utf-8") as f:
            return [FaultEvent.model_validate_json(line) for line in f if line.strip()]


class FaultController:
    def __init__(
        self,
        node_ips: dict[str, str] | None = None,
        logger: FaultLogger | None = None,
    ) -> None:
        self.node_ips = node_ips or DEFAULT_NODE_IPS
        self.logger = logger or FaultLogger()
        self._docker = docker.from_env()

    def _exec(self, container_name: str, cmd: str, check: bool = True) -> str:
        container = self._docker.containers.get(container_name)
        exit_code, output = container.exec_run(["sh", "-c", cmd])
        decoded = output.decode("utf-8", errors="replace").strip()
        if check and exit_code != 0:
            raise RuntimeError(f"[{container_name}] command failed ({exit_code}): {cmd}\n{decoded}")
        return decoded

    def _block_peer(self, container_name: str, peer_ip: str) -> None:
        self._exec(container_name, f"iptables -A INPUT -s {peer_ip} -j DROP")
        self._exec(container_name, f"iptables -A OUTPUT -d {peer_ip} -j DROP")

    def _flush_iptables(self, container_name: str) -> None:
        self._exec(container_name, "iptables -F INPUT && iptables -F OUTPUT")

    def _clear_tc(self, container_name: str) -> None:
        # Ignore non-zero exit if no qdisc is currently attached
        self._exec(container_name, "tc qdisc del dev eth0 root", check=False)

    def heal_all(self) -> None:
        """Emergency cleanup: remove all iptables and tc rules across all nodes."""
        for node in self.node_ips:
            self._flush_iptables(node)
            self._clear_tc(node)
        self.logger.record(
            FaultEvent(
                timestamp=time.time(),
                action="HEAL",
                fault_type="heal_all",
                targets=list(self.node_ips.keys()),
                details="Flushed iptables and cleared tc netem rules on all nodes",
            )
        )

    @contextmanager
    def isolate_node(self, target_node: str) -> Iterator[None]:
        """Cut off target_node from all other peer nodes in the cluster."""
        peer_ips = [ip for name, ip in self.node_ips.items() if name != target_node]
        try:
            for ip in peer_ips:
                self._block_peer(target_node, ip)
            self.logger.record(
                FaultEvent(
                    timestamp=time.time(),
                    action="INJECT",
                    fault_type="isolate_node",
                    targets=[target_node],
                    details=f"Dropped peer traffic to/from {peer_ips}",
                )
            )
            yield
        finally:
            self._flush_iptables(target_node)
            self.logger.record(
                FaultEvent(
                    timestamp=time.time(),
                    action="HEAL",
                    fault_type="isolate_node",
                    targets=[target_node],
                    details="Flushed iptables rules",
                )
            )

    @contextmanager
    def asymmetric_partition(self, node_a: str, node_b: str) -> Iterator[None]:
        """Block traffic strictly between node_a and node_b while both can still reach node_c."""
        ip_a = self.node_ips[node_a]
        ip_b = self.node_ips[node_b]
        try:
            self._block_peer(node_a, ip_b)
            self._block_peer(node_b, ip_a)
            self.logger.record(
                FaultEvent(
                    timestamp=time.time(),
                    action="INJECT",
                    fault_type="asymmetric_partition",
                    targets=[node_a, node_b],
                    details=f"Blocked traffic between {node_a} ({ip_a}) and {node_b} ({ip_b})",
                )
            )
            yield
        finally:
            self._flush_iptables(node_a)
            self._flush_iptables(node_b)
            self.logger.record(
                FaultEvent(
                    timestamp=time.time(),
                    action="HEAL",
                    fault_type="asymmetric_partition",
                    targets=[node_a, node_b],
                    details="Flushed iptables rules",
                )
            )

    @contextmanager
    def packet_loss(
        self,
        nodes: list[str] | None = None,
        loss_pct: int = 30,
        delay_ms: int = 200,
        jitter_ms: int = 50,
    ) -> Iterator[None]:
        """Inject packet loss and latency jitter using Linux tc netem."""
        targets = nodes or list(self.node_ips.keys())
        cmd = f"tc qdisc replace dev eth0 root netem loss {loss_pct}% delay {delay_ms}ms {jitter_ms}ms"
        try:
            for node in targets:
                self._exec(node, cmd)
            self.logger.record(
                FaultEvent(
                    timestamp=time.time(),
                    action="INJECT",
                    fault_type="packet_loss",
                    targets=targets,
                    details=f"loss={loss_pct}%, delay={delay_ms}ms +/- {jitter_ms}ms",
                )
            )
            yield
        finally:
            for node in targets:
                self._clear_tc(node)
            self.logger.record(
                FaultEvent(
                    timestamp=time.time(),
                    action="HEAL",
                    fault_type="packet_loss",
                    targets=targets,
                    details="Cleared tc netem qdisc",
                )
            )