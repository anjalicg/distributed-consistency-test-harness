from __future__ import annotations

import asyncio
import pytest

from harness.adapters.etcd import EtcdAdapter
from harness.faults import FaultController
from harness.oracle import InvariantOracle
from harness.workload import WorkloadDriver


@pytest.mark.asyncio
async def test_leader_isolation(
    adapter: EtcdAdapter,
    fault_controller: FaultController,
    oracle: InvariantOracle,
) -> None:
    """Isolating the leader triggers failover with zero lost writes and monotonic revisions."""
    await oracle.assert_convergence_sla(timeout_s=10.0)
    leader = await adapter.get_leader()
    assert leader is not None, "Expected an active leader before fault injection"

    driver = WorkloadDriver(adapter, key_prefix="leader-iso")
    async with driver.running():
        await asyncio.sleep(2)
        with fault_controller.isolate_node(leader):
            await asyncio.sleep(5)
        await asyncio.sleep(3)

    await oracle.assert_convergence_sla(timeout_s=10.0)
    await oracle.assert_no_lost_writes()
    oracle.assert_monotonic_revisions()


@pytest.mark.asyncio
async def test_asymmetric_partition(
    adapter: EtcdAdapter,
    fault_controller: FaultController,
    oracle: InvariantOracle,
) -> None:
    """Blocking traffic between 2 nodes while both reach the 3rd preserves consistency."""
    await oracle.assert_convergence_sla(timeout_s=10.0)
    leader = await adapter.get_leader()
    assert leader is not None
    follower = next(n for n in adapter.nodes if n != leader)

    driver = WorkloadDriver(adapter, key_prefix="asym-part")
    async with driver.running():
        await asyncio.sleep(2)
        with fault_controller.asymmetric_partition(leader, follower):
            await asyncio.sleep(5)
        await asyncio.sleep(3)

    await oracle.assert_convergence_sla(timeout_s=10.0)
    await oracle.assert_no_lost_writes()
    oracle.assert_monotonic_revisions()


@pytest.mark.asyncio
async def test_packet_loss_and_jitter(
    adapter: EtcdAdapter,
    fault_controller: FaultController,
    oracle: InvariantOracle,
) -> None:
    """30% packet loss + 150ms jitter across the cluster preserves strong consistency."""
    await oracle.assert_convergence_sla(timeout_s=10.0)

    driver = WorkloadDriver(adapter, key_prefix="pkt-loss")
    async with driver.running():
        await asyncio.sleep(2)
        with fault_controller.packet_loss(loss_pct=30, delay_ms=150, jitter_ms=50):
            await asyncio.sleep(6)
        await asyncio.sleep(3)

    await oracle.assert_convergence_sla(timeout_s=10.0)
    await oracle.assert_no_lost_writes()
    oracle.assert_monotonic_revisions()