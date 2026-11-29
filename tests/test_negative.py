from __future__ import annotations

import asyncio
import pytest

from harness.adapters.etcd import EtcdAdapter
from harness.faults import FaultController
from harness.oracle import ConsistencyViolation, InvariantOracle


async def _trigger_stale_read(
    adapter: EtcdAdapter,
    fault_controller: FaultController,
    oracle: InvariantOracle,
) -> None:
    """Isolate a follower, advance writes on the majority, then issue a stale read to the follower."""
    await oracle.assert_convergence_sla(timeout_s=10.0)
    leader = await adapter.get_leader()
    assert leader is not None
    follower = next(n for n in adapter.nodes if n != leader)

    # 1. Write initial value so all nodes have rev N
    init_put = await adapter.put("neg/key", "v1", node_name=leader)
    assert init_put.status == "OK"

    # 2. Isolate the follower from its peers
    with fault_controller.isolate_node(follower):
        # 3. Advance the majority side to rev N+1, N+2
        p2 = await adapter.put("neg/key", "v2", node_name=leader)
        p3 = await adapter.put("neg/key", "v3", node_name=leader)
        assert p2.status == "OK" and p3.status == "OK"

        # Wait briefly so timestamps are strictly ordered (p3.end_ts < stale_get.start_ts)
        await asyncio.sleep(0.1)

        # 4. Issue a non-linearizable (serializable=True) read directly to the isolated follower
        stale_get = await adapter.get("neg/key", node_name=follower, serializable=True)
        assert stale_get.status == "OK"

    # 5. Oracle must catch the backward revision jump (time travel)
    oracle.assert_monotonic_revisions()


@pytest.mark.asyncio
async def test_oracle_catches_stale_read(
    adapter: EtcdAdapter,
    fault_controller: FaultController,
    oracle: InvariantOracle,
) -> None:
    """Negative verification ('testing the tester'): proves the oracle catches a real stale read."""
    with pytest.raises(ConsistencyViolation, match="Non-monotonic revision detected"):
        await _trigger_stale_read(adapter, fault_controller, oracle)


@pytest.mark.asyncio
async def test_demo_stale_read_failure(
    adapter: EtcdAdapter,
    fault_controller: FaultController,
    oracle: InvariantOracle,
) -> None:
    """Intentional failure demo: triggers the automated Markdown triage report in artifacts/."""
    await _trigger_stale_read(adapter, fault_controller, oracle)