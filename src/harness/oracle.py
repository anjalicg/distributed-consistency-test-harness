from __future__ import annotations

import asyncio
import time

from harness.adapters.base import DistributedStoreAdapter
from harness.history import HistoryLogger


class ConsistencyViolation(AssertionError):
    """Raised when the SUT violates a safety or liveness invariant."""


class InvariantOracle:
    def __init__(
        self,
        adapter: DistributedStoreAdapter,
        history: HistoryLogger,
    ) -> None:
        self.adapter = adapter
        self.history = history

    async def assert_convergence_sla(
        self,
        timeout_s: float = 10.0,
        poll_interval_s: float = 0.5,
    ) -> None:
        """All nodes must become healthy, agree on 1 leader, and share term & revision within SLA."""
        deadline = time.monotonic() + timeout_s
        last_statuses = []

        while time.monotonic() < deadline:
            statuses = await self.adapter.cluster_status()
            last_statuses = statuses

            all_healthy = all(s.healthy for s in statuses)
            leaders = [s.node_name for s in statuses if s.is_leader]
            terms = {s.raft_term for s in statuses if s.raft_term is not None}
            revisions = {s.revision for s in statuses if s.revision is not None}

            if all_healthy and len(leaders) == 1 and len(terms) == 1 and len(revisions) == 1:
                return

            await asyncio.sleep(poll_interval_s)

        summary = "\n".join(
            f"  {s.node_name}: healthy={s.healthy}, leader={s.is_leader}, "
            f"term={s.raft_term}, rev={s.revision}, err={s.error}"
            for s in last_statuses
        )
        raise ConsistencyViolation(
            f"Cluster failed to converge within {timeout_s}s SLA:\n{summary}"
        )

    async def assert_no_lost_writes(self) -> None:
        """Every acknowledged (status='OK') PUT must be durably present after healing."""
        records = self.history.load()
        expected: dict[str, tuple[int, str]] = {}

        for rec in records:
            if rec.op_type == "PUT" and rec.status == "OK" and rec.value is not None:
                rev = rec.revision or 0
                prev = expected.get(rec.key)
                if prev is None or rev >= prev[0]:
                    expected[rec.key] = (rev, rec.value)

        if not expected:
            raise ConsistencyViolation("No successful PUT operations were recorded to verify.")

        missing_or_mismatched: list[str] = []
        for key, (expected_rev, expected_val) in expected.items():
            res = await self.adapter.get(key, serializable=False)
            if res.status != "OK":
                missing_or_mismatched.append(
                    f"{key}: verification GET failed ({res.status}: {res.error})"
                )
            elif res.value != expected_val:
                missing_or_mismatched.append(
                    f"{key}: expected '{expected_val}' (rev {expected_rev}), "
                    f"got '{res.value}' (rev {res.revision})"
                )

        if missing_or_mismatched:
            details = "\n".join(f"  - {item}" for item in missing_or_mismatched[:10])
            raise ConsistencyViolation(
                f"Lost or corrupted writes detected ({len(missing_or_mismatched)} keys):\n{details}"
            )

    def assert_monotonic_revisions(self) -> None:
        """If op A completed strictly before op B started, op B's revision must be >= op A's."""
        records = [
            r for r in self.history.load()
            if r.status == "OK" and r.revision is not None
        ]
        if not records:
            raise ConsistencyViolation("No successful operations with revisions found in history.")

        # Sort by start_ts; compare each op against all ops that finished strictly before it began
        completed_by_end = sorted(records, key=lambda r: r.end_ts)
        max_completed_rev = -1
        max_completed_op = None
        end_idx = 0

        for curr in sorted(records, key=lambda r: r.start_ts):
            while end_idx < len(completed_by_end) and completed_by_end[end_idx].end_ts < curr.start_ts:
                prev = completed_by_end[end_idx]
                if prev.revision is not None and prev.revision > max_completed_rev:
                    max_completed_rev = prev.revision
                    max_completed_op = prev
                end_idx += 1

            if max_completed_op is not None and curr.revision is not None:
                if curr.revision < max_completed_rev:
                    raise ConsistencyViolation(
                        f"Non-monotonic revision detected (stale read / time travel)!\n"
                        f"  Prior op #{max_completed_op.op_id} ({max_completed_op.op_type} "
                        f"on {max_completed_op.target_node}) finished at {max_completed_op.end_ts:.3f} "
                        f"with rev={max_completed_rev}.\n"
                        f"  Later op #{curr.op_id} ({curr.op_type} on {curr.target_node}, "
                        f"serializable={curr.serializable}) started at {curr.start_ts:.3f} "
                        f"and returned rev={curr.revision}."
                    )