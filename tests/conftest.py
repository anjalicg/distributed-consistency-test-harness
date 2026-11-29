from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

import docker
import pytest
import pytest_asyncio

from harness.adapters.etcd import EtcdAdapter
from harness.faults import DEFAULT_NODE_IPS, FaultController, FaultLogger
from harness.history import HistoryLogger
from harness.oracle import InvariantOracle

HISTORY_PATH = Path("artifacts/history.jsonl")
FAULTS_PATH = Path("artifacts/faults.jsonl")


@pytest.fixture
def history_logger() -> HistoryLogger:
    logger = HistoryLogger(HISTORY_PATH)
    logger.reset()
    return logger


@pytest.fixture
def fault_logger() -> FaultLogger:
    logger = FaultLogger(FAULTS_PATH)
    logger.reset()
    return logger


@pytest.fixture
def fault_controller(fault_logger: FaultLogger) -> FaultController:
    controller = FaultController(logger=fault_logger)
    yield controller
    controller.heal_all()


@pytest_asyncio.fixture
async def adapter(history_logger: HistoryLogger) -> EtcdAdapter:
    client = EtcdAdapter(history=history_logger)
    yield client
    await client.close()


@pytest.fixture
def oracle(adapter: EtcdAdapter, history_logger: HistoryLogger) -> InvariantOracle:
    return InvariantOracle(adapter=adapter, history=history_logger)


def _write_triage_report(
    test_name: str,
    failure_text: str,
    since_ts: float | None = None,
) -> Path:
    report_path = Path("artifacts") / f"triage_{test_name}.md"
    report_path.parent.mkdir(parents=True, exist_ok=True)

    faults = FaultLogger(FAULTS_PATH).load()
    history = HistoryLogger(HISTORY_PATH).load()

    lines = [
        f"# Failure Triage Report: `{test_name}`",
        f"**Generated (UTC):** {datetime.now(timezone.utc).isoformat()}",
        "",
        "## 1. Invariant / Assertion Failure",
        "```text",
        failure_text.strip(),
        "```",
        "",
        "## 2. Fault Injection Timeline",
    ]
    if faults:
        for f in faults:
            lines.append(
                f"- `{f.timestamp:.3f}` **{f.action}** `{f.fault_type}` "
                f"on `{f.targets}` — {f.details}"
            )
    else:
        lines.append("- No faults recorded.")

    ok_count = sum(1 for r in history if r.status == "OK")
    timeout_count = sum(1 for r in history if r.status == "TIMEOUT")
    err_count = sum(1 for r in history if r.status == "ERROR")

    lines.extend([
        "",
        "## 3. Operation History Summary",
        f"- **Total:** {len(history)} | **OK:** {ok_count} | **TIMEOUT:** {timeout_count} | **ERROR:** {err_count}",
        "",
        "### Last 15 Operations",
        "```json",
        *[r.model_dump_json() for r in history[-15:]],
        "```",
        "",
        "## 4. Container Logs (During Test Window)",
    ])

    try:
        client = docker.from_env()
        log_kwargs: dict[str, int] = {"tail": 30}
        if since_ts is not None:
            # Subtract 1s buffer to avoid missing logs due to integer timestamp truncation
            log_kwargs["since"] = int(since_ts) - 1

        for node in DEFAULT_NODE_IPS:
            container = client.containers.get(node)
            tail = container.logs(**log_kwargs).decode("utf-8", errors="replace").strip()
            if tail:
                lines.extend([f"### `{node}`", "```text", tail, "```", ""])
            else:
                lines.extend([f"### `{node}`", "_No container logs emitted during this test._", ""])
    except Exception as exc:
        lines.append(f"_Could not collect Docker logs: {exc}_")

    report_path.write_text("\n".join(lines), encoding="utf-8")
    return report_path


@pytest.hookimpl(tryfirst=True, hookwrapper=True)
def pytest_runtest_makereport(item: pytest.Item, call: pytest.CallInfo[None]):
    outcome = yield
    rep = outcome.get_result()
    if rep.when == "call" and rep.failed:
        report_path = _write_triage_report(
            item.name,
            rep.longreprtext,
            since_ts=call.start,
        )
        print(f"\n[TRIAGE] Failure bundle written to {report_path}")