from __future__ import annotations

from pathlib import Path
from typing import Literal
from pydantic import BaseModel


class OperationRecord(BaseModel):
    op_id: int
    start_ts: float
    end_ts: float
    op_type: Literal["PUT", "GET"]
    key: str
    value: str | None = None
    revision: int | None = None
    status: Literal["OK", "TIMEOUT", "ERROR"]
    target_node: str
    serializable: bool = False
    error: str | None = None


class HistoryLogger:
    def __init__(self, path: str | Path = "artifacts/history.jsonl") -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._op_counter = 0

    def next_op_id(self) -> int:
        self._op_counter += 1
        return self._op_counter

    def reset(self) -> None:
        self._op_counter = 0
        if self.path.exists():
            self.path.unlink()

    def record(self, entry: OperationRecord) -> None:
        with self.path.open("a", encoding="utf-8") as f:
            f.write(entry.model_dump_json() + "\n")

    def load(self) -> list[OperationRecord]:
        if not self.path.exists():
            return []
        with self.path.open("r", encoding="utf-8") as f:
            return [OperationRecord.model_validate_json(line) for line in f if line.strip()]