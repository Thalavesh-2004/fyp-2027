"""Append-only, idempotent result sink.

``foreachBatch`` in Spark is at-least-once: a batch can be delivered again
after a failure. The sink therefore commits each ``batch_id`` at most once and
ignores replays. Rows go to an append-only JSONL file and to ``committed_outputs``
in SQLite.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Dict, List, Mapping, Set

from core.partials import FIELDS, SensorPartial


class IdempotentSink:
    def __init__(self, path: Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text("", encoding="utf-8")
        self._committed: Set[int] = set()

    def commit(self, run_id: str, batch_id: int, partials: Mapping[str, SensorPartial],
               verified: Mapping[str, int], recovered: Mapping[str, int]) -> List[Dict]:
        """Commit a batch once. Returns the DB rows, or ``[]`` for a replayed batch."""
        if batch_id in self._committed:
            return []
        self._committed.add(batch_id)
        rows = []
        for sensor_id in sorted(partials):
            row = {"run_id": run_id, "batch_id": batch_id, "sensor_id": sensor_id}
            p = partials[sensor_id]
            for f in FIELDS:
                row[f] = getattr(p, f)
            row["partitions_verified"] = int(verified.get(sensor_id, 0))
            row["partitions_recovered"] = int(recovered.get(sensor_id, 0))
            rows.append(row)
        with self.path.open("a", encoding="utf-8") as f:
            f.write(json.dumps({"batch_id": batch_id, "rows": rows}, separators=(",", ":")) + "\n")
        return rows

    @property
    def committed_batches(self) -> Set[int]:
        return set(self._committed)
