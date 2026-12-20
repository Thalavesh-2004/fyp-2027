"""Driver-side Spark status store (REST ``/api/v1``): the trusted source of task placement.

An executor could lie about who it is inside its own output. The driver's
status store cannot be forged by an executor. It records which executor (and so
which worker host) ran every task attempt, how long the attempt took as the
driver saw it, and whether it was a speculative copy. SparkEngine binds every
result, vote and timing to an executor through this store only.
"""
from __future__ import annotations

import time
from typing import Dict, List

import requests

TERMINAL = ("SUCCESS", "FAILED", "KILLED")


class SparkRest:
    def __init__(self, ui_url: str, app_id: str, timeout_s: float = 20.0):
        self.base = f"{ui_url.rstrip('/')}/api/v1/applications/{app_id}"
        self.timeout_s = timeout_s
        self.session = requests.Session()

    def get(self, path: str):
        r = self.session.get(self.base + path, timeout=10)
        r.raise_for_status()
        return r.json()

    def active_executors(self) -> Dict[str, str]:
        """Spark executor id -> host, for live executors (the driver excluded)."""
        return {e["id"]: e["hostPort"].rsplit(":", 1)[0] for e in self.get("/executors")
                if e["id"] != "driver" and e.get("isActive", True)}

    def attempts_for_group(self, sc, group: str, n_tasks: int) -> List[Dict]:
        """Every task attempt of the job(s) in ``group``, once all are terminal and
        every partition index 0..n_tasks-1 has a successful attempt."""
        tracker = sc.statusTracker()
        stages: List[int] = []
        for job_id in tracker.getJobIdsForGroup(group):
            info = tracker.getJobInfo(job_id)
            if info is not None:
                stages.extend(info.stageIds)
        deadline = time.monotonic() + self.timeout_s
        while True:
            rows: List[Dict] = []
            try:
                for sid in stages:
                    sinfo = tracker.getStageInfo(sid)
                    attempt = sinfo.currentAttemptId if sinfo is not None else 0
                    for t in self.get(f"/stages/{sid}/{attempt}/taskList?length=100000"):
                        t["stageId"] = sid
                        rows.append(t)
            except requests.RequestException:
                rows = []
            succeeded = {t["index"] for t in rows if t["status"] == "SUCCESS"}
            if rows and all(t["status"] in TERMINAL for t in rows) and succeeded >= set(range(n_tasks)):
                return rows
            if time.monotonic() > deadline:
                raise TimeoutError(f"status store incomplete for {group}: "
                                   f"{len(succeeded)}/{n_tasks} succeeded, {len(rows)} attempts seen")
            time.sleep(0.02)
