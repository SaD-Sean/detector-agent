"""Algorithm process boundary and ordered per-device sample buffers."""

import asyncio
from dataclasses import dataclass, field
import json
import math
import os
from pathlib import Path
import sys


def finite_number(value):
    try:
        return type(value) in (int, float) and math.isfinite(value)
    except OverflowError:
        return False


class Worker:
    def __init__(self, definition, request, log_path, prepare_timeout=60, process_timeout=10, *, context):
        self.definition, self.request = definition, request
        self.log_path = log_path
        self.prepare_timeout, self.process_timeout = prepare_timeout, process_timeout
        self.process = None
        self.context = context

    async def exchange(self, message, expected, timeout):
        async with asyncio.timeout(timeout):
            self.process.stdin.write((json.dumps(message, allow_nan=False, separators=(",", ":")) + "\n").encode())
            await self.process.stdin.drain()
            line = await self.process.stdout.readline()
            if not line:
                raise RuntimeError("算法进程提前退出，详情见任务 stderr 日志")
            response = json.loads(line)
            if not isinstance(response, dict) or response.get("type") != expected:
                raise RuntimeError(str(response.get("error", "算法进程返回无效响应")) if isinstance(response, dict)
                                   else "算法进程返回无效响应")
            return response

    async def prepare(self):
        env = os.environ.copy()
        with self.log_path.open("ab") as stderr:
            self.process = await asyncio.create_subprocess_exec(
                self.definition.python or sys.executable, "-u", str(Path(__file__).with_name("worker.py")),
                stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=stderr,
                env=env, limit=2 * 1024 * 1024,
            )
        await self.exchange(dict(factory=self.definition.factory, context=self.context,
                                 inputs=[item.model_dump() for item in self.request.inputs]), "ready", self.prepare_timeout)

    @staticmethod
    def results(response):
        """Validate only the transport container, never interpret algorithm payloads."""
        results = response.get("results")
        if not isinstance(results, list) or any(not isinstance(result, dict) for result in results):
            raise ValueError("算法输出必须是 JSON 对象列表，允许为空或包含多条结果")
        json.dumps(results, allow_nan=False)
        return results

    async def detect(self, samples):
        response = await self.exchange(dict(type="samples", samples=samples), "results", self.process_timeout)
        return self.results(response)

    async def poll(self):
        response = await self.exchange(dict(type="poll"), "results", self.process_timeout)
        return self.results(response)

    async def finish(self, final_seq):
        response = await self.exchange(dict(type="finish", final_seq=final_seq), "finished", self.process_timeout)
        results = self.results(response)
        async with asyncio.timeout(self.process_timeout):
            await self.process.wait()
        if self.process.returncode != 0:
            raise RuntimeError("算法清理失败，详情见任务 stderr 日志")
        return results

    async def close(self):
        process = self.process
        if process is not None and process.returncode is None:
            try:
                process.terminate()
            except ProcessLookupError:
                return
            try:
                await asyncio.wait_for(process.wait(), 2)
            except TimeoutError:
                process.kill()
                await process.wait()


@dataclass
class DeviceBuffer:
    spec: object
    session_id: str | None = None
    pending: dict = field(default_factory=dict)
    next_seq: int = 0
    highest_received: int = -1
    received: int = 0
    processed: int = 0
    duplicates: int = 0
    late: int = 0
    missing: int = 0
    missing_ranges: list = field(default_factory=list)
    missing_ranges_truncated: bool = False

    def __post_init__(self):
        self.session_id = self.spec.session_id

    def missing_until(self, next_seq):
        if next_seq > self.next_seq:
            self.missing += next_seq - self.next_seq
            if len(self.missing_ranges) < 100:
                self.missing_ranges.append([self.next_seq, next_seq])
            else:
                self.missing_ranges_truncated = True
            self.next_seq = next_seq

    def add(self, row, now):
        seq = row["seq"]
        if seq < self.next_seq or seq in self.pending:
            self.duplicates += 1
            if seq < self.next_seq:
                self.late += 1
            return
        self.pending[seq] = (row, now)
        self.received += 1
        self.highest_received = max(self.highest_received, seq)

    def pop(self, now, wait_seconds, reorder_samples, force=False):
        if not self.pending:
            return None
        if self.next_seq not in self.pending:
            oldest = min(received_at for _, received_at in self.pending.values())
            if not force and len(self.pending) < reorder_samples and now - oldest < wait_seconds:
                return None
            self.missing_until(min(self.pending))
        row, _ = self.pending.pop(self.next_seq)
        self.next_seq += 1
        return row

    def snapshot(self):
        return dict(device_id=self.spec.device_id, session_id=self.session_id, next_seq=self.next_seq,
                    highest_received_seq=self.highest_received, received_samples=self.received,
                    processed_samples=self.processed, duplicate_samples=self.duplicates,
                    late_samples=self.late, missing_samples=self.missing, pending_samples=len(self.pending),
                    missing_ranges=self.missing_ranges, missing_ranges_truncated=self.missing_ranges_truncated)
