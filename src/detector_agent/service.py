"""Task lifecycle, SDK UDP v1 ingress and opaque algorithm-result delivery."""

import asyncio
from collections import deque
import json
import logging
from pathlib import Path
import time
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

from .models import AlgorithmDefinition
from .runtime import DeviceBuffer, Worker, finite_number
from .storage import Store, encode, without_algorithm_config

LOGGER = logging.getLogger(__name__)
TERMINAL = {"completed", "failed", "cancelled", "interrupted"}
EVENT_CACHE_BYTES = 4 * 1024 * 1024


class Conflict(ValueError):
    pass


class CapacityError(ValueError):
    pass


def registry(path=None):
    definitions = []
    if path:
        entries = json.loads(Path(path).read_text(encoding="utf-8"))
        if not isinstance(entries, list):
            raise ValueError("服务器算法注册表必须是数组")
        custom = [AlgorithmDefinition.model_validate(item) for item in entries]
        if len({item.id for item in custom}) != len(custom):
            raise ValueError("算法注册表包含重复 ID")
        definitions.extend(custom)
    return {item.id: item for item in definitions}


class Ingress(asyncio.DatagramProtocol):
    def __init__(self, task):
        self.task = task

    def datagram_received(self, data, addr):
        self.task.receive(data)

    def error_received(self, exc):
        self.task.stats["socket_errors"] += 1
        self.task.last_input_error = str(exc)[:500]


class Task:
    def __init__(self, manager, request, definition):
        # Freeze routing and inputs, never algorithm-owned configuration.
        request, definition = request.model_copy(deep=True), definition.model_copy(deep=True)
        self.manager, self.request, self.definition = manager, request, definition
        self.id = uuid4().hex
        self.status, self.error = "preparing", None
        self.created_at = self.updated_at = time.time()
        self.devices = {item.device_id: DeviceBuffer(item) for item in request.inputs}
        self.transport = None
        self.udp_port = None
        self.stream_id = request.stream_id
        self.last_input_error = None
        self.last_received_at = None
        self.stats = dict(received_packets=0, invalid_packets=0, wrong_stream_packets=0, dropped_samples=0, socket_errors=0)
        self.worker = Worker(definition, request, manager.store.directory / f"{self.id}.stderr.log",
                             manager.prepare_timeout, manager.process_timeout,
                             context={"task_id": self.id, "experiment_id": request.experiment_id,
                                      "algorithm_id": definition.id})
        self.changed = asyncio.Event()
        self.finish_request = None
        self.drain_deadline = None
        self.job = None
        self.events = deque(maxlen=1000)
        self.event_sizes = deque()
        self.event_bytes = 0
        self.event_cursor = 0

    def snapshot(self):
        return dict(task_id=self.id, experiment_id=self.request.experiment_id, status=self.status, error=self.error,
                    algorithm_id=self.definition.id, algorithm_version=self.definition.version,
                    created_at=self.created_at, updated_at=self.updated_at,
                    udp_endpoint=dict(host=self.manager.advertise_host, port=self.udp_port),
                    stream_id=self.stream_id, last_received_at=self.last_received_at,
                    finish_request=self.finish_request.model_dump() if self.finish_request else None,
                    last_input_error=self.last_input_error, statistics=dict(self.stats),
                    inputs=[device.snapshot() for device in self.devices.values()],
                    input_complete=(all(device.missing == 0 for device in self.devices.values())
                                    if self.status == "completed" else None))

    def save(self):
        self.updated_at = time.time()
        self.manager.store.save_task(self)

    def receive(self, data):
        if self.status not in {"ready", "running", "draining"}:
            return
        self.stats["received_packets"] += 1
        try:
            if not data or len(data) > 1200:
                raise ValueError("UDP 数据报必须为 1–1200 字节")
            packet = json.loads(data, parse_constant=lambda value: (_ for _ in ()).throw(ValueError(value)))
            if not isinstance(packet, dict) or type(packet.get("v")) is not int or packet["v"] != 1:
                raise ValueError("仅支持 SDK UDP v1")
            if type(packet.get("packet_seq")) is not int or packet["packet_seq"] < 0:
                raise ValueError("无效 packet_seq")
            stream = packet.get("stream_id")
            if not isinstance(stream, str) or not 1 <= len(stream) <= 64:
                raise ValueError("无效 stream_id")
            if self.stream_id is not None and stream != self.stream_id:
                self.stats["wrong_stream_packets"] += 1
                return
            rows = packet.get("samples")
            if not isinstance(rows, list) or not rows or len(rows) > 64:
                raise ValueError("samples 必须为非空数组，最多 64 条")
            normalized, bindings = [], {}
            sessions = {device.session_id: key for key, device in self.devices.items() if device.session_id is not None}
            # Validate the whole datagram before mutating session bindings or accepting samples.
            for row in rows:
                if not isinstance(row, dict):
                    raise ValueError("sample 必须是对象")
                device = self.devices.get(row.get("device_id", row.get("sensor")))
                if device is None or row.get("sensor") != device.spec.sensor:
                    raise ValueError("样本来自未声明的部件")
                if row.get("run_id", row["sensor"]) != row["sensor"]:
                    raise ValueError("run_id 必须与 sensor 相同")
                sid = row.get("session_id")
                if not isinstance(sid, str) or not 1 <= len(sid) <= 128 or not sid.isprintable() or any(c.isspace() for c in sid):
                    raise ValueError("无效 session_id")
                expected_sid = bindings.get(device.spec.device_id, device.session_id)
                if expected_sid is not None and sid != expected_sid:
                    raise ValueError("任务不允许部件切换采样会话，请创建新任务")
                if sid in sessions and sessions[sid] != device.spec.device_id:
                    raise ValueError("不同部件不可共享 session_id")
                seq, stamp, values = row.get("seq"), row.get("t_s"), row.get("values")
                if type(seq) is not int or not 0 <= seq <= 100_000_000 or not finite_number(stamp) or not 0 <= stamp <= 10_000_000_000:
                    raise ValueError("无效 seq 或 t_s")
                if self.finish_request is not None and seq > self.finish_request.final_seq[device.spec.device_id]:
                    raise ValueError("样本超过已声明的最终序号")
                if (not isinstance(values, dict) or set(values) != set(device.spec.channels)
                        or any(v is not None and not finite_number(v) for v in values.values())):
                    raise ValueError("values 必须完整匹配声明通道，数值必须有限或为 null")
                context = row.get("context", {})
                if not isinstance(context, dict):
                    raise ValueError("context 必须为对象")
                # Also check opaque extension fields for JSON transportability.
                json.dumps(row, allow_nan=False)
                # Preserve sender fields and context; preprocessing is algorithm-owned.
                normalized.append((device, dict(row, device_id=device.spec.device_id, context=context)))
                bindings[device.spec.device_id] = sid
                sessions[sid] = device.spec.device_id
            size = sum(len(device.pending) for device in self.devices.values())
            if size + len(normalized) > self.manager.buffer_samples:
                self.stats["dropped_samples"] += len(normalized)
                self.last_input_error = "接收缓冲已满，该数据报未入队"
                return
            self.stream_id = stream
            for key, sid in bindings.items():
                self.devices[key].session_id = sid
            now = time.monotonic()
            for device, row in normalized:
                device.add(row, now)
            self.last_received_at = time.time()
            if self.status == "ready":
                self.status = "running"
            self.changed.set()
        except (ValueError, TypeError, KeyError, OverflowError, RecursionError) as exc:
            self.stats["invalid_packets"] += 1
            self.last_input_error = str(exc)[:500]

    def forward_results(self, results):
        for result in results:
            # This envelope is transport metadata only. The payload is never interpreted.
            envelope = dict(protocol_version="1.0", experiment_id=self.request.experiment_id, task_id=self.id,
                            algorithm_id=self.definition.id, algorithm_version=self.definition.version,
                            result=result)
            self.manager.store.add_result(self, envelope)
            self.manager.delivery_changed.set()
            self.event_cursor += 1
            event = dict(cursor=self.event_cursor, **envelope)
            size = len(encode(event).encode("utf-8"))
            # Generic results can be much larger than the former per-point events.
            # Bound the optional live cache by bytes as well as by record count.
            while self.events and (len(self.events) >= 1000 or self.event_bytes + size > EVENT_CACHE_BYTES):
                self.events.popleft()
                self.event_bytes -= self.event_sizes.popleft()
            if size <= EVENT_CACHE_BYTES:
                self.events.append(event)
                self.event_sizes.append(size)
                self.event_bytes += size

    def finish(self, request):
        if self.finish_request is not None:
            if request != self.finish_request:
                raise Conflict("任务已经使用不同的结束参数")
            return
        if self.status not in {"ready", "running"}:
            raise Conflict(f"当前状态 {self.status} 不可结束输入")
        if set(request.final_seq) != set(self.devices):
            raise ValueError("final_seq 必须包含所有声明的 device_id")
        for key, device in self.devices.items():
            if request.final_seq[key] < max(device.highest_received, device.next_seq - 1):
                raise ValueError(f"{key} 的最终序号早于已接收的数据")
        self.finish_request = request
        self.drain_deadline = time.monotonic() + request.drain_seconds
        self.status = "draining"
        self.save()
        self.changed.set()

    async def run(self):
        try:
            await self.worker.prepare()
            self.transport, _ = await asyncio.get_running_loop().create_datagram_endpoint(
                lambda: Ingress(self), local_addr=(self.manager.udp_host, self.request.udp_port), family=2)
            self.udp_port = self.transport.get_extra_info("sockname")[1]
            self.status = "ready"
            self.save()
            next_poll = time.monotonic() + 1
            while True:
                if self.worker.process.returncode is not None:
                    raise RuntimeError("算法进程在任务运行期间退出，详情见任务 stderr 日志")
                if time.monotonic() >= next_poll:
                    self.forward_results(await self.worker.poll())
                    next_poll = time.monotonic() + 1
                force = self.drain_deadline is not None and time.monotonic() >= self.drain_deadline
                batch, owners = [], []
                while len(batch) < 64:
                    advanced = False
                    for device in self.devices.values():
                        row = device.pop(time.monotonic(), self.manager.reorder_seconds, self.manager.reorder_samples, force)
                        if row is not None:
                            batch.append(row)
                            owners.append(device)
                            advanced = True
                        if len(batch) == 64:
                            break
                    if not advanced:
                        break
                if batch:
                    results = await self.worker.detect(batch)
                    self.forward_results(results)
                    for device in owners:
                        device.processed += 1
                    self.save()
                    continue
                if self.finish_request is not None:
                    complete = all(device.next_seq > self.finish_request.final_seq[key] for key, device in self.devices.items())
                    if complete or force:
                        break
                self.changed.clear()
                try:
                    await asyncio.wait_for(self.changed.wait(), 0.05)
                except TimeoutError:
                    pass
            # No more packets may alter this task while the model is finishing.
            self.transport.close()
            self.transport = None
            self.forward_results(await self.worker.finish(self.finish_request.final_seq))
            for key, device in self.devices.items():
                final_end = self.finish_request.final_seq[key] + 1
                device.missing_until(final_end)
            self.status = "completed"
        except asyncio.CancelledError:
            if self.status != "cancelled":
                self.status, self.error = "interrupted", "接入服务正在关闭，请创建新任务"
            raise
        except Exception as exc:
            self.status, self.error = "failed", f"{type(exc).__name__}: {exc}"[:1000]
            LOGGER.exception("Detector task %s failed", self.id)
        finally:
            if self.transport is not None:
                self.transport.close()
                self.transport = None
            cleanup = asyncio.create_task(self.worker.close())
            try:
                await asyncio.shield(cleanup)
            except asyncio.CancelledError:
                await cleanup
                raise
            finally:
                self.save()
                # Keep archived metadata, but do not retain model buffers/events for finished tasks.
                self.manager.active.pop(self.id, None)


def post_report(row, token):
    envelope = without_algorithm_config(json.loads(row["envelope"]))
    body = (envelope if row["callback_format"] == "agent_v1"
            else envelope["result"] if "result" in envelope else envelope["report"])
    headers = {"Content-Type": "application/json"}
    if "report_id" in row.keys():
        # This is the durable outbox identity, not an algorithm-defined alarm/report ID.
        headers["Idempotency-Key"] = row["report_id"]
    if token:
        headers["Authorization"] = "Bearer " + token
    request = Request(row["callback_url"], data=encode(body).encode(), headers=headers, method="POST")
    with urlopen(request, timeout=3) as response:
        raw = response.read(4096)
        try:
            return json.loads(raw) if raw else None
        except ValueError:
            return {"status": response.status}


class Manager:
    def __init__(self, directory, algorithms=None, *, udp_host="0.0.0.0", advertise_host="127.0.0.1",
                 max_tasks=4, buffer_samples=4096, reorder_seconds=0.1, reorder_samples=64,
                 prepare_timeout=60, process_timeout=10, callback_token=None):
        self.store = Store(directory)
        self.algorithms = algorithms if algorithms is not None else registry()
        self.udp_host, self.advertise_host = udp_host, advertise_host
        self.max_tasks, self.buffer_samples = max_tasks, buffer_samples
        self.reorder_seconds, self.reorder_samples = reorder_seconds, reorder_samples
        self.prepare_timeout, self.process_timeout = prepare_timeout, process_timeout
        self.callback_token = callback_token
        self.active = {}
        self.delivery_job = None
        self.delivery_changed = asyncio.Event()
        self.closing = False

    async def open(self):
        self.closing = False
        self.store.open()
        self.delivery_job = asyncio.create_task(self.deliver())

    async def close(self):
        self.closing = True
        self.delivery_changed.set()
        tasks = list(self.active.values())
        jobs = [task.job for task in tasks]
        for job in jobs:
            if not job.cancelling():
                job.cancel()
        await asyncio.gather(*jobs, return_exceptions=True)
        for task in tasks:
            if task.id in self.active:
                task.status, task.error = "interrupted", "接入服务正在关闭，请创建新任务"
                task.save()
                self.active.pop(task.id, None)
        self.delivery_job.cancel()
        await asyncio.gather(self.delivery_job, return_exceptions=True)
        self.store.close()

    def create(self, request):
        previous = self.store.by_key(request.idempotency_key)
        if previous is not None:
            if json.loads(previous["request"]) != request.model_dump(mode="json"):
                raise Conflict("idempotency_key 已用于不同配置")
            return self.get(previous["id"])
        if request.algorithm_id not in self.algorithms:
            raise ValueError("服务器未注册该算法")
        if len(self.active) >= self.max_tasks:
            raise CapacityError("活动任务已达到服务器配置上限")
        task = Task(self, request, self.algorithms[request.algorithm_id])
        task.save()
        self.active[task.id] = task
        task.job = asyncio.create_task(task.run())
        return self.get(task.id)

    def get(self, task_id):
        task = self.active.get(task_id)
        snapshot = task.snapshot() if task is not None else self.store.task(task_id)
        return dict(snapshot, result_delivery=self.store.delivery_counts(task_id))

    async def cancel(self, task_id):
        task = self.active.get(task_id)
        if task is not None:
            task.status = "cancelled"
            if not task.job.cancelling():
                task.job.cancel()
            await asyncio.gather(task.job, return_exceptions=True)
            task.save()
            self.active.pop(task.id, None)
        return self.get(task_id)

    async def deliver(self):
        while not self.closing:
            self.delivery_changed.clear()
            for row in self.store.pending():
                if self.closing:
                    break
                attempts = row["attempts"] + 1
                try:
                    response = await asyncio.to_thread(post_report, row, self.callback_token)
                    self.store.delivered(row["cursor"], "delivered", attempts, response=response)
                except HTTPError as exc:
                    code = exc.code
                    exc.close()
                    status = "failed" if code in {400, 401, 403, 409, 410, 413, 422} else "pending"
                    self.store.delivered(row["cursor"], status, attempts, error=f"HTTP {code}")
                except Exception as exc:
                    self.store.delivered(row["cursor"], "pending", attempts, error=str(exc)[:500])
            try:
                await asyncio.wait_for(self.delivery_changed.wait(), 0.2)
            except TimeoutError:
                pass
