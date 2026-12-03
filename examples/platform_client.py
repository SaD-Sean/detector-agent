"""Synthetic platform-side example. Running it creates a NEW detection task."""

from argparse import ArgumentParser
import json
import math
import os
from pathlib import Path
import socket
import time
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import ProxyHandler, Request, build_opener
from uuid import uuid4


TERMINAL = {"completed", "failed", "cancelled", "interrupted"}


def make_packet(device, stream_id, seq, origin):
    # Deliberately synthetic, not a detector and not a source of ground-truth labels.
    value = 0.02 * math.sin(seq / 5) + (0.2 if 30 <= seq % 100 < 40 else 0)
    sample = {
        "sensor": device["sensor"], "device_id": device["device_id"], "run_id": device["sensor"],
        "session_id": device["session_id"], "seq": seq,
        "t_s": origin + seq / device["sample_rate_hz"], "unit": "unspecified",
        "values": {channel: value for channel in device["channels"]}, "context": {},
    }
    units = {info.get("unit", "") for info in device["channels"].values()}
    if len(units) == 1 and next(iter(units)):
        sample["unit"] = next(iter(units))
    packet = {"v": 1, "stream_id": stream_id, "packet_seq": seq, "samples": [sample]}
    data = json.dumps(packet, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
    if len(data) > 1200:
        raise ValueError("示例报文超过 1200 字节；请减少任务中的通道数或缩短名称")
    return data


def wait_task(request, task_id, expected, timeout):
    deadline = time.monotonic() + timeout
    while True:
        task = request("/v1/tasks/" + task_id)
        if task["status"] == expected:
            return task
        if task["status"] in TERMINAL:
            raise RuntimeError("任务未达到预期状态：" + str(task.get("error") or task["status"]))
        if time.monotonic() >= deadline:
            raise TimeoutError("等待任务 " + expected + " 超时；task_id=" + task_id)
        time.sleep(0.1)


def main():
    parser = ArgumentParser(description="平台联调示例：创建新任务、发送单设备合成数据并结束任务")
    parser.add_argument("--agent-url", required=True, help="例如 http://板卡内网IP:8100")
    parser.add_argument("--task", type=Path, default=Path(__file__).with_name("task.json"))
    parser.add_argument("--callback-url", help="agent 能够访问的 HTTP(S) 结果接收地址")
    parser.add_argument("--duration", type=float, default=10, help="合成数据发送秒数，默认 10")
    parser.add_argument("--ready-timeout", type=float, default=60)
    args = parser.parse_args()
    address = urlsplit(args.agent_url)
    if address.scheme not in {"http", "https"} or not address.hostname or address.username or address.password:
        parser.error("agent-url 必须是无嵌入凭据的 HTTP(S) 地址")
    if not math.isfinite(args.duration) or not 0 < args.duration <= 3600:
        parser.error("duration 必须为 0–3600 秒且大于 0")
    if not math.isfinite(args.ready_timeout) or args.ready_timeout <= 0:
        parser.error("ready-timeout 必须为有限正数")
    task_request = json.loads(args.task.read_text(encoding="utf-8"))
    if len(task_request["inputs"]) != 1:
        parser.error("此精简示例只模拟一个设备；实际接口支持多设备")
    device = task_request["inputs"][0]
    rate = device["sample_rate_hz"]
    if type(rate) is not int or not 1 <= rate <= 10000:
        parser.error("sample_rate_hz 必须是 1–10000 的整数")
    device["session_id"] = uuid4().hex
    task_request["stream_id"] = uuid4().hex
    # Each invocation is a separate synthetic trial, never a resume of a real trial.
    task_request["idempotency_key"] = "platform-example-" + uuid4().hex
    if args.callback_url:
        task_request.update(callback_url=args.callback_url, callback_format="agent_v1")
    origin = time.time()
    make_packet(device, task_request["stream_id"], 0, origin)  # Validate before creating a task.
    opener = build_opener(ProxyHandler({}))

    def request(path, payload=None):
        headers = {"Content-Type": "application/json"}
        token = os.environ.get("DETECTOR_AGENT_TOKEN")
        if token:
            headers["Authorization"] = "Bearer " + token
        data = None if payload is None else json.dumps(payload, allow_nan=False).encode("utf-8")
        message = Request(args.agent_url.rstrip("/") + path, data=data, headers=headers)
        try:
            with opener.open(message, timeout=10) as response:
                return json.load(response)
        except HTTPError as exc:
            detail = exc.read(2048).decode("utf-8", errors="replace")
            raise RuntimeError("HTTP " + str(exc.code) + ": " + detail) from exc

    task = request("/v1/tasks", task_request)
    task_id = task["task_id"]
    print(json.dumps({"task_id": task_id, "status": task["status"]}), flush=True)
    try:
        ready = wait_task(request, task_id, "ready", args.ready_timeout)
        endpoint = ready["udp_endpoint"]
        count = max(1, math.ceil(args.duration * rate))
        started = time.monotonic()
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sender:
            for seq in range(count):
                delay = started + seq / rate - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
                sender.sendto(make_packet(device, task_request["stream_id"], seq, origin),
                              (endpoint["host"], endpoint["port"]))
        request("/v1/tasks/" + task_id + "/finish", {
            "final_seq": {device["device_id"]: count - 1}, "drain_seconds": 0.5,
        })
        completed = wait_task(request, task_id, "completed", 60)
        print(json.dumps({"task_id": task_id, "status": completed["status"],
                          "sent_samples": count, "input_complete": completed["input_complete"],
                          "statistics": completed["statistics"],
                          "result_delivery": completed["result_delivery"],
                          "results_path": "/v1/tasks/" + task_id + "/results"}, ensure_ascii=False), flush=True)
        print("completed 不表示回传已全部完成；请继续检查 result_delivery 或平台回调。", flush=True)
    except (Exception, KeyboardInterrupt):
        # Only the task created by this example is in scope for cancellation.
        try:
            current = request("/v1/tasks/" + task_id)
            if current["status"] not in TERMINAL:
                request("/v1/tasks/" + task_id + "/cancel", {})
        except Exception:
            print("示例未能确认任务取消，请按 task_id 查询状态。", flush=True)
        raise


if __name__ == "__main__":
    main()
