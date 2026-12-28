"""One WebSocket per Monitor trial."""
import argparse
import hashlib
from pathlib import Path
import json
import logging
import os
import threading
import time
import uuid
from http import HTTPStatus

from websockets.exceptions import ConnectionClosed
from websockets.sync.server import serve
from detector_adapters.monitor import Detector
from detector_agent.offline import service as offline

slots = threading.BoundedSemaphore(4)


def check(condition, message):
    if not condition:
        raise ValueError(message)


def authorize(conn, request):
    if request.path not in ("/v1/stream", "/v1/offline"):
        return conn.respond(HTTPStatus.NOT_FOUND, "Unknown path\n")
    allowed = os.getenv("DETECTOR_WS_PEERS", "").split(",")
    if conn.remote_address[0] not in ["127.0.0.1", "::1", *allowed]:
        return conn.respond(HTTPStatus.FORBIDDEN, "Forbidden\n")


def read_configuration(msg):
    check(msg["protocol"] == 1 and msg["algorithm_id"] == "smed"
          and msg["system_version"] == "1", "Unsupported system")
    root = Path(os.getenv("MONITOR_PROJECT_ROOT") or Path.cwd().parent / "monitor")
    service = Path(os.getenv("MONITOR_SERVICE_CONFIG") or root / "configs/agent_service.json").resolve()
    settings = json.loads(service.read_text())
    data = (service.parent / settings["deployment_config"]).read_bytes()
    check(0 < len(data) <= 262144, "Invalid configuration size")
    doc = json.loads(data.decode("utf-8"))
    check(doc["schema_version"] == 1 and doc["channels"], "Invalid deployment")
    return dict(protocol=1, algorithm_id="smed", system_version="1", format="json",
                content=data.decode("utf-8"), sha256=hashlib.sha256(data).hexdigest())


def prepare(detector, start):
    check(start["type"] == "start" and start["protocol"] == 1, "Expected start v1")
    check(start["algorithm_id"] == "smed" and "scheme" not in start, "Unsupported algorithm")
    inputs = start["inputs"]
    check(isinstance(inputs, list) and 1 <= len(inputs) <= 25, "Invalid inputs")
    for item in inputs:
        check(item["device_id"] == item["sensor"] and isinstance(item["channels"], dict)
              and item["channels"], "Invalid device or channels")
    check(sum(len(i["channels"]) for i in inputs) <= 25, "Too many channels")
    ctx = dict(task_id=uuid.uuid4().hex, stream_id=start["stream_id"],
               algorithm_id="smed", algorithm_version="1", transport="websocket")
    ack = {}
    if "configuration" in start or "system_version" in start:
        cfg = start["configuration"]
        check(start["system_version"] == "1" and cfg["format"] == "json", "Expected SMED 1 JSON")
        data = cfg["content"].encode()
        digest = hashlib.sha256(data).hexdigest()
        check(len(data) <= 262144 and digest == cfg["sha256"], "Invalid configuration digest or size")
        deployment = json.loads(data)
        check(isinstance(deployment, dict) and 1 <= len(deployment["channels"]) <= 25,
              "Invalid deployment")
        for spec in deployment["channels"].values():
            params = spec["algorithm"]["params"]
            q, r = params["query_length"], params["reference_length"]
            check(type(q) is int and type(r) is int and 1 <= q <= r <= 4096
                  and q * (r-q+1) <= 65536 and len(spec.get("rules", [])) <= 16,
                  "SMED window or rule count exceeds board limits")
        ack = dict(system_version="1", config_id=cfg["id"], config_sha256=digest)
        ctx.update(ack, experiment_config_version=cfg["version"])
        detector.backend.prepare(ctx, inputs, deployment_override=deployment)
    else:
        detector.prepare(ctx, inputs)
    return ack, {i["device_id"]: dict(device_id=i["device_id"], session_id=None,
                 received_samples=0, processed_samples=0) for i in inputs}


def session(ws):
    stream = None
    count = 0
    detector = Detector()

    def send(kind, **fields):
        ws.send(json.dumps(dict(type=kind, stream_id=stream, **fields), allow_nan=False))

    def results(items):
        nonlocal count
        for offset in range(0, len(items), 128):
            send("results", items=items[offset:offset+128])
        count += len(items)

    def receive(timeout):
        frame = ws.recv(timeout=timeout)
        check(isinstance(frame, str), "Text frames required")
        msg = json.loads(frame)
        check(isinstance(msg, dict), "Expected JSON object")
        return msg

    try:
        start = receive(10)
        stream = start["stream_id"]
        check(isinstance(stream, str) and 0 < len(stream) <= 128, "Invalid stream")
        if start["type"] == "get_configuration":
            send("configuration", **read_configuration(start))
            return
        ack, states = prepare(detector, start)
        with offline.gate.live():
            send("ready", protocol=1, **ack)
            last = time.monotonic()
            timestamps = {}
            while True:
                try:
                    msg = receive(1)
                except TimeoutError:
                    check(time.monotonic() - last < 60, "Telemetry timed out")
                    results(detector.poll())
                    continue
                last = time.monotonic()
                check(msg["stream_id"] == stream, "Stream mismatch")
                if msg["type"] == "finish":
                    final = msg["final_seq"]
                    check(final == {k: v["received_samples"] - 1 for k, v in states.items()}
                          and all(type(i) is int and i >= 0 for i in final.values()), "Incomplete input")
                    results(detector.finish(final))
                    send("completed", algorithm_version="1", input_complete=True,
                         inputs=list(states.values()), result_count=count)
                    return
                check(msg["type"] == "telemetry" and isinstance(msg["samples"], list)
                      and 1 <= len(msg["samples"]) <= 32, "Invalid telemetry batch")
                rows = msg["samples"]
                for row in rows:
                    state = states[row["device_id"]]
                    if state["session_id"] is None:
                        state["session_id"] = row["session_id"]
                    check(row["session_id"] == state["session_id"]
                          and row["seq"] == state["received_samples"], "Session or sequence mismatch")
                    device = row["device_id"]
                    check(device not in timestamps or row["t_s"] > timestamps[device], "Non-increasing timestamp")
                    timestamps[device] = row["t_s"]
                    state["received_samples"] += 1
                results(detector.process(rows))
                for row in rows:
                    states[row["device_id"]]["processed_samples"] += 1
    except ConnectionClosed:
        pass
    except Exception as exc:
        logging.exception("Rejected trial")
        send("error", message=str(exc)[:240] if isinstance(exc, (KeyError, ValueError)) else "Invalid trial")
    finally:
        detector.close()


def handle(ws):
    if ws.request.path == "/v1/offline":
        offline.session(ws)
        return
    if not slots.acquire(blocking=False):
        ws.close(1013, "Busy")
        return
    try:
        session(ws)
    finally:
        slots.release()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8101)
    args = parser.parse_args()
    with serve(handle, args.host, args.port, process_request=authorize, origins=[None],
               compression=None, open_timeout=5, close_timeout=3, max_queue=8) as server:
        server.serve_forever()


if __name__ == "__main__":
    main()
