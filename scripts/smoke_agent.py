"""Verify the installed agent with local HTTP/UDP and temporary data only."""

from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
from urllib.error import HTTPError, URLError
from urllib.request import ProxyHandler, Request, build_opener
from uuid import uuid4

def main() -> int:
    monitor_project = Path(os.environ.get("MONITOR_PROJECT_ROOT") or Path(__file__).resolve().parents[2]/"monitor").resolve()
    if not (monitor_project/"src/monitor/agent_api.py").is_file() or not (monitor_project/"configs/output_longrun.json").is_file():
        raise SystemExit("需要单独提供 monitor 源码；请设置 MONITOR_PROJECT_ROOT 后重试。")
    with tempfile.TemporaryDirectory(prefix="detector-agent-smoke-") as directory:
        root = Path(directory)
        algorithm_file = root/"algorithms.json"
        algorithm_file.write_text(json.dumps([{
            "id": "smed", "version": "1",
            "factory": "detector_adapters.monitor:Detector",
        }]))
        detector_config = root/"deployment.json"
        service_file = root/"service.json"
        detector_config.write_text(json.dumps({
            "schema_version": 1, "config_version": "installation-smoke-1",
            "channels": {"gyro_smoke.x": {
                "algorithm": {"type": "smed", "params": {"query_length": 2, "reference_length": 2}},
                "decision": {"type": "threshold", "threshold": 0.5},
                "rules": [{"type": "persistence", "min_consecutive": 1}],
            }},
        }))
        service_file.write_text(json.dumps({
            "schema_version": 1, "deployment_config": str(detector_config),
            "output_config": str(monitor_project/"configs/output_longrun.json"),
            "output_mode": "longrun", "metrics_interval_seconds": 1,
            "stale_after_seconds": 10, "raw_duration_seconds": 60,
        }))
        with socket.socket() as reservation:
            reservation.bind(("127.0.0.1", 0))
            port = reservation.getsockname()[1]
        token = uuid4().hex
        environment = {**os.environ, "DETECTOR_AGENT_TOKEN": token, "PYTHONDONTWRITEBYTECODE": "1",
                       "MONITOR_PROJECT_ROOT": str(monitor_project),
                       "MONITOR_SERVICE_CONFIG": str(service_file),
                       "MONITOR_OUTPUT_DIRECTORY": str(root/"monitor-outputs")}
        opener = build_opener(ProxyHandler({}))
        base = f"http://127.0.0.1:{port}"

        def request(path, payload=None, *, authenticated=True):
            headers = {"Content-Type": "application/json"}
            if authenticated:
                headers["Authorization"] = "Bearer " + token
            body = None if payload is None else json.dumps(payload).encode()
            with opener.open(Request(base+path, data=body, headers=headers), timeout=2) as response:
                return json.load(response)

        def wait_for(check, timeout=10):
            deadline = time.monotonic()+timeout
            while time.monotonic() < deadline:
                if child.poll() is not None:
                    raise RuntimeError("agent exited before verification completed")
                value = check()
                if value:
                    return value
                time.sleep(0.05)
            raise TimeoutError("agent verification timed out")

        delivered, delivery_ids = [], []

        class Callback(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                delivery_ids.append(self.headers.get("Idempotency-Key"))
                # Force one retry to check durable delivery without rewriting the payload.
                if len(delivery_ids) == 1:
                    self.send_response(503)
                else:
                    delivered.append(body)
                    self.send_response(200)
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")

        callback = ThreadingHTTPServer(("127.0.0.1", 0), Callback)
        callback_thread = threading.Thread(target=callback.serve_forever, daemon=True)
        callback_thread.start()

        with (root/"server.log").open("w") as log:
            child = subprocess.Popen([
                sys.executable, "-B", "-m", "detector_agent", "--host", "127.0.0.1",
                "--port", str(port), "--udp-host", "127.0.0.1", "--advertise-host", "127.0.0.1",
                "--data-dir", str(root/"runs"),
                "--algorithms", str(algorithm_file),
            ], cwd=root, env=environment, stdout=log, stderr=subprocess.STDOUT)
            try:
                def capabilities():
                    try:
                        return request("/v1/capabilities")
                    except (URLError, TimeoutError):
                        return None

                info = wait_for(capabilities)
                assert any(item["id"] == "smed" for item in info["algorithms"]), info
                algorithm = next(item for item in info["algorithms"] if item["id"] == "smed")
                assert algorithm["configuration_owner"] == "algorithm", algorithm
                assert "parameters" not in algorithm and "parameter_schema" not in algorithm, algorithm
                try:
                    request("/v1/capabilities", authenticated=False)
                except HTTPError as exc:
                    assert exc.code == 401, exc.code
                    exc.close()
                else:
                    raise AssertionError("unauthenticated request was not rejected")

                session = uuid4().hex
                task_request = {
                    "experiment_id": "installation-smoke-"+uuid4().hex, "algorithm_id": "smed",
                    "udp_port": 0,
                    "callback_url": f"http://127.0.0.1:{callback.server_port}/results", "callback_format": "raw",
                    "inputs": [{"device_id": "gyro_smoke", "sensor": "gyroscope", "sample_rate_hz": 10,
                                "session_id": session, "channels": {"x": {"unit": "rad/s"}}}],
                }
                try:
                    request("/v1/tasks", {**task_request, "parameters": {"threshold": 999}})
                except HTTPError as exc:
                    assert exc.code == 422, exc.code
                    exc.close()
                else:
                    raise AssertionError("platform parameter override was not rejected")
                try:
                    request("/v1/tasks", {**task_request, "report_seconds": 1})
                except HTTPError as exc:
                    assert exc.code == 422, exc.code
                    exc.close()
                else:
                    raise AssertionError("agent-owned report period was not rejected")
                task = request("/v1/tasks", task_request)
                task_id = task["task_id"]
                for field in ("effective_parameters", "algorithm_config_version", "parameters", "config_version"):
                    assert field not in task, task

                def task_in(status):
                    current = request("/v1/tasks/"+task_id)
                    if current["status"] in ("failed", "cancelled", "interrupted"):
                        raise RuntimeError(str(current))
                    return current if current["status"] == status else None

                ready = wait_for(lambda: task_in("ready"))
                udp_port = ready["udp_endpoint"]["port"]
                origin = 1_800_000_000
                with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sender:
                    for seq, value in enumerate((0, 0, 0, 2)):
                        row = {"sensor": "gyroscope", "device_id": "gyro_smoke", "run_id": "gyroscope",
                               "session_id": session, "seq": seq, "t_s": origin+seq/10,
                               "unit": "rad/s", "values": {"x": value}, "context": {}}
                        packet = {"v": 1, "stream_id": session, "packet_seq": seq, "samples": [row]}
                        sender.sendto(json.dumps(packet).encode(), ("127.0.0.1", udp_port))

                def processed():
                    current = task_in("running")
                    return current if current and current["inputs"][0]["processed_samples"] == 4 else None

                wait_for(processed)
                events = request("/v1/tasks/"+task_id+"/events")["events"]
                alerts_seen = [item["result"] for item in events if item["result"]["type"] == "alert"]
                assert len(alerts_seen) == 1 and alerts_seen[0]["kind"] == "opened", events
                assert alerts_seen[0]["algorithm"] == "smed", events
                # Both kinds of live result must reach HTTP callback before finish.
                wait_for(lambda: any(item["type"] == "metrics" and not item["final"] for item in delivered))
                wait_for(lambda: any(item["type"] == "alert" and item["kind"] == "opened" for item in delivered))
                assert task_in("running"), "live results only appeared after task ended"
                request("/v1/tasks/"+task_id+"/finish", {
                    "final_seq": {"gyro_smoke": 3}, "drain_seconds": 0.2,
                })
                completed = wait_for(lambda: task_in("completed"))
                assert completed["input_complete"] is True, completed
                assert completed["inputs"][0]["processed_samples"] == 4, completed
                assert completed["statistics"]["invalid_packets"] == 0, completed
                reports = request("/v1/tasks/"+task_id+"/results")["results"]
                payloads = [item["result"] for item in reports]
                assert all(item["type"] in {"alert", "metrics"} for item in payloads), payloads
                alerts = [item for item in payloads if item["type"] == "alert"]
                metrics = [item for item in payloads if item["type"] == "metrics"]
                assert [item["kind"] for item in alerts] == ["opened", "closed"], alerts
                assert all(item["algorithm"] == "smed" for item in alerts), alerts
                assert metrics[-1]["processed_channel_points"] == 4 and metrics[-1]["final"], metrics
                assert any(not item["final"] for item in metrics), metrics
                assert list(root.rglob("*.csv")) == [], "unexpected CSV generation"
                wait_for(lambda: request("/v1/tasks/"+task_id)["result_delivery"].get("delivered") == len(payloads))
                canonical = lambda rows: sorted(json.dumps(r, sort_keys=True) for r in rows)
                assert canonical(delivered) == canonical(payloads), delivered
                assert len(delivery_ids) == len(payloads)+1 and len(set(delivery_ids)) == len(payloads), delivery_ids
                assert all(delivery_ids), delivery_ids
                assert request("/v1/tasks/"+task_id+"/reports")["reports"][0]["result"] == payloads[0]
                assert request("/v1/tasks/"+task_id+"/results/retry", {}) == {"queued": 0}
            except Exception as exc:
                raise RuntimeError(str(exc)+"\n"+(root/"server.log").read_text()[-6000:]) from exc
            finally:
                if child.poll() is None:
                    child.terminate()
                    try:
                        child.wait(timeout=8)
                    except subprocess.TimeoutExpired:
                        child.kill()
                        child.wait(timeout=3)
                callback.shutdown()
                callback.server_close()
                callback_thread.join(timeout=2)
        with sqlite3.connect(root/"runs/agent.sqlite3") as database:
            assert database.execute("SELECT count(*) FROM reports").fetchone()[0] == len(payloads)
            saved = json.loads(database.execute("SELECT snapshot FROM tasks WHERE id=?", (task_id,)).fetchone()[0])
            assert saved["status"] == "completed", saved
            for field in ("effective_parameters", "algorithm_config_version", "parameters", "config_version"):
                assert field not in saved, saved
            for saved_row in database.execute("SELECT envelope FROM reports"):
                assert "algorithm_config_version" not in json.loads(saved_row[0])
        artifact = root/"monitor-outputs"/task_id/"run.json"
        own_record = json.loads(artifact.read_text())
        assert own_record["task_id"] == task_id, own_record
        assert own_record["status"] == "completed", own_record
        assert own_record["configuration"]["channels"]["gyro_smoke.x"]["decision"]["threshold"] == 0.5, own_record
        assert own_record["config_version"] == "installation-smoke-1", own_record
        archived_alerts = [json.loads(line) for line in artifact.with_name("alerts.jsonl").read_text().splitlines()]
        assert [dict(type="alert", **row) for row in archived_alerts] == alerts, archived_alerts
        archived_metrics = [json.loads(line) for line in artifact.with_name("metrics.jsonl").read_text().splitlines()]
        assert [dict(type="metrics", **row) for row in archived_metrics] == metrics, archived_metrics
        assert "csv_path" not in own_record, own_record
        assert list(root.rglob("*.csv")) == [] and not (root/"monitor-results").exists()
        print(json.dumps({"result": "PASS", "agent_version": info["agent_version"],
                          "checks": ["HTTP authentication", "monitor-owned config and artifacts",
                                     "no config copies in agent database/reports", "reject client overrides",
                                     "capabilities", "task ready", "UDP input",
                                     "external monitor subprocess", "live SMED alert callbacks", "live metrics before finish", "no trial report or CSV", "raw result forwarding",
                                     "callback retry and idempotency", "SQLite persistence"],
                          "samples": 4, "closed_alerts": 1,
                          "temporary_service_stopped": True}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
