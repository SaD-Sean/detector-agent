"""Loopback integration tests with real, isolated Monitor instances."""
import json
import os
from pathlib import Path
import random
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from websockets.sync.client import connect
from websockets.sync.server import serve
from websockets.exceptions import InvalidStatus

from detector_agent.__main__ import handle, authorize
from detector_agent.offline import protocol as p, service

STREAM = "offline-demo"
BASE = 1700000000000000000
META = dict(channel_id="channel_41", data_type="float32", semantic_type="unknown")


def send(ws, kind, **kw):
    ws.send(p.text(dict(type=kind, protocol=1, stream_id=STREAM, algorithm_id="smed",
                        system_version="1", **kw)))


def recv(ws, expected):
    msg = json.loads(ws.recv(timeout=10))
    assert msg["type"] == expected and msg["stream_id"] == STREAM, msg
    return msg


def block(ws, rows, seq=0, kind="data", meta=META):
    ws.send(p.encode_input(dict(type=kind, stream_id=STREAM, batch_id=seq,
                                channel_id=meta["channel_id"]), meta["data_type"], rows))


def manual():
    return p.envelope(dict(schema_version=1, config_version="V1", channels={"channel_41": dict(
        algorithm=dict(type="smed", params=dict(query_length=2, reference_length=2, stride=1)),
        decision=dict(type="threshold", threshold=0.1), rules=[])}))


class OfflineWebSocket(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        root = os.environ.get("MONITOR_PROJECT_ROOT", str(Path.cwd().parent / "monitor"))
        env = patch.dict(os.environ, MONITOR_PROJECT_ROOT=root, MONITOR_OUTPUT_DIRECTORY=tmp.name)
        env.start()
        cls.addClassCleanup(env.stop)
        server = serve(handle, "127.0.0.1", 0, process_request=authorize, origins=[None],
                       compression=None, max_queue=8)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        cls.addClassCleanup(server.shutdown)
        cls.url = f"ws://127.0.0.1:{server.socket.getsockname()[1]}"

    def ws(self, path="/v1/offline", **kw):
        return connect(self.url + path, proxy=None, compression=None, **kw)

    def start(self, ws, n, cfg=None):
        send(ws, "start", configuration=cfg or manual(), channels=[dict(META, sample_count=n)])
        return recv(ws, "ready")

    def test_capabilities_paths_origins(self):
        with self.ws() as ws:
            send(ws, "capabilities")
            self.assertEqual(recv(ws, "capabilities")["max_batch"], 8192)
        for path, kw in (("/v1/bogus", {}), ("/v1/offline", dict(origin="https://example.com"))):
            with self.assertRaises(InvalidStatus):
                self.ws(path, **kw)

    def test_default_config_and_offline_timing(self):
        with self.ws() as ws:
            send(ws, "get_configuration", channels=[META])
            answer = recv(ws, "configuration")
        cfg = {k: answer[k] for k in ("format", "content", "sha256")}
        cfg.update(id="snapshot", version="V8")
        with self.ws() as ws:
            send(ws, "validate_config", configuration=cfg)
            check = recv(ws, "validated")
            self.assertGreater(check["inputs"]["channel_41"]["history_samples"], 0)
            self.assertTrue(check["parameters"])
        with self.ws() as ws:
            self.start(ws, 20, cfg)
            block(ws, [(BASE+i, 0.) for i in range(20)])
            p.unpack(ws.recv(timeout=10))
            send(ws, "finish")
            end = recv(ws, "completed")
            self.assertEqual(end["config_version"], "V8")
            self.assertGreaterEqual(end["init_ms"], 0)
            self.assertGreater(end["compute_ms"], 0)

    def test_calibrate_then_validate_and_run(self):
        rng = random.Random(101)
        rows = [(BASE+i, rng.random()) for i in range(1300)]
        flat = dict(META, channel_id="flat")
        with self.ws() as ws:
            send(ws, "initialize", channels=[dict(m, sample_count=len(rows)) for m in (META, flat)])
            recv(ws, "ready")
            for i in range(2):
                block(ws, rows[i*650:(i+1)*650], i, "calibration_data")
                self.assertEqual(recv(ws, "progress")["received"], 650*(i+1))
                block(ws, [(t, 0) for t, x in rows[i*650:(i+1)*650]], i, "calibration_data", flat)
                recv(ws, "progress")
            send(ws, "finish")
            result = recv(ws, "configuration")
            self.assertEqual(result["status"], "partial")
            self.assertEqual(result["reports"]["flat"]["status"], "degenerate")
            cfg = result["configuration"]
        with self.ws() as ws:
            send(ws, "validate_config", configuration=cfg)
            self.assertEqual(recv(ws, "validated")["config_sha256"], cfg["sha256"])
        with self.ws() as ws:
            self.start(ws, 16, cfg)
            block(ws, [(BASE+2000+i, 0) for i in range(14)])
            h, data = p.unpack(ws.recv(timeout=5))
            self.assertEqual(h["type"], "result")
            self.assertEqual([r[2] for r in p.OUTPUT.iter_unpack(data)], [0]*14)
            block(ws, [(BASE+2014, 10), (BASE+2015, 10)], 1)
            self.assertEqual(recv(ws, "events")["items"][0]["start_ns"], str(BASE+2015))
            h, data = p.unpack(ws.recv(timeout=5))
            self.assertEqual([r[2] for r in p.OUTPUT.iter_unpack(data)], [1, 3])
            send(ws, "finish")
            done = recv(ws, "completed")
            self.assertTrue(done["input_complete"])
            self.assertEqual(done["events"][0]["end_ns"], str(BASE+2015))
        with self.ws() as ws:
            self.start(ws, 1, cfg)
            block(ws, rows[:1])
            self.assertIn("overlaps", recv(ws, "error")["message"])

    def test_bad_config_incomplete_order_and_binary(self):
        with self.ws() as ws:
            send(ws, "validate_config", configuration=dict(manual(), sha256="bad"))
            self.assertEqual(recv(ws, "error")["code"], "invalid_task")
        for case in ("order", "timestamp", "incomplete", "truncated"):
            with self.ws() as ws:
                self.start(ws, 2)
                if case == "order":
                    block(ws, [(1, 0)], 1)
                elif case == "timestamp":
                    block(ws, [(1, 0), (1, 0)])
                elif case == "truncated":
                    ws.send(b"bad")
                else:
                    send(ws, "finish")
                recv(ws, "error")

    def test_missing_value_and_final_counts(self):
        with self.ws() as ws:
            self.start(ws, 6)
            block(ws, [(i, v) for i, v in enumerate([0, 0, 0, 1, None, 2])])
            self.assertEqual(recv(ws, "events")["items"][-1]["reason"], "missing_value")
            _, data = p.unpack(ws.recv(timeout=5))
            self.assertEqual([r[2] for r in p.OUTPUT.iter_unpack(data)], [0, 0, 0, 3, 4, 0])
            send(ws, "finish")
            self.assertEqual(recv(ws, "completed")["channels"]["channel_41"]["missing"], 1)

    def test_exclusive_cancel_disconnect(self):
        with self.ws() as ws:
            self.start(ws, 1)
            with self.ws() as other:
                send(other, "start", configuration=manual(), channels=[dict(META, sample_count=1)])
                self.assertEqual(recv(other, "error")["code"], "busy")
            send(ws, "cancel")
            self.assertEqual(recv(ws, "cancelled")["reason"], "cancelled")
        with self.ws() as ws:
            self.start(ws, 1)
        for _ in range(100):
            if service.gate.active is None:
                break
            time.sleep(0.02)
        self.assertIsNone(service.gate.active)

    def test_live_session_preempts_offline_but_config_read_does_not(self):
        with self.ws() as ws:
            self.start(ws, 1)
            with self.ws("/v1/stream") as reader:
                send(reader, "get_configuration")
                recv(reader, "configuration")
            with self.ws("/v1/stream") as online:
                send(online, "start", inputs=[dict(sensor="gyroscope", device_id="gyroscope",
                     sample_rate_hz=10, channels={"x": dict(unit="rad/s")})],
                     configuration=self.read_default())
                recv(online, "ready")
                self.assertEqual(recv(ws, "cancelled")["reason"], "online_priority")
                with self.ws() as other:
                    send(other, "initialize", channels=[dict(META, sample_count=1)])
                    self.assertEqual(recv(other, "error")["code"], "busy")
                send(online, "telemetry", samples=[dict(device_id="gyroscope", sensor="gyroscope",
                    session_id="s", seq=0, t_s=1700000000, values={"x": 0}, context={})])
                send(online, "finish", final_seq={"gyroscope": 0})
                while True:
                    msg = json.loads(online.recv(timeout=5))
                    if msg["type"] == "completed":
                        break
                    self.assertEqual(msg["type"], "results")
                self.assertTrue(msg["input_complete"])

    def read_default(self):
        with self.ws("/v1/stream") as ws:
            send(ws, "get_configuration")
            cfg = recv(ws, "configuration")
            return dict(content=cfg["content"], sha256=cfg["sha256"], id="test", version="V1", format="json")

    def test_cancel_while_processing_and_reclaim_slot(self):
        doc = json.loads(manual()["content"])
        params = doc["channels"]["channel_41"]["algorithm"]["params"]
        params.update(query_length=128, reference_length=620)
        with self.ws() as ws:
            self.start(ws, 8192, p.envelope(doc))
            block(ws, [(t, 1) for t in range(8192)])
            send(ws, "cancel")
            self.assertFalse(recv(ws, "cancelled")["input_complete"])
        with self.ws() as ws:
            self.start(ws, 1)
            send(ws, "cancel")
            recv(ws, "cancelled")

    def test_limits_and_unsupported_storage(self):
        for meta in [dict(META, sample_count=100001), dict(META, sample_count=1, data_type="boolean")]:
            with self.ws() as ws:
                send(ws, "initialize", channels=[meta])
                recv(ws, "error")
        doc = json.loads(manual()["content"])
        doc["channels"]["channel_41"]["algorithm"]["params"]["reference_length"] = 4097
        with self.ws() as ws:
            send(ws, "validate_config", configuration=p.envelope(doc))
            recv(ws, "error")

    def test_codec_exact_int64_and_uint64(self):
        for dtype, value in (("uint64", 2**64-1), ("int64", -2**63), ("int32", -99),
                             ("uint32", 2**32-1), ("float32", 1.25), ("float64", 0.25)):
            rows = [(BASE, value), (BASE+1, None)]
            _, data = p.unpack(p.encode_input({}, dtype, rows))
            self.assertEqual(list(p.decode_input(data, dtype, 2)), rows)
