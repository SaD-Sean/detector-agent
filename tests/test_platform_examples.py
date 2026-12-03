"""Public handoff examples are valid protocol objects, not detection code."""

from collections import OrderedDict
from contextlib import redirect_stdout
from importlib.util import module_from_spec, spec_from_file_location
import io
import json
from pathlib import Path
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

from detector_agent.models import TaskRequest


ROOT = Path(__file__).resolve().parents[1]


def load_example(name):
    spec = spec_from_file_location(name, ROOT / "examples" / (name + ".py"))
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


client = load_example("platform_client")
receiver = load_example("callback_receiver")


class PlatformExampleTests(unittest.TestCase):
    def test_task_template_is_valid_without_detection_parameters(self):
        task = TaskRequest.model_validate(json.loads((ROOT / "examples/task.json").read_text()))
        self.assertEqual(task.udp_port, 0)
        self.assertEqual(task.algorithm_id, "smed")

    def test_synthetic_udp_preserves_declared_device_and_channels(self):
        device = {"sensor": "temperature", "device_id": "thermal-1", "sample_rate_hz": 10,
                  "session_id": "sample-session", "channels": {"reading": {"unit": "K"}}}
        raw = client.make_packet(device, "stream", 12, 1000)
        self.assertLessEqual(len(raw), 1200)
        packet = json.loads(raw)
        self.assertEqual(packet["packet_seq"], 12)
        row = packet["samples"][0]
        self.assertEqual(row["device_id"], "thermal-1")
        self.assertEqual(row["seq"], 12)
        self.assertEqual(row["t_s"], 1001.2)
        self.assertEqual(row["unit"], "K")
        self.assertEqual(set(row["values"]), {"reading"})
        self.assertEqual(row["context"], {})

    def test_oversized_example_packet_is_not_sent(self):
        device = {"sensor": "sensor", "device_id": "device", "sample_rate_hz": 10,
                  "session_id": "session", "channels": {"x" * 120 + str(i): {} for i in range(64)}}
        with self.assertRaisesRegex(ValueError, "1200"):
            client.make_packet(device, "stream", 0, 1000)

    def test_callback_fixtures_have_agent_envelope_and_native_results(self):
        for kind in ("alert", "metrics"):
            body = json.loads((ROOT / "examples" / ("callback_" + kind + ".agent_v1.json")).read_text())
            self.assertEqual(body["protocol_version"], "1.0")
            self.assertEqual(body["algorithm_id"], "smed")
            self.assertEqual(body["result"]["type"], kind)
            self.assertNotIn("parameters", body)
            json.dumps(body, allow_nan=False)


class CallbackReceiverTests(unittest.TestCase):
    def handler(self, payload, *, token=None, authorization=None, key="delivery-1", server=None):
        handler = object.__new__(receiver.CallbackHandler)
        data = json.dumps(payload).encode("utf-8")
        handler.path = "/results"
        handler.headers = {"Content-Length": str(len(data))}
        if key is not None:
            handler.headers["Idempotency-Key"] = key
        if authorization is not None:
            handler.headers["Authorization"] = authorization
        handler.rfile = io.BytesIO(data)
        handler.server = server or SimpleNamespace(callback_token=token, delivery_ids=OrderedDict(),
                                                   delivery_lock=threading.Lock())
        handler.reply = Mock()
        return handler

    def test_raw_and_enveloped_results_are_accepted_unchanged(self):
        for body in ({"type": "alert", "kind": "opened"},
                     {"task_id": "t", "result": {"type": "metrics", "final": False}}):
            handler = self.handler(body)
            with redirect_stdout(io.StringIO()) as output:
                handler.do_POST()
            handler.reply.assert_called_once_with(200, {"accepted": True, "duplicate": False})
            self.assertEqual(json.loads(output.getvalue())["payload"], body)

    def test_duplicate_returns_success_without_printing_again(self):
        first = self.handler({"type": "alert"})
        second = self.handler({"type": "alert"}, server=first.server)
        with redirect_stdout(io.StringIO()) as output:
            first.do_POST()
            second.do_POST()
        self.assertEqual(len(output.getvalue().splitlines()), 1)
        second.reply.assert_called_once_with(200, {"accepted": True, "duplicate": True})

    def test_authentication_is_checked_before_accepting(self):
        handler = self.handler({}, token="development-token")
        handler.do_POST()
        self.assertEqual(handler.reply.call_args.args[0], 401)
        self.assertEqual(len(handler.server.delivery_ids), 0)
        handler = self.handler({}, token="development-token", authorization="Bearer development-token")
        with redirect_stdout(io.StringIO()):
            handler.do_POST()
        self.assertEqual(handler.reply.call_args.args[0], 200)

    def test_missing_delivery_key_and_invalid_json_are_rejected(self):
        for body, key in (({}, None), ([1], "key"), ({"value": float("nan")}, "key")):
            handler = self.handler(body, key=key)
            handler.do_POST()
            self.assertEqual(handler.reply.call_args.args[0], 400)

    def test_deduplication_cache_is_bounded(self):
        handler = self.handler({}, key="new-key")
        handler.server.delivery_ids.update((str(i), None) for i in range(4096))
        with redirect_stdout(io.StringIO()):
            handler.do_POST()
        self.assertEqual(len(handler.server.delivery_ids), 4096)
        self.assertNotIn("0", handler.server.delivery_ids)
        self.assertIn("new-key", handler.server.delivery_ids)
