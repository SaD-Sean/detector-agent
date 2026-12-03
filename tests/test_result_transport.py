"""The agent transports opaque results; only adapters interpret telemetry."""

import asyncio
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import AsyncMock, patch

from detector_agent.models import AlgorithmDefinition, FinishRequest, TaskRequest
from detector_agent.runtime import Worker
from detector_agent.service import Manager, post_report
from detector_agent.storage import Store


class ResultContractTests(unittest.TestCase):
    def test_transport_only_checks_json_object_list(self):
        for results in ([], [{}, {"unrelated": [1, None, "x"]}]):
            self.assertEqual(Worker.results({"results": results}), results)
        for results in (None, {}, [1], [None], [{"score": float("nan")}], [{"score": float("inf")}]):
            with self.subTest(results=results), self.assertRaises(ValueError):
                Worker.results({"results": results})

    def test_raw_callbacks_never_rewrite_algorithm_fields(self):
        payload = {"config_version": "algorithm-specified", "predictions": [{"channel": "x", "start_s": 7}],
                   "report_id": "do-not-replace", "metrics": {"cpu": 1.2}}
        for format in ("raw", "monitor_v1", "agent_v1"):
            envelope = {"task_id": "t", "result": payload}
            row = {"envelope": json.dumps(envelope), "callback_format": format, "callback_url": "http://unused.invalid"}
            with patch("detector_agent.service.urlopen") as opened:
                opened.return_value.__enter__.return_value.read.return_value = b"{}"
                post_report(row, None)
            self.assertEqual(json.loads(opened.call_args.args[0].data), envelope if format == "agent_v1" else payload)


class ResultLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def wait_for(self, predicate):
        async with asyncio.timeout(5):
            while not predicate():
                if self.task.status == "failed":
                    self.fail(self.task.error)
                await asyncio.sleep(0.01)

    async def test_zero_many_and_finish_results_survive_archival_without_agent_reports(self):
        class Transport:
            def get_extra_info(self, name):
                return ("127.0.0.1", 18001)

            def close(self):
                pass

        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {
            "PYTHONPATH": str(Path(__file__).parent),
        }), patch.object(asyncio.get_running_loop(), "create_datagram_endpoint",
                         new=AsyncMock(return_value=(Transport(), None))):
            manager = Manager(directory, algorithms={"fixture": AlgorithmDefinition(
                id="fixture", version="1", factory="fixture_detector:Detector")}, udp_host="127.0.0.1")
            await manager.open()
            try:
                created = manager.create(TaskRequest.model_validate({
                    "experiment_id": "transport", "algorithm_id": "fixture",
                    "inputs": [{"device_id": "d", "sensor": "sensor", "sample_rate_hz": 10,
                                "channels": {"x": {}}}],
                }))
                self.task = manager.active[created["task_id"]]
                await self.wait_for(lambda: self.task.status == "ready")

                def receive(seq, stamp):
                    sample = {"sensor": "sensor", "device_id": "d", "session_id": "s", "seq": seq,
                              "t_s": stamp, "values": {"x": 1}, "unit": "V", "custom": {"preserved": True},
                              "context": {"reference": 123, "measurement_status": "dropout"}}
                    self.task.receive(json.dumps({"v": 1, "stream_id": "stream", "packet_seq": seq,
                                                  "samples": [sample]}).encode())
                    return sample

                first = receive(0, 1000)
                await self.wait_for(lambda: self.task.devices["d"].processed == 1)
                self.assertEqual(manager.store.results(self.task.id), [])
                # A different algorithm may accept irregular timestamps; the agent must not impose a detection policy.
                second = receive(1, 1000.37)
                await self.wait_for(lambda: self.task.devices["d"].processed == 2)
                records = manager.store.results(self.task.id)
                self.assertEqual([r["result"]["type"] for r in records], ["alarm", "metrics"])
                self.task.finish(FinishRequest(final_seq={"d": 1}, drain_seconds=0))
                await self.task.job
                self.assertEqual(self.task.status, "completed")
                records = manager.store.results(self.task.id)
                self.assertEqual(len(records), 3)
                self.assertEqual(records[-1]["result"], {"type": "summary", "final_seq": {"d": 1},
                                                        "samples": [first, second]})
                self.assertTrue(manager.get(self.task.id)["input_complete"])
                # Result pagination and its delivery identity do not depend on report_id or any sample count.
                self.assertEqual(len(manager.store.results(self.task.id, records[0]["cursor"])), 2)
            finally:
                await manager.close()
            reader = Store(directory)
            reader.open()
            try:
                self.assertEqual(reader.results(self.task.id)[-1]["result"]["samples"], [first, second])
            finally:
                reader.close()


class DeliveryLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def test_shutdown_after_delivery_wakeup_does_not_hang(self):
        with tempfile.TemporaryDirectory() as directory:
            manager = Manager(directory)
            await manager.open()
            await asyncio.sleep(0)
            manager.delivery_changed.set()
            await asyncio.wait_for(manager.close(), 1)
            self.assertTrue(manager.delivery_job.done())
