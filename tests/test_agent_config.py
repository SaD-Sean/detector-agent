"""Agent/algorithm responsibility boundaries; requires the optional agent environment."""

from __future__ import annotations

from importlib.util import find_spec
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from monitor_support import HAS_MONITOR, samples, write_config, write_service

AVAILABLE = sys.version_info >= (3, 11) and find_spec("detector_agent") is not None
PROJECT = Path(__file__).resolve().parents[1]
if AVAILABLE:
    import asyncio
    from pydantic import ValidationError
    from detector_agent.models import AlgorithmDefinition, TaskRequest
    from detector_agent.service import Conflict, Manager, Task, post_report, registry
    from detector_agent.storage import Store


PRIVATE_FIELDS = {"parameters", "effective_parameters", "config_version", "algorithm_config_version", "parameter_schema"}


def payload(**changes):
    return {"experiment_id": "test", "algorithm_id": "smed", "inputs": [{
        "device_id": "gyro", "sensor": "gyroscope", "sample_rate_hz": 10,
        "channels": {"x": {"unit": "rad/s"}},
    }], **changes}


def definition():
    return AlgorithmDefinition(
        id="smed", version="1", factory="detector_adapters.monitor:Detector",
    )


@unittest.skipUnless(AVAILABLE, "requires detector-agent/.venv (Python 3.11+)")
class AgentConfigModelTests(unittest.TestCase):
    def test_platform_selects_algorithm_without_config(self):
        request = TaskRequest.model_validate(payload())
        self.assertEqual(request.algorithm_id, "smed")
        self.assertFalse(PRIVATE_FIELDS & request.model_dump().keys())
        schema = TaskRequest.model_json_schema()
        self.assertFalse(PRIVATE_FIELDS & schema["properties"].keys())
        self.assertIn("algorithm_id", schema["required"])

    def test_client_cannot_choose_parameters_version_factory_or_interpreter(self):
        for extra in ({"parameters": {}}, {"parameters": {"threshold": 999}},
                      {"config_version": "another"}, {"effective_parameters": {}},
                      {"algorithm_config_version": "another"},
                      {"factory": "other:Detector"}, {"python": "/bin/other"}, {"report_seconds": 1}):
            with self.subTest(extra=extra), self.assertRaises(ValidationError):
                TaskRequest.model_validate(payload(**extra))
        data = payload()
        del data["algorithm_id"]
        with self.assertRaises(ValidationError):
            TaskRequest.model_validate(data)

    def test_registry_has_no_parameter_or_config_version_fields(self):
        data = definition().model_dump()
        self.assertFalse(PRIVATE_FIELDS & data.keys())
        for field in PRIVATE_FIELDS:
            with self.subTest(field=field), self.assertRaises(ValidationError):
                AlgorithmDefinition.model_validate({**data, field: {}})

    def test_capabilities_only_advertise_routing_and_input_requirements(self):
        public = definition().public()
        self.assertEqual(public["configuration_owner"], "algorithm")
        self.assertFalse(PRIVATE_FIELDS & public.keys())
        for private in ("factory", "python"):
            self.assertNotIn(private, public)

    def test_local_registry_selects_factory_and_rejects_duplicate_ids(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)/"algorithms.json"
            path.write_text(json.dumps([definition().model_dump()]))
            self.assertEqual(registry(path)["smed"].factory, definition().factory)
            path.write_text(json.dumps([definition().model_dump()]*2))
            with self.assertRaisesRegex(ValueError, "重复 ID"):
                registry(path)
            path.write_text(json.dumps({"threshold": {}}))
            with self.assertRaisesRegex(ValueError, "数组"):
                registry(path)

    def test_example_files_follow_new_contract(self):
        request = TaskRequest.model_validate(json.loads(
            (PROJECT/"examples/task.json").read_text()))
        for path in (PROJECT/"configs/algorithms.json", PROJECT/"examples/algorithms.json"):
            self.assertIn(request.algorithm_id, registry(path))

    def test_control_environment_does_not_eagerly_import_monitor(self):
        self.assertEqual(registry(), {})
        adapter = find_spec("detector_adapters")
        self.assertIsNotNone(adapter)
        self.assertEqual(Path(adapter.origin).resolve().parent, PROJECT/"src/detector_adapters")
        self.assertEqual(definition().python, None)
        self.assertIsNone(find_spec("monitor"))


@unittest.skipUnless(AVAILABLE, "requires detector-agent/.venv (Python 3.11+)")
class AgentConfigLifecycleTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name)
        self.config = self.path/"deployment.json"
        self.service = self.path/"service.json"
        write_service(self.service, self.config)
        self.write_config(0.5, "algorithm-config-1")
        environment = patch.dict(os.environ, {
            "MONITOR_SERVICE_CONFIG": str(self.service),
            "MONITOR_OUTPUT_DIRECTORY": str(self.path/"monitor-outputs"),
        })
        environment.start()
        self.addCleanup(environment.stop)
        self.manager = Manager(self.path/"agent", algorithms={"smed": definition()})
        await self.manager.open()
        self.addAsyncCleanup(self.manager.close)

    def write_config(self, threshold, version):
        write_config(self.config, threshold, version)

    def artifact(self, task):
        return json.loads((self.path/"monitor-outputs"/task.id/"run.json").read_text())

    @staticmethod
    async def hold(task):
        await asyncio.Event().wait()

    async def test_creation_freezes_routing_and_inputs_but_contains_no_algorithm_config(self):
        original = TaskRequest.model_validate(payload())
        with patch.object(Task, "run", self.hold):
            created = self.manager.create(original)
        task = self.manager.active[created["task_id"]]
        self.manager.algorithms["smed"].version = "2.0"
        original.inputs[0].channels.clear()
        self.assertFalse(PRIVATE_FIELDS & created.keys())
        self.assertFalse(PRIVATE_FIELDS & self.manager.get(task.id).keys())
        self.assertEqual(task.definition.version, "1")
        self.assertEqual(set(task.devices["gyro"].spec.channels), {"x"})
        self.assertEqual(task.worker.context, {
            "task_id": task.id, "experiment_id": "test", "algorithm_id": "smed",
        })

    async def test_idempotent_retry_returns_existing_task_without_configuration_work(self):
        original = TaskRequest.model_validate(payload(idempotency_key="retry-key"))
        with patch.object(Task, "run", self.hold):
            created = self.manager.create(original)
            self.write_config(3, "algorithm-config-2")
            retry = self.manager.create(original)
        self.assertEqual(retry["task_id"], created["task_id"])
        self.assertFalse((self.path/"monitor-outputs").exists())
        with self.assertRaises(Conflict):
            self.manager.create(TaskRequest.model_validate(payload(experiment_id="changed", idempotency_key="retry-key")))

    async def test_archived_agent_database_contains_no_configuration_copy(self):
        request = TaskRequest.model_validate(payload(idempotency_key="persist-key"))
        with patch.object(Task, "run", self.hold):
            created = self.manager.create(request)
        await self.manager.cancel(created["task_id"])
        reader = Store(self.path/"agent")
        reader.open()
        try:
            archived = reader.task(created["task_id"])
            self.assertEqual(archived["status"], "cancelled")
            row = reader.by_key("persist-key")
            for field in ("request", "snapshot"):
                self.assertFalse(PRIVATE_FIELDS & json.loads(row[field]).keys())
        finally:
            reader.close()
        self.assertEqual(self.manager.create(request)["task_id"], created["task_id"])

    async def test_reports_do_not_include_configuration_and_monitor_body_is_unchanged(self):
        # Keep the live outbox unconfigured: this unit test must never send network traffic.
        task = Task(self.manager, TaskRequest.model_validate(payload()), definition())
        result = {"type": "alarm", "channel": "algorithm-chosen-name", "start_s": 1,
                  "end_s": 2, "custom": {"config_version": "algorithm-owned", "score": 3}}
        task.forward_results([result, {"type": "metrics", "peak_memory_mb": 12}])
        records = self.manager.store.results(task.id)
        self.assertEqual(len(records), 2)
        self.assertEqual(records[0]["result"], result)
        self.assertFalse(PRIVATE_FIELDS & records[0].keys())
        self.assertFalse(hasattr(task, "flush_window"))
        self.assertFalse(hasattr(task.devices["gyro"], "window"))
        stored = self.manager.store.db.execute("SELECT envelope FROM reports").fetchone()[0]
        self.assertFalse(PRIVATE_FIELDS & json.loads(stored).keys())
        self.assertEqual(task.events[0]["result"], result)
        self.assertTrue(self.manager.delivery_changed.is_set())
        row = dict(self.manager.store.db.execute("SELECT * FROM reports ORDER BY cursor").fetchone())
        row["callback_url"] = "http://unused.invalid"
        with patch("detector_agent.service.urlopen") as opened:
            opened.return_value.__enter__.return_value.read.return_value = b"{}"
            post_report(row, None)
        self.assertEqual(json.loads(opened.call_args.args[0].data), result)

    @unittest.skipUnless(HAS_MONITOR, "requires external monitor source (MONITOR_PROJECT_ROOT)")
    async def test_monitor_returns_alerts_and_metrics_without_trial_report(self):
        task = Task(self.manager, TaskRequest.model_validate(payload()), definition())
        try:
            await task.worker.prepare()
            results = await task.worker.detect(samples())
            self.assertEqual(results[0]["type"], "alert")
            self.assertEqual(results[0]["algorithm"], "smed")
            self.assertEqual(results[0]["kind"], "opened")
            prepared = self.artifact(task)
            self.assertEqual(prepared["configuration"]["channels"]["gyro.x"]["decision"]["threshold"], 0.5)
            self.assertEqual(prepared["task_id"], task.id)
            self.assertEqual(prepared["config_version"], "algorithm-config-1")
            self.assertFalse(PRIVATE_FIELDS & task.snapshot().keys())
            final = await task.worker.finish({"gyro": 3})
            self.assertEqual([r["type"] for r in final], ["alert", "metrics"])
            self.assertTrue(final[-1]["final"])
            self.assertEqual(list(self.path.rglob("*.csv")), [])
            self.assertEqual(self.artifact(task)["status"], "completed")
        finally:
            await task.worker.close()

    async def test_live_result_cache_is_byte_bounded_but_delivery_archive_is_complete(self):
        from detector_agent.service import EVENT_CACHE_BYTES
        task = Task(self.manager, TaskRequest.model_validate(payload()), definition())
        content = "x" * (1500 * 1024)
        task.forward_results([{"index": index, "content": content} for index in range(3)])
        self.assertLessEqual(task.event_bytes, EVENT_CACHE_BYTES)
        self.assertEqual([item["result"]["index"] for item in task.events], [1, 2])
        self.assertEqual(len(self.manager.store.results(task.id)), 3)

    @unittest.skipUnless(HAS_MONITOR, "requires external monitor source (MONITOR_PROJECT_ROOT)")
    async def test_new_monitor_instance_loads_changed_config_without_mutating_running_one(self):
        first = Task(self.manager, TaskRequest.model_validate(payload()), definition())
        second = Task(self.manager, TaskRequest.model_validate(payload()), definition())
        try:
            await first.worker.prepare()
            self.write_config(3, "algorithm-config-2")
            await second.worker.prepare()
            self.assertEqual((await first.worker.detect(samples()))[0]["kind"], "opened")
            self.assertEqual(await second.worker.detect(samples()), [])
            self.assertEqual(self.artifact(first)["config_version"], "algorithm-config-1")
            self.assertEqual(self.artifact(second)["config_version"], "algorithm-config-2")
            await first.worker.finish({"gyro": 3})
            await second.worker.finish({"gyro": 3})
        finally:
            await first.worker.close()
            await second.worker.close()

    @unittest.skipUnless(HAS_MONITOR, "requires external monitor source (MONITOR_PROJECT_ROOT)")
    async def test_invalid_algorithm_configuration_fails_in_algorithm_prepare(self):
        data = json.loads(self.config.read_text())
        data["channels"]["gyro.x"]["algorithm"]["params"]["query_length"] = 0
        self.config.write_text(json.dumps(data))
        task = Task(self.manager, TaskRequest.model_validate(payload()), definition())
        try:
            with self.assertRaisesRegex(RuntimeError, "query_length"):
                await task.worker.prepare()
            self.assertFalse((self.path/"monitor-outputs").exists())
        finally:
            await task.worker.close()

    @unittest.skipUnless(HAS_MONITOR, "requires external monitor source (MONITOR_PROJECT_ROOT)")
    async def test_monitor_preparation_refuses_unknown_channels(self):
        request = payload()
        request["inputs"][0]["channels"]["unknown"] = {}
        task = Task(self.manager, TaskRequest.model_validate(request), definition())
        try:
            with self.assertRaisesRegex(RuntimeError, "no deployed configuration"):
                await task.worker.prepare()
            self.assertFalse((self.path/"monitor-outputs").exists())
        finally:
            await task.worker.close()

    @unittest.skipUnless(HAS_MONITOR, "requires external monitor source (MONITOR_PROJECT_ROOT)")
    async def test_idle_poll_and_cancellation_are_delegated_to_monitor(self):
        settings = json.loads(self.service.read_text())
        settings["metrics_interval_seconds"] = 0.01
        self.service.write_text(json.dumps(settings))
        task = Task(self.manager, TaskRequest.model_validate(payload()), definition())
        try:
            await task.worker.prepare()
            await asyncio.sleep(0.02)
            results = await task.worker.poll()
            self.assertEqual(results[0]["type"], "metrics")
            self.assertEqual(results[0]["processed_channel_points"], 0)
            self.assertFalse(results[0]["final"])
        finally:
            await task.worker.close()
        saved = self.artifact(task)
        self.assertEqual(saved["status"], "interrupted")
        self.assertNotIn("csv_path", saved)
        self.assertEqual(list(self.path.rglob("*.csv")), [])

    async def test_legacy_query_masks_old_copies_without_deleting_historical_data(self):
        request = TaskRequest.model_validate(payload(idempotency_key="legacy-key"))
        with patch.object(Task, "run", self.hold):
            created = self.manager.create(request)
        await self.manager.cancel(created["task_id"])
        row = self.manager.store.by_key("legacy-key")
        legacy = {**json.loads(row["snapshot"]), "effective_parameters": {"threshold": 42},
                  "algorithm_config_version": "old"}
        encoded = json.dumps(legacy)
        self.manager.store.db.execute("UPDATE tasks SET snapshot=? WHERE id=?", (encoded, created["task_id"]))
        self.assertFalse(PRIVATE_FIELDS & self.manager.get(created["task_id"]).keys())
        self.assertFalse(PRIVATE_FIELDS & self.manager.store.tasks(1)[0].keys())
        self.assertEqual(self.manager.store.by_key("legacy-key")["snapshot"], encoded)

    async def test_legacy_report_queries_and_callbacks_mask_old_configuration(self):
        task = Task(self.manager, TaskRequest.model_validate(payload()), definition())
        envelope = {"report": {"report_id": "legacy", "predictions": [{"channel": "parameters"}]},
                    "algorithm_config_version": "old", "effective_parameters": {"threshold": 42}}
        self.manager.store.add_report(task, envelope)
        self.assertFalse(PRIVATE_FIELDS & self.manager.store.reports(task.id)[0].keys())
        row = {"envelope": json.dumps(envelope), "callback_format": "agent_v1", "callback_url": "http://unused.invalid"}
        with patch("detector_agent.service.urlopen") as opened:
            opened.return_value.__enter__.return_value.read.return_value = b"{}"
            post_report(row, None)
        sent = json.loads(opened.call_args.args[0].data)
        self.assertFalse(PRIVATE_FIELDS & sent.keys())
        self.assertEqual(sent["report"]["predictions"][0]["channel"], "parameters")
