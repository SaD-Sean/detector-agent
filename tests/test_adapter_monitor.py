"""The adapter delegates; it does not implement a detector or load its config."""

import ast
import importlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from detector_adapters.monitor import Detector


class AdapterBridgeTests(unittest.TestCase):
    def test_every_operation_is_forwarded_unchanged(self):
        backend = Mock()
        with patch("detector_adapters.monitor.Path.is_file", return_value=True), \
                patch("detector_adapters.monitor.importlib.import_module") as load:
            load.return_value.Detector.return_value = backend
            adapter = Detector()
        context, inputs, rows, final = {"task_id": "t"}, [{"device_id": "d"}], [{"value": 3}], {"d": 1}
        for name, args in (("prepare", (context, inputs)), ("process", (rows,)), ("poll", ()),
                           ("finish", (final,)), ("close", ())):
            method = getattr(backend, name)
            expected = method.return_value
            self.assertIs(getattr(adapter, name)(*args), expected)
            method.assert_called_once_with(*args)

    def test_no_detector_or_private_configuration_is_bundled(self):
        folder = Path(importlib.import_module("detector_adapters").__file__).parent
        self.assertEqual({p.name for p in folder.glob("*.py")}, {"__init__.py", "monitor.py"})
        self.assertEqual(list(folder.glob("*.json")), [])
        tree = ast.parse((folder / "monitor.py").read_text())
        detector = next(n for n in tree.body if isinstance(n, ast.ClassDef))
        for node in detector.body:
            if isinstance(node, ast.FunctionDef) and node.name != "__init__":
                self.assertEqual(len(node.body), 1)
                self.assertIsInstance(node.body[0], ast.Return)

    def test_missing_monitor_fails_instead_of_falling_back_to_demo(self):
        with tempfile.TemporaryDirectory() as root, patch.dict("os.environ", {"MONITOR_PROJECT_ROOT": root}):
            with self.assertRaisesRegex(RuntimeError, "monitor callable entry is missing"):
                Detector()
