"""Thin call bridge to the separate monitor project; no detection business logic."""

import importlib
import os
from pathlib import Path
import sys


class Detector:
    def __init__(self):
        project = Path(os.environ.get("MONITOR_PROJECT_ROOT") or Path(__file__).resolve().parents[3] / "monitor")
        source = project.resolve() / "src"
        if not (source / "monitor/agent_api.py").is_file():
            raise RuntimeError(f"monitor callable entry is missing: {source / 'monitor/agent_api.py'}")
        sys.path.insert(0, str(source))
        try:
            self.backend = importlib.import_module("monitor.agent_api").Detector()
        finally:
            sys.path.remove(str(source))

    def prepare(self, context, inputs):
        return self.backend.prepare(context, inputs)

    def process(self, samples):
        return self.backend.process(samples)

    def poll(self):
        return self.backend.poll()

    def finish(self, final_seq):
        return self.backend.finish(final_seq)

    def close(self):
        return self.backend.close()
