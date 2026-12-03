"""Temporary monitor deployments for integration tests, not production algorithms."""

import json
import os
from pathlib import Path

MONITOR = Path(os.environ.get("MONITOR_PROJECT_ROOT") or Path(__file__).resolve().parents[2] / "monitor").resolve()
HAS_MONITOR = (MONITOR / "src/monitor/agent_api.py").is_file() and (MONITOR / "configs/output_longrun.json").is_file()


def write_config(path, threshold=0.5, version="monitor-test-1"):
    path.write_text(json.dumps({"schema_version": 1, "config_version": version, "channels": {
        "gyro.x": {"algorithm": {"type": "smed", "params": {"query_length": 2, "reference_length": 2}},
                   "decision": {"type": "threshold", "threshold": threshold},
                   "rules": [{"type": "persistence", "min_consecutive": 1}]}
    }}))


def write_service(path, deployment):
    path.write_text(json.dumps({"schema_version": 1, "deployment_config": str(deployment),
                               "output_config": str(MONITOR / "configs/output_longrun.json"),
                               "output_mode": "longrun", "metrics_interval_seconds": 30,
                               "stale_after_seconds": 10, "raw_duration_seconds": 60}))


def samples(value=0.75):
    return [{"sensor": "gyroscope", "device_id": "gyro", "session_id": "worker-test", "seq": seq,
             "t_s": 1000 + seq / 10, "values": {"x": point}, "context": {}}
            for seq, point in enumerate((0, 0, 0, value))]
