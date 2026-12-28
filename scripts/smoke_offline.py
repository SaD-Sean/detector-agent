"""Non-persistent initialization, validation and detection on synthetic data."""
import argparse
import json
import random
import uuid

from websockets.sync.client import connect
from detector_agent.offline import protocol as p


def smoke(url):
    source = random.Random(7)
    origin = 1700000000000000000
    name = "channel_41"

    def task(kind, n=0, **options):
        stream = uuid.uuid4().hex
        if n:
            options["channels"] = [dict(channel_id=name, data_type="float32",
                                        semantic_type="continuous", sample_count=n)]
        with connect(url, proxy=None, compression=None, open_timeout=5) as ws:
            ws.send(p.text(dict(type=kind, stream_id=stream, protocol=1, algorithm_id="smed",
                                system_version="1", **options)))
            ack = json.loads(ws.recv(timeout=20))
            assert ack["stream_id"] == stream, ack
            if not n:
                return ack
            assert ack["type"] == "ready", ack
            calibration = kind == "initialize"
            for batch, pos in enumerate(range(0, n, 8192)):
                rows = [(origin + i + (0 if calibration else 10000),
                         source.random() + (5 if not calibration and 33 <= i < 38 else 0))
                        for i in range(pos, min(pos+8192, n))]
                header = dict(type="calibration_data" if calibration else "data",
                              stream_id=stream, channel_id=name, batch_id=batch)
                ws.send(p.encode_input(header, "float32", rows))
                if calibration:
                    progress = json.loads(ws.recv(timeout=10))
                    assert progress["type"] == "progress" and progress["batch_id"] == batch, progress
                    continue
                response = ws.recv(timeout=20)
                alerts = []
                while isinstance(response, str):
                    item = json.loads(response)
                    assert item["type"] == "events", item
                    alerts.extend(item["items"])
                    response = ws.recv(timeout=10)
                h, body = p.unpack(response)
                assert h["type"] == "result" and h["batch_id"] == batch
                assert h["event_count"] == len(alerts)
                assert [t for t, _, _ in p.OUTPUT.iter_unpack(body)] == [t for t, _ in rows]
            ws.send(p.text(dict(type="finish", stream_id=stream)))
            return json.loads(ws.recv(timeout=30))

    assert task("capabilities")["encoding"] == "ns-le-v1"
    initial = task("initialize", 10000)
    assert initial["status"] == "ready", initial
    cfg = initial["configuration"]
    validated = task("validate_config", configuration=cfg)
    assert validated["type"] == "validated" and validated["config_sha256"] == cfg["sha256"]
    final = task("start", 8200, configuration=cfg)
    assert final["type"] == "completed" and final["channels"][name]["scored"] == 8186, final
    print("Offline WebSocket smoke passed", final["channels"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("url", help="ws://host:8101/v1/offline")
    smoke(parser.parse_args().url)
