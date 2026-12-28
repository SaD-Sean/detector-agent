"""One offline task per spawned process. No access to live detector state."""
import logging
from time import perf_counter
import hashlib
import os
from pathlib import Path
import sys

from . import protocol as p
from .protocol import require


def events(items):
    return [dict(e, start_ns=str(e["start_ns"]),
                 end_ns=None if e["end_ns"] is None else str(e["end_ns"])) for e in items]


class Task:
    def __init__(self, msg):
        begin = perf_counter()
        self.compute_ms = 0
        root = Path(os.getenv("MONITOR_PROJECT_ROOT") or Path.cwd().parent / "monitor")
        sys.path.insert(0, str(root.resolve() / "src"))
        from monitor.offline_api import OfflineDetector, checked_rows
        from monitor.initialization import initialize
        from monitor.offline_api import default_configuration, describe_configuration
        self.initialize = initialize
        self.checked = checked_rows
        self.stream = msg["stream_id"]
        self.operation = msg["type"]
        require(msg["algorithm_id"] == "smed" and msg["system_version"] == "1",
                "unsupported detection system")
        self.calibrating = self.operation == "initialize"
        self.digest = None
        if self.operation == "get_configuration":
            channels = msg["channels"]
            require(isinstance(channels,list) and 1 <= len(channels) <= p.MAX_CHANNELS,"invalid channels")
            names = [p.identifier(c["channel_id"]) for c in channels]
            require(len(set(names)) == len(names), "duplicate channel")
            doc = default_configuration(names)
            raw = p.text(doc)
            self.default = dict(format="json",content=raw,sha256=hashlib.sha256(raw.encode()).hexdigest(),
                                **describe_configuration(doc))
            return
        if not self.calibrating:
            config = p.deployment(msg["configuration"])
            self.digest = msg["configuration"]["sha256"]
            self.detector = OfflineDetector(config)
            if self.operation == "validate_config":
                self.description = describe_configuration(config)
                return
        channels = msg["channels"]
        require(isinstance(channels, list) and 1 <= len(channels) <= p.MAX_CHANNELS,
                "invalid channels")
        self.meta, self.counts, self.sequence, self.last = {}, {}, {}, {}
        self.data = {}
        if self.calibrating:
            self.version = p.identifier(msg.get("config_version", "V1"))
            self.limit = msg.get("sample_limit", 10000)
            require(type(self.limit) is int and 1 <= self.limit <= p.MAX_CALIBRATION,
                    "invalid sample_limit")
        for info in channels:
            name = p.identifier(info["channel_id"])
            require(name not in self.meta, "duplicate channel")
            require(info["data_type"] in p.INPUT, "unsupported storage type")
            require(info.get("semantic_type", "unknown") in ("unknown", "continuous", "discrete"),
                    "unsupported SMED semantics")
            n = info["sample_count"]
            require(type(n) is int and 1 <= n <= 2**63-1, "invalid sample_count")
            if self.calibrating:
                require(n <= p.MAX_CALIBRATION, "calibration too large")
                self.data[name] = bytearray()
            else:
                require(name in config["channels"], "unconfigured channel")
            self.meta[name] = info
            self.counts[name] = self.sequence[name] = 0

        self.init_ms = (perf_counter()-begin)*1000

    def message(self, kind, **fields):
        return p.text(dict(type=kind, stream_id=self.stream, **fields))

    def ready(self):
        if self.operation == "get_configuration":
            return [self.message("configuration",protocol=1,algorithm_id="smed",system_version="1",**self.default)], True
        ack = dict(protocol=1, config_sha256=self.digest)
        if self.operation == "validate_config":
            return [self.message("validated", **ack, **self.description)], True
        return [self.message("ready", max_batch=p.MAX_BATCH, **ack)], False

    def block(self, data):
        header, body = p.unpack(data)
        name = header["channel_id"]
        require(header["stream_id"] == self.stream and name in self.meta, "stream or channel mismatch")
        kind = "calibration_data" if self.calibrating else "data"
        require(header["type"] == kind, "wrong block type")
        seq, n = header["batch_id"], header["count"]
        require(type(seq) is int and seq == self.sequence[name], "unexpected batch_id")
        require(type(n) is int and 1 <= n <= p.MAX_BATCH, "invalid block count")
        info = self.meta[name]
        total = self.counts[name] + n
        require(total <= info["sample_count"], "too many samples")
        dtype = info["data_type"]
        rows = p.decode_input(body, dtype, n)
        ack = dict(channel_id=name, batch_id=seq, count=n, received=total)
        if self.calibrating:
            # Store only bounded packed bytes. Decode one channel at a time at finish.
            for timestamp, _ in self.checked(rows, self.last.get(name)):
                self.last[name] = timestamp
            self.data[name].extend(body)
            replies = [self.message("progress", **ack)]
        else:
            begin = perf_counter()
            result = self.detector.process_batch(name, rows)
            self.compute_ms += (perf_counter()-begin)*1000
            alerts = events(result["events"])
            replies = [self.message("events", items=alerts[i:i+128], **ack)
                       for i in range(0, len(alerts), 128)]
            replies.append(p.encode_result(dict(type="result", stream_id=self.stream,
                                                event_count=len(alerts), **ack), result))
        self.sequence[name] += 1
        self.counts[name] = total
        return replies

    def calibration_rows(self, name):
        return p.decode_input(self.data[name], self.meta[name]["data_type"], self.counts[name])

    def finish(self, msg):
        require(msg["stream_id"] == self.stream and msg["type"] == "finish", "expected finish")
        require(all(self.counts[k] == v["sample_count"] for k, v in self.meta.items()),
                "incomplete input")
        if self.calibrating:
            result = self.initialize(self.meta.values(),
                                     {k: self.calibration_rows(k) for k in self.meta},
                                     config_version=self.version, sample_limit=self.limit)
            if result["configuration"] is not None:
                result["configuration"] = p.envelope(result["configuration"])
            return [self.message("configuration", **result)]
        begin = perf_counter()
        result = self.detector.finish()
        result.update(init_ms=self.init_ms,compute_ms=self.compute_ms+(perf_counter()-begin)*1000)
        result["events"] = events(result["events"])
        return [self.message("completed", config_sha256=self.digest, input_complete=True, **result)]


def run(pipe, msg):
    """Only strings and bytes from the validated transport cross this pipe."""
    try:
        if sys.platform == "linux":
            import resource
            os.nice(12)
            cap = 384 * 1024 * 1024
            soft, hard = resource.getrlimit(resource.RLIMIT_AS)
            cap = cap if soft == resource.RLIM_INFINITY else min(cap, soft)
            resource.setrlimit(resource.RLIMIT_AS, (cap, hard))
        task = Task(msg)
        replies, done = task.ready()
        while True:
            pipe.send((replies, done))
            if done:
                break
            data = pipe.recv()
            if isinstance(data, bytes):
                replies = task.block(data)
            else:
                replies, done = task.finish(p.parse(data)), True
    except (EOFError, BrokenPipeError):
        pass
    except Exception as exc:
        if isinstance(exc, ValueError):
            reason = str(exc)[:200]
        elif isinstance(exc, (KeyError, TypeError, AttributeError, OverflowError)):
            reason = "invalid offline inputs or config"
        else:
            logging.exception("Offline worker failed")
            reason = "offline worker failed"
        pipe.send(([p.text(dict(type="error", stream_id=msg["stream_id"],
                                code="invalid_task", message=reason))], True))
    finally:
        pipe.close()
