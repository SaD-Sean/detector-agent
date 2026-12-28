"""Offline v1 codec. Uses the standard library only, shared by the smoke client."""
import hashlib
import json
import math
import struct

MAX_BATCH = 8192
MAX_CHANNELS = 25
MAX_CALIBRATION = 100000
MAX_HEADER = 4096
MAX_CONFIG = 262144
INPUT = {name: struct.Struct("<qB" + code) for name, code in (
    ("float32", "f"), ("float64", "d"), ("int32", "i"), ("int64", "q"),
    ("uint32", "I"), ("uint64", "Q"))}
OUTPUT = struct.Struct("<qdB")
PREFIX = struct.Struct("<I")


def require(condition, error):
    if not condition:
        raise ValueError(error)


def text(obj):
    return json.dumps(obj, allow_nan=False, separators=(",", ":"), ensure_ascii=False)


def finite_number(token):
    value = float(token)
    require(math.isfinite(value), "invalid JSON number")
    return value


def parse(frame):
    require(isinstance(frame, str), "expected text control frame")
    msg = json.loads(frame, parse_constant=finite_number, parse_float=finite_number)
    require(isinstance(msg, dict), "expected JSON object")
    return msg


def identifier(value):
    require(isinstance(value, str) and 0 < len(value) <= 128 and value.strip()
            and value.isprintable(), "invalid identifier")
    return value


def first(frame):
    msg = parse(frame)
    require(type(msg.get("protocol")) is int and msg["protocol"] == 1, "expected protocol 1")
    identifier(msg["stream_id"])
    require(msg["type"] in ("capabilities", "get_configuration", "initialize", "validate_config", "start"),
            "unknown operation")
    return msg


def envelope(config):
    content = text(config)
    return dict(format="json", version=config["config_version"], content=content,
                sha256=hashlib.sha256(content.encode()).hexdigest())


def deployment(cfg):
    require(isinstance(cfg, dict) and cfg.get("format") == "json", "expected JSON configuration")
    content = cfg["content"]
    require(isinstance(content, str) and 0 < len(content.encode()) <= MAX_CONFIG
            and hashlib.sha256(content.encode()).hexdigest() == cfg["sha256"],
            "invalid configuration digest or size")
    doc = parse(content)
    # Archive version is an execution label. Legacy documents may also carry the source label.
    doc["config_version"] = identifier(cfg["version"])
    channels = doc["channels"]
    require(isinstance(channels, dict) and 1 <= len(channels) <= MAX_CHANNELS, "invalid channel count")
    for name, spec in channels.items():
        identifier(name)
        require(spec["algorithm"]["type"] == "smed", "unsupported algorithm")
        require(type(spec["decision"]["threshold"]) in (int, float), "invalid threshold")
    for name, bounds in doc.get("calibration", {}).items():
        require(name in channels and -(1 << 63) <= int(bounds["start_ns"]) <= int(bounds["end_ns"])
                < (1 << 63), "invalid calibration range")
    return doc


def frame(header, body):
    data = text(header).encode()
    require(len(data) <= MAX_HEADER, "oversized header")
    return PREFIX.pack(len(data)) + data + body


def unpack(data):
    require(isinstance(data, bytes) and len(data) >= PREFIX.size, "expected binary block")
    size, = PREFIX.unpack_from(data)
    require(0 < size <= MAX_HEADER and size + PREFIX.size <= len(data), "invalid header length")
    end = PREFIX.size + size
    return parse(data[PREFIX.size:end].decode("utf-8")), memoryview(data)[end:]


def encode_input(header, dtype, rows):
    codec = INPUT[dtype]
    body = b"".join(codec.pack(t, v is not None, 0 if v is None else v) for t, v in rows)
    return frame(dict(header, count=len(body)//codec.size), body)


def decode_input(body, dtype, count):
    codec = INPUT[dtype]
    require(len(body) == count * codec.size, "block length mismatch")
    for timestamp, valid, value in codec.iter_unpack(body):
        require(valid in (0, 1), "invalid validity byte")
        yield timestamp, value if valid else None


def encode_result(header, result):
    body = bytearray(len(result["ready"]) * OUTPUT.size)
    for i, timestamp in enumerate(result["timestamp_ns"]):
        flags = (1 | (int(bool(result["alarm_active"][i])) << 1)) if result["ready"][i] else 0
        flags |= int(result["missing"][i]) << 2
        OUTPUT.pack_into(body, i * OUTPUT.size, timestamp, result["score"][i] if result["score"][i] is not None else (float("nan") if flags & 1 else 0.0), flags)
    return frame(header, body)
