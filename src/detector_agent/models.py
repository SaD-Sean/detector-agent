"""Public control protocol; deliberately independent of the simulator."""

import re
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False)


def identifier(value: str) -> str:
    if not 1 <= len(value) <= 128 or not value.isprintable() or any(c.isspace() for c in value):
        raise ValueError("标识必须为 1–128 个可打印的非空白字符")
    return value


class Channel(StrictModel):
    unit: str = Field(default="", max_length=64)
    report_channel: str | None = Field(default=None, min_length=1, max_length=128)


class InputDevice(StrictModel):
    device_id: str
    sensor: str
    sample_rate_hz: int = Field(strict=True, ge=1, le=10000)
    channels: dict[str, Channel] = Field(min_length=1, max_length=64)
    session_id: str | None = None

    @field_validator("device_id", "sensor")
    @classmethod
    def valid_id(cls, value):
        return identifier(value)

    @field_validator("session_id")
    @classmethod
    def valid_session(cls, value):
        return identifier(value) if value is not None else None

    @field_validator("channels")
    @classmethod
    def valid_channels(cls, value):
        for key in value:
            identifier(key)
        return value


class TaskRequest(StrictModel):
    experiment_id: str
    algorithm_id: str
    inputs: list[InputDevice] = Field(min_length=1, max_length=32)
    stream_id: str | None = Field(default=None, min_length=1, max_length=64)
    udp_port: int = Field(strict=True, default=0, ge=0, le=65535)
    callback_url: str | None = None
    # monitor_v1 is a legacy alias for raw; no report is constructed by the agent.
    callback_format: str = Field(default="raw", pattern=r"^(raw|monitor_v1|agent_v1)$")
    idempotency_key: str | None = Field(default=None, min_length=1, max_length=128)

    @field_validator("experiment_id", "algorithm_id")
    @classmethod
    def valid_id(cls, value):
        return identifier(value)

    @field_validator("callback_url")
    @classmethod
    def valid_url(cls, value):
        if value is not None:
            parts = urlsplit(value)
            if (parts.scheme not in ("http", "https") or not parts.hostname or parts.username
                    or parts.password or parts.fragment):
                raise ValueError("callback_url 必须是无凭据、无 fragment 的 HTTP(S) 地址")
        return value

    @model_validator(mode="after")
    def unique_devices(self):
        ids = [device.device_id for device in self.inputs]
        if len(ids) != len(set(ids)):
            raise ValueError("device_id 不可重复")
        sessions = [device.session_id for device in self.inputs if device.session_id is not None]
        if len(sessions) != len(set(sessions)):
            raise ValueError("每个部件必须使用独立 session_id")
        return self


class FinishRequest(StrictModel):
    # Final inclusive sequence number; -1 means that this device produced no samples.
    final_seq: dict[str, int] = Field(min_length=1, max_length=32)
    drain_seconds: float = Field(default=0.5, ge=0, le=30)

    @field_validator("final_seq", mode="before")
    @classmethod
    def valid_sequences(cls, value):
        if not isinstance(value, dict) or any(type(v) is not int or v < -1 or v > 100_000_000
                                              for v in value.values()):
            raise ValueError("final_seq 必须是 -1 到 100000000 的整数")
        return value


class AlgorithmDefinition(StrictModel):
    id: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,64}$")
    version: str = Field(min_length=1, max_length=128)
    factory: str
    description: str = ""
    input_requirements: dict = Field(default_factory=dict)
    python: str | None = None

    @field_validator("factory")
    @classmethod
    def valid_factory(cls, value):
        if not re.fullmatch(r"[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*:[A-Za-z_]\w*", value):
            raise ValueError("factory 格式必须为 package.module:ClassName")
        return value

    def public(self):
        return {**self.model_dump(exclude={"factory", "python"}), "configuration_owner": "algorithm"}
