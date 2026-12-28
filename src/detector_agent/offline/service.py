"""Route one offline session at a time without consuming any online slot."""
import logging
import multiprocessing
import threading
import time
from contextlib import contextmanager

from websockets.exceptions import ConnectionClosed

from . import protocol as p
from .worker import run


class PriorityGate:
    def __init__(self):
        self.lock = threading.Lock()
        self.active = None
        self.online = 0

    @contextmanager
    def live(self):
        with self.lock:
            self.online += 1
            if self.active is not None:
                self.active.set()
        try:
            yield
        finally:
            with self.lock:
                self.online -= 1

    @contextmanager
    def claim(self):
        with self.lock:
            if self.online or self.active is not None:
                raise Busy
            self.active = stop = threading.Event()
        try:
            yield stop
        finally:
            with self.lock:
                self.active = None


gate = PriorityGate()


class Busy(Exception):
    pass


class Interrupted(Exception):
    pass


def control(frame, stream):
    msg = p.parse(frame)
    p.require(msg["stream_id"] == stream, "stream mismatch")
    if msg["type"] == "cancel":
        raise Interrupted
    p.require(msg["type"] == "finish", "expected binary block, finish or cancel")


def exchange(ws, msg, stop, pipe):
    # Stop-and-wait. Only cancellation may overtake an outstanding request.
    stream = msg["stream_id"]
    while True:
        deadline = time.monotonic() + 120
        while not pipe.poll(0.05):
            if stop.is_set():
                raise Interrupted
            if time.monotonic() >= deadline:
                raise TimeoutError
            try:
                frame = ws.recv(timeout=0)
            except TimeoutError:
                continue
            control(frame, stream)
            raise ValueError("wait for acknowledgement before sending more data")
        replies, done = pipe.recv()
        if stop.is_set():
            raise Interrupted
        if done:
            return replies
        for reply in replies:
            if stop.is_set():
                raise Interrupted
            ws.send(reply)
        deadline = time.monotonic() + 60
        while not stop.is_set():
            try:
                frame = ws.recv(timeout=0.15)
            except TimeoutError:
                if time.monotonic() >= deadline:
                    raise
                continue
            if stop.is_set():
                raise Interrupted
            if isinstance(frame, str):
                control(frame, stream)
            pipe.send(frame)
            break
        else:
            raise Interrupted


def execute(ws, msg, stop):
    ctx = multiprocessing.get_context("spawn")
    parent, child = ctx.Pipe()
    process = ctx.Process(target=run, args=(child, msg), daemon=True)
    try:
        process.start()
        child.close()
        return exchange(ws, msg, stop, parent)
    finally:
        parent.close()
        child.close()
        if process.pid is not None:
            if process.is_alive():
                process.terminate()
            process.join(timeout=1)
            if process.is_alive():
                process.kill()
                process.join()
        process.close()


def session(ws):
    stream = None
    stop = None

    def reply(kind, **fields):
        ws.send(p.text(dict(type=kind, stream_id=stream, **fields)))

    try:
        msg = p.first(ws.recv(timeout=10))
        stream = msg["stream_id"]
        if msg["type"] == "capabilities":
            reply("capabilities", protocol=1, algorithm_id="smed", system_version="1",
                  timing=True, operations=["get_configuration", "initialize", "validate_config", "start", "cancel"],
                  data_types=list(p.INPUT), max_channels=p.MAX_CHANNELS,
                  max_batch=p.MAX_BATCH, max_calibration=p.MAX_CALIBRATION,
                  max_tasks=1, online_priority=True, encoding="ns-le-v1")
            return
        with gate.claim() as stop:
            final = execute(ws, msg, stop)
        for response in final:
            ws.send(response)
    except Busy:
        reply("error", code="busy", message="online or offline detection in progress")
    except Interrupted:
        reason = "online_priority" if stop is not None and stop.is_set() else "cancelled"
        reply("cancelled", reason=reason, input_complete=False)
    except TimeoutError:
        reply("error", code="timeout", message="offline task timeout")
    except (KeyError, TypeError, ValueError, RecursionError):
        reply("error", code="protocol", message="invalid offline request or frame order")
    except ConnectionClosed:
        pass
    except Exception:
        logging.exception("Offline session failed")
        reply("error", code="worker", message="offline session failed")
