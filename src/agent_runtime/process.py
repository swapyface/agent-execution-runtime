"""POSIX process boundary for trusted commands; not an adversarial sandbox."""
from __future__ import annotations

from dataclasses import dataclass
import json
import math
import os
from pathlib import Path
import selectors
import signal
import subprocess
import tempfile
import time
from typing import Mapping

from .core import Tool, _json


class ProcessError(RuntimeError):
    """Generic process failure, without command, output or argument contents."""


@dataclass(frozen=True)
class ProcessSpec:
    argv: tuple[str, ...]
    timeout: float = 3.0
    max_message_bytes: int = 65536

    def __post_init__(self):
        if (not isinstance(self.argv, tuple) or not self.argv
                or any(not isinstance(x, str) or not x or "\x00" in x for x in self.argv)
                or not Path(self.argv[0]).is_absolute()):
            raise ValueError("argv must be a tuple beginning with an absolute executable")
        if (type(self.timeout) not in (int, float) or not math.isfinite(self.timeout)
                or self.timeout <= 0):
            raise ValueError("positive finite timeout required")
        if type(self.max_message_bytes) is not int or self.max_message_bytes < 128:
            raise ValueError("message limit must be at least 128 bytes")


def _strict_json(data):
    def bad_constant(_):
        raise ValueError("nonfinite JSON constant")
    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate JSON key")
            result[key] = value
        return result
    value = json.loads(data.decode("utf-8"), parse_constant=bad_constant,
                       object_pairs_hook=unique_object)
    _json(value)  # reject overflows such as 1e999
    return value


class ProcessChannel:
    """One child process and bounded newline-delimited JSON transport.

    Deadlines cover reads and writes, not process startup or cleanup.
    Stderr is discarded. The parent environment is not inherited.
    """
    def __init__(self, spec: ProcessSpec):
        self.spec = spec
        self.proc = None
        self.work = None
        self.buffer = bytearray()

    def __enter__(self):
        if os.name != "posix":
            raise ProcessError("POSIX required")
        self.work = tempfile.TemporaryDirectory(prefix="agent-tool-")
        try:
            self.proc = subprocess.Popen(
                self.spec.argv, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL, cwd=self.work.name,
                env={"PATH": os.defpath, "HOME": self.work.name, "TMPDIR": self.work.name,
                     "LANG": "C.UTF-8", "PYTHONUTF8": "1"},
                close_fds=True, start_new_session=True, bufsize=0)
            os.set_blocking(self.proc.stdin.fileno(), False)
            os.set_blocking(self.proc.stdout.fileno(), False)
        except (OSError, ValueError):
            self.close()
            raise ProcessError("child launch failed") from None
        return self

    def __exit__(self, *_):
        self.close()

    def close(self):
        if self.proc is not None:
            # Kill the original group even when the leader has already exited.
            try:
                os.killpg(self.proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            finally:
                self.proc.stdin.close()
                self.proc.stdout.close()
                self.proc.wait(timeout=2)
                self.proc = None
        if self.work is not None:
            self.work.cleanup()
            self.work = None

    def deadline(self):
        return time.monotonic() + self.spec.timeout

    @staticmethod
    def _wait(fd, event, deadline):
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise ProcessError("child deadline exceeded")
        with selectors.DefaultSelector() as selector:
            selector.register(fd, event)
            if not selector.select(remaining):
                raise ProcessError("child deadline exceeded")

    def send(self, value, deadline):
        try:
            data = _json(value).encode("utf-8") + b"\n"
        except (ValueError, TypeError, UnicodeError, RecursionError):
            raise ProcessError("invalid input JSON") from None
        if len(data) > self.spec.max_message_bytes:
            raise ProcessError("input limit exceeded")
        fd = self.proc.stdin.fileno()
        offset = 0
        while offset < len(data):
            self._wait(fd, selectors.EVENT_WRITE, deadline)
            try:
                written = os.write(fd, data[offset:])
            except BlockingIOError:
                continue
            except OSError:
                raise ProcessError("child input closed") from None
            if not written:
                raise ProcessError("child input closed")
            offset += written

    def receive(self, deadline):
        fd = self.proc.stdout.fileno()
        while True:
            if time.monotonic() >= deadline:
                raise ProcessError("child deadline exceeded")
            end = self.buffer.find(b"\n")
            if end >= 0:
                if end + 1 > self.spec.max_message_bytes:
                    raise ProcessError("output limit exceeded")
                line = bytes(self.buffer[:end])
                del self.buffer[:end + 1]
                try:
                    return _strict_json(line)
                except (ValueError, TypeError, UnicodeError, RecursionError):
                    raise ProcessError("invalid child JSON") from None
            if len(self.buffer) >= self.spec.max_message_bytes:
                raise ProcessError("output limit exceeded")
            self._wait(fd, selectors.EVENT_READ, deadline)
            try:
                chunk = os.read(fd, min(4096, self.spec.max_message_bytes - len(self.buffer)))
            except BlockingIOError:
                continue
            except OSError:
                raise ProcessError("child output closed") from None
            if not chunk:
                raise ProcessError("child output closed")
            self.buffer.extend(chunk)


def isolated_tool(name: str, parameters: Mapping[str, type], spec: ProcessSpec) -> Tool:
    """Expose a trusted command: JSON arguments in, one JSON value out.

    The command is fixed at registration; agent arguments never become argv.
    Every call launches a fresh process, so no child state is retained.
    """
    def handler(**args):
        with ProcessChannel(spec) as channel:
            deadline = channel.deadline()
            channel.send(args, deadline)
            channel.proc.stdin.close()
            return channel.receive(deadline)
    return Tool(name, parameters, handler)
