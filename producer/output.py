import json
import os
import select
import stat
import sys
import time

from .events import Message


def log(kind: str, **fields: object) -> None:
    event = json.dumps({"kind": kind, **fields}, separators=(",", ":"), allow_nan=False)
    print(event, file=sys.stderr, flush=True)


class JsonLinesOutput:
    def __init__(self, fd: int) -> None:
        self.fd = fd
        mode = os.fstat(fd).st_mode
        self.nonblocking = stat.S_ISFIFO(mode) or stat.S_ISSOCK(mode) or os.isatty(fd)
        self.was_blocking = os.get_blocking(fd)
        if self.nonblocking:
            os.set_blocking(fd, False)

    def restore(self) -> None:
        if self.nonblocking:
            os.set_blocking(self.fd, self.was_blocking)

    def send(self, message: Message, timeout_seconds: float) -> None:
        remaining = memoryview(message.payload + b"\n")
        deadline = time.monotonic() + timeout_seconds
        while remaining:
            try:
                written = os.write(self.fd, remaining)
            except BlockingIOError:
                wait = deadline - time.monotonic()
                if wait <= 0 or not select.select([], [self.fd], [], wait)[1]:
                    raise TimeoutError("JSONL output is blocked") from None
                continue
            if written == 0:
                raise OSError("JSONL output made no progress")
            remaining = remaining[written:]
            if remaining and time.monotonic() >= deadline:
                raise TimeoutError("Incomplete JSONL write")
