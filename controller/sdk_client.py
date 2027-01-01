"""Private, controller-local IPC. Never pass an SSH request or bootstrap input."""
from contextlib import contextmanager, ExitStack
from dataclasses import asdict
import json
import os
from pathlib import Path
import socket
import stat
import struct
import subprocess
import sys

from leases import Failure, Observation

MAX_FRAME = 262144
DIRECTORY = Path(f"/tmp/oc-skypilot-{os.geteuid()}")
ENDPOINT = DIRECTORY / "client.sock"


def same_user(sock):
    _, uid, _ = struct.unpack("3i", sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
    return uid == os.geteuid()


def send(stream, record):
    data = json.dumps(record, allow_nan=False, separators=(",", ":")).encode() + b"\n"
    if len(data) > MAX_FRAME:
        raise Failure("conflict")
    stream.write(data)
    stream.flush()


def receive(stream):
    data = stream.readline(MAX_FRAME + 1)
    if not data:
        raise EOFError
    if len(data) > MAX_FRAME or not data.endswith(b"\n"):
        raise Failure("conflict")
    return json.loads(data)


@contextmanager
def connection(endpoint):
    with socket.socket(socket.AF_UNIX) as sock:
        sock.connect(str(endpoint))
        if not same_user(sock):
            raise Failure("conflict")
        with sock.makefile("rwb") as stream:
            yield stream


def start_owner():
    reader, writer = os.pipe()
    with os.fdopen(reader, "rb") as signal:
        try:
            subprocess.Popen(
                [sys.executable, "-IB", str(Path(__file__).with_name("sdk_service.py")), str(writer)],
                start_new_session=True, pass_fds=(writer,), stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        finally:
            os.close(writer)
        if signal.read(1) != b"1":
            raise Failure("offline", "entry")


def private_directory(path):
    path.mkdir(mode=0o700, exist_ok=True)
    meta = path.lstat()
    if not stat.S_ISDIR(meta.st_mode) or meta.st_uid != os.geteuid() or meta.st_mode & 0o077:
        raise Failure("conflict")


@contextmanager
def session(journal):
    with ExitStack() as stack:
        with journal.lock("sdk-start", wait=True):
            private_directory(DIRECTORY)
            try:
                stream = stack.enter_context(connection(ENDPOINT))
            except (FileNotFoundError, ConnectionRefusedError):
                # Only the initial connect is retried. No RPC has been sent.
                start_owner()
                stream = stack.enter_context(connection(ENDPOINT))
        yield stream


class Client:
    def __init__(self, channel):
        self.channel = channel

    def call(self, operation, **fields):
        send(self.channel, dict(op=operation, **fields))
        reply = receive(self.channel)
        if "error" in reply:
            raise Failure(reply["error"], reply["stage"])
        return reply["result"]

    def requests(self, lease, verb):
        return self.call("requests", name=lease.id, verb=verb)

    def observe(self, lease, *, verify=False):
        return Observation(**self.call("observe", lease=asdict(lease), verify=verify))

    def prepare(self, lease):
        if self.call("prepare", lease=asdict(lease)) is not True:
            raise Failure("conflict")
        return lambda: self.call("commit")

    def down(self, lease):
        return self.call("down", lease=asdict(lease))

    def request_state(self, request):
        return self.call("state", request=request)

    def untracked_absent(self, name):
        return self.call("untracked", name=name)

    def eligibility(self, spec):
        return self.call("eligibility", spec=spec)

    def survey(self):
        return self.call("survey")
