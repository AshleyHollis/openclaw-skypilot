"""One SDK owner per controller, accessible only over a private Unix socket."""
from dataclasses import asdict
import json
from pathlib import Path
import os
import re
import select
import socket
import socketserver
import stat
import sys
import threading
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
import restricted
from leases import Failure, Journal, Lease
from sdk_client import DIRECTORY, ENDPOINT, private_directory, same_user, receive, send


def check_name(name):
    if not isinstance(name, str) or not re.fullmatch("oc-[a-f0-9]{26}", name):
        raise Failure("conflict")
    return name


def check_spec(spec):
    if not restricted.valid_allocation({"maxActive": 1, "spec": spec}):
        raise Failure("invalid_config", "preflight")
    return spec


class Handler(socketserver.StreamRequestHandler):
    pending = None
    submitted = False

    def handle(self):
        if not same_user(self.connection):
            return
        while True:
            try:
                request = receive(self.rfile)
                result = self.execute(request)
                send(self.wfile, {"result": result})
            except (EOFError, ConnectionError):
                return
            except Failure as error:
                send(self.wfile, {"error": error.code, "stage": error.stage})
            except Exception:
                send(self.wfile, {"error": "uncertain", "stage": "status"})
                return

    def execute(self, request):
        op = request["op"]
        keys = request.keys() - {"op"}
        if op == "requests" and keys == {"name", "verb"} and request["verb"] in ("launch", "down"):
            name = check_name(request["name"])
            return self.server.backend().requests(Lease(name, {}, {}), request["verb"])
        if op == "state" and keys == {"request"} and isinstance(request["request"], str) and request["request"]:
            return self.server.backend().request_state(request["request"])
        if op == "untracked" and keys == {"name"}:
            return self.server.backend().untracked_absent(check_name(request["name"]))
        if op == "survey" and not keys:
            return self.server.survey()
        if op == "eligibility" and keys == {"spec"}:
            return self.server.backend().admit(check_spec(request["spec"]))
        if op == "commit" and not keys and self.pending:
            (lease, action), self.pending = self.pending, None
            return self.submit(lease, action)
        if op in ("observe", "prepare", "down") and keys == ({"lease", "verify"} if op == "observe" else {"lease"}):
            lease = Lease(**request["lease"])
            check_name(lease.id)
            check_spec(lease.spec)
            if (not re.fullmatch("[a-f0-9]{32}", lease.tag) or not isinstance(lease.contexts, dict)
                    or len(lease.contexts) != 1 or not lease.contexts.keys() <= self.server.sites.keys()):
                raise Failure("conflict")
            if op == "observe" and type(request["verify"]) is bool:
                return asdict(self.server.backend().observe(lease, verify=request["verify"]))
            if op == "prepare" and not self.pending and not self.submitted:
                if (self.server.journal.read(lease.id) is not None or
                        lease != Lease(lease.id, lease.spec, lease.contexts, tag=lease.tag)):
                    raise Failure("conflict")
                with self.server.mutation:
                    self.pending = lease, self.server.backend().prepare(lease)
                return True
            if op == "down" and lease.stopping and lease.pending_down and not lease.closed and not lease.down:
                return self.submit(lease, lambda: self.server.backend().down(lease))
        raise Failure("conflict")

    def submit(self, lease, action):
        # Manager holds the per-lease lock and fsyncs the exact intent before
        # committing. Keep SkyPilot's mutable task setup and POSTs short and
        # serialized. Polling, provisioning and worker execution stay parallel.
        with self.server.mutation:
            if self.submitted or self.server.journal.read(lease.id) != lease:
                raise Failure("conflict")
            if select.select([self.connection], [], [], 0)[0]:
                raise Failure("uncertain", "submit")
            self.submitted = True
            return action()


class Server(socketserver.ThreadingUnixStreamServer):
    request_queue_size = socket.SOMAXCONN

    def __init__(self, path, journal, sites, create=None):
        self.journal = journal
        self.sites = sites
        self.create = create
        self.backend_lock = threading.Lock()
        self.mutation = threading.Lock()
        self.connections = threading.Lock()
        self.clients = 0
        self.last = time.monotonic()
        self.preview = None
        self.client = None
        super().__init__(str(path), Handler)
        os.chmod(path, 0o600)

    def backend(self):
        with self.backend_lock:
            if self.client is None:
                self.client = self.create() if self.create else shared_backend(self.peer_count)
            return self.client

    def peer_count(self):
        with self.connections:
            return self.clients

    def survey(self):
        from placement import survey, SkyBackend
        with self.backend_lock:
            if self.preview is None:
                self.preview = SkyBackend(preview=True)
        return survey(self.preview, self.sites)

    def process_request(self, request, client_address):
        with self.connections:
            self.clients += 1
        try:
            super().process_request(request, client_address)
        except Exception:
            self.completed()
            raise

    def process_request_thread(self, *args):
        try:
            super().process_request_thread(*args)
        finally:
            self.completed()

    def completed(self):
        with self.connections:
            self.clients -= 1
            self.last = time.monotonic()

    def idle(self, seconds):
        with self.connections:
            return not self.clients and time.monotonic() - self.last >= seconds

    def retire(self, seconds=60):
        if not self.idle(seconds):
            return False
        # The accept loop runs on this thread. Synchronize with connect and
        # double-check the backlog before removing the private socket.
        with self.journal.lock("sdk-start", wait=True):
            if not self.idle(seconds) or select.select([self.socket], [], [], 0)[0]:
                return False
            if any(not json.loads(p.read_bytes())["closed"] for p in self.journal.root.glob("oc-*.json")):
                self.last = time.monotonic()
                return False
            Path(self.server_address).unlink()
            return True


def shared_backend(peer_count):
    from sky_backend import SkyBackend
    from sdk_batch import StatusReader

    class Shared(SkyBackend):
        def __init__(self):
            super().__init__()
            self.reader = StatusReader(self.sky, peer_count=peer_count)

        def clusters(self, name):
            return self.reader.clusters(name)

        def request_rows(self, request):
            return self.reader.states(request)
    return Shared()


def serve(ready):
    os.umask(0o077)
    if not os.getuid() or os.getuid() != os.geteuid():
        raise Failure("conflict")
    private_directory(DIRECTORY)
    journal = Journal(Path.home() / ".oc-leases")
    sites = restricted.settings()["sites"]
    # A live SDK owner does not own a worker. Keep its lifetime lock
    # separate from the durable lease locks used for idle maintenance.
    with Journal(DIRECTORY).lock("owner", wait=True):
        try:
            stale = ENDPOINT.lstat()
        except FileNotFoundError:
            pass
        else:
            if not stat.S_ISSOCK(stale.st_mode) or stale.st_uid != os.geteuid():
                raise Failure("conflict")
            ENDPOINT.unlink()
        with Server(ENDPOINT, journal, sites) as server:
            server.timeout = 1
            os.write(ready, b"1")
            os.close(ready)
            while True:
                server.handle_request()
                if server.retire():
                    break


if __name__ == "__main__":
    serve(int(sys.argv[1]))
