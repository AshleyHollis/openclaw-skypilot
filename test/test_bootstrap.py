"""The exact worker bootstrap, with local archives and a controlled HTTPS peer."""
from hashlib import sha256
from io import BytesIO
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch, Mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "bridge"))
import bootstrap
import main


class BootstrapTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.directory = Path(directory.name)
        self.file = self.directory / "input.tgz"
        self.root = self.directory / "subset"
        self.cert = b"synthetic peer"
        self.payload = b"payload" * 200000
        self.artifact = {"bytes": len(self.payload), "sha256": sha256(self.payload).hexdigest(),
                         "url": "https://example.invalid:18789/runtime", "token": "synthetic-only",
                         "tlsFingerprint": "SHA256:" + sha256(self.cert).hexdigest()}

    def archive(self, entries):
        with tarfile.open(self.file, "w:gz") as fixture:
            for name, kind in entries:
                info = tarfile.TarInfo(name)
                info.mode, info.type = 0o777, kind
                info.size = 4 if kind == tarfile.REGTYPE else 0
                fixture.addfile(info, BytesIO(b"test"))

    def test_files_are_private_and_no_links_or_traversal(self):
        self.archive([("package/lib/a", tarfile.REGTYPE)])
        bootstrap.unpack(self.file, self.root)
        path = self.root / "lib/a"
        self.assertEqual(path.read_bytes(), b"test")
        self.assertEqual(path.stat().st_mode & 0o777, 0o700)
        for name, kind in [
            ("package/../escape", tarfile.REGTYPE), ("/absolute", tarfile.REGTYPE),
            ("package/lib/a", tarfile.REGTYPE), ("package/link", tarfile.SYMTYPE),
            ("package/hard", tarfile.LNKTYPE), ("package/pipe", tarfile.FIFOTYPE),
        ]:
            self.archive([(name, kind)])
            with self.assertRaises((ValueError, FileExistsError)):
                bootstrap.unpack(self.file, self.root)
        self.assertFalse((self.directory / "escape").exists())

    @patch.object(bootstrap.http.client, "HTTPSConnection")
    def test_bad_peer_is_rejected_before_bearer(self, connection):
        peer = connection.return_value
        peer.sock.getpeercert.return_value = b"different"
        with self.assertRaises(ValueError):
            bootstrap.download(self.artifact, self.file)
        peer.request.assert_not_called()
        peer.close.assert_called_once()

    @patch.object(bootstrap.http.client, "HTTPSConnection")
    def test_download_checks_size_checksum_and_status(self, connection):
        peer = connection.return_value
        peer.sock.getpeercert.return_value = self.cert
        for payload, status in [(self.payload[:-1], 200), (self.payload + b"x", 200),
                                (b"x" + self.payload[1:], 200), (self.payload, 302)]:
            peer.getresponse.return_value = Mock(status=status, read=BytesIO(payload).read)
            with self.assertRaises(ValueError):
                bootstrap.download(self.artifact, self.file)
            self.file.unlink(missing_ok=True)
        peer.getresponse.return_value = Mock(status=200, read=BytesIO(self.payload).read)
        bootstrap.download(self.artifact, self.file)
        self.assertEqual(self.file.read_bytes(), self.payload)
        peer.request.assert_called_with("GET", "/runtime", headers={"Authorization": "Bearer synthetic-only"})

    @patch.object(bootstrap.http.client, "HTTPSConnection")
    def test_refuses_insecure_or_credential_bearing_url(self, connection):
        for url in ["http://host/file", "https://user@host/file", "https://host/file?key=x"]:
            with self.assertRaises(ValueError):
                bootstrap.download({**self.artifact, "url": url}, self.file)
        connection.assert_not_called()

    def test_pod_uid_required_before_grant_read(self):
        with patch.object(bootstrap.sys, "stdin", Mock(read=Mock(side_effect=AssertionError))), \
                patch.dict(os.environ, OC_RUNTIME_UID="foreign"):
            with self.assertRaises(ValueError):
                bootstrap.boot("expected")

    def test_process_start_is_stable(self):
        self.assertTrue(bootstrap.process_start(os.getpid()).isdecimal())
        with self.assertRaises(ValueError):
            bootstrap.process_start(1)

    def test_resume_rejects_an_interrupted_node_spawn(self):
        (self.directory / "bootstrap-sha256").write_text(self.artifact["sha256"])
        payload = {"mode": "resume", "deviceId": "device", "displayName": "test"}
        with (patch.object(bootstrap, "STATE", self.directory), patch.dict(os.environ),
              patch.object(bootstrap.subprocess, "Popen") as launch,
              patch.object(bootstrap, "process_start", side_effect=SystemExit(77))):
            launch.return_value.pid = 42
            with self.assertRaises(SystemExit):
                bootstrap.install_and_connect(payload, self.artifact)
            self.assertEqual((self.directory / "node.pid").read_text(), "pending")
            with self.assertRaises(ValueError):
                bootstrap.install_and_connect(payload, self.artifact)
            launch.assert_called_once()

    @patch.object(main.subprocess, "run")
    def test_grant_goes_to_stdin_only_and_errors_are_scrubbed(self, run):
        payload = {"setupCode": "sensitive-canary"}
        pod = {"uid": "one", "context": "local", "namespace": "dedicated", "pod": "worker"}
        run.return_value = subprocess.CompletedProcess([], 1, b"sensitive-canary", b"secret")
        with self.assertRaises(main.Failure) as problem:
            main.start(pod, payload, main.time.monotonic() + 45)
        self.assertTrue(44 < run.call_args.kwargs["timeout"] <= 45)
        self.assertEqual(problem.exception.stage, "entry")
        self.assertNotIn(payload["setupCode"], str(run.call_args.args))
        self.assertEqual(json.loads(run.call_args.kwargs["input"]), payload)
        self.assertEqual(run.call_args.args[0][-1], "one")
