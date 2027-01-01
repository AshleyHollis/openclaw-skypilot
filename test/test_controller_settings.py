"""The controller owns site order, image, relay and any local memory charge."""
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "controller"))
from controller_settings import load


class SettingsTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / "openclaw-controller.json"
        self.data = json.loads((ROOT / "examples" / self.path.name).read_bytes())

    def read(self, data):
        self.path.write_text(json.dumps(data), encoding="utf-8")
        return load(self.path)

    def test_order_and_local_charge_are_configurable(self):
        settings = self.read(self.data)
        self.assertEqual(list(settings["sites"]), ["pool-a", "pool-b"])
        self.assertEqual(settings["workerImage"], "oc-sky-lab:0.5")
        self.assertEqual(settings["readyPort"], 28789)
        self.assertTrue(settings["sites"]["pool-b"]["local"])
        remote = dict(self.data["sites"]["pool-b"], local=False)
        self.assertEqual(list(self.read(dict(self.data, sites={"third": remote}))["sites"]), ["third"])

    def test_refuses_ambiguous_or_broken_site_settings(self):
        a, b = self.data["sites"].values()
        for bad in [dict(readyPort=True), dict(readyPort=65536), dict(workerImage=""),
                    dict(sites={}), dict(sites={"here": b, "also": b}),
                    dict(sites={"a": dict(a, uid="")}), dict(sites={"a": dict(a, diskRequest=-1)}),
                    dict(sites={"a": dict(a, diskLimit=a["diskRequest"] - 1)}),
                    dict(sites={"a": dict(a, local="true")})]:
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                self.read(dict(self.data, **bad))
