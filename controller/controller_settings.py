"""Operator-owned settings for a single SkyPilot API and its SSH adapter."""
import json
import re


def load(path):
    data = json.loads(path.read_bytes())
    if (not isinstance(data, dict) or set(data) != {"workerImage", "readyPort", "sites"}
            or not isinstance(data["workerImage"], str) or not data["workerImage"].strip()
            or type(data["readyPort"]) is not int or not 1 <= data["readyPort"] <= 65535
            or not isinstance(data["sites"], dict) or not data["sites"]):
        raise ValueError("Check workerImage, readyPort and sites")
    for name, site in data["sites"].items():
        if (not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", name) or not isinstance(site, dict)
                or site.keys() - {"uid", "diskRequest", "diskLimit", "local"}
                or not isinstance(site.get("uid"), str) or not site["uid"]
                or type(site.get("local", False)) is not bool
                or any(type(site.get(k)) is not int for k in ("diskRequest", "diskLimit"))
                or not 0 <= site["diskRequest"] <= site["diskLimit"]):
            raise ValueError("Check site name, quota UID and default storage in bytes")
    if sum(site.get("local", False) for site in data["sites"].values()) > 1:
        raise ValueError("Only one site can host this controller")
    return data
