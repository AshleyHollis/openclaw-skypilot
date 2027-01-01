"""SkyPilot 0.15 console entry point for the dedicated controller."""
import os
import sys


def configure(args):
    if args == ["api", "start", "--foreground", "--host", "127.0.0.1"]:
        if not os.geteuid():
            raise PermissionError("Use the unprivileged controller account")
        os.environ.setdefault("SKYPILOT_SERVER_SHORT_WORKERS", "8")
        os.environ.setdefault("SKYPILOT_SERVER_LONG_WORKERS", "2")


if __name__ == "__main__":
    configure(sys.argv[1:])
    from sky.cli import cli
    sys.exit(cli())
