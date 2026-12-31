"""Run from any directory with NATS_SERVER set or nats-server on PATH."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time

root = Path(__file__).resolve().parents[2]
with tempfile.TemporaryDirectory() as tmp:
    build = Path(tmp) / "build"
    prefix = os.environ.get("XYFABRIC_TEST_PREFIX", root / "build/vcpkg_installed/x64-linux")
    subprocess.run(["cmake", "-S", root / "tests/transport", "-B", build,
                    f"-DCMAKE_PREFIX_PATH={prefix}"], check=True)
    subprocess.run(["cmake", "--build", build, "-j4"], check=True)
    broker = subprocess.Popen([os.environ.get("NATS_SERVER", "nats-server"), "-a", "127.0.0.1",
                               "-p", "-1", "--ports_file_dir", tmp])
    try:
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and broker.poll() is None:
            try:
                ports = next(Path(tmp).glob("*.ports"))
                url = json.loads(ports.read_text())["nats"][0]
                break
            except (StopIteration, json.JSONDecodeError):
                time.sleep(0.02)
        else:
            raise RuntimeError("test broker failed to start")
        sys.exit(subprocess.run(["ctest", "--test-dir", build, "--output-on-failure", *sys.argv[1:]],
                                env=dict(os.environ, XYFABRIC_TEST_URL=url)).returncode)
    finally:
        broker.terminate()
        broker.wait()
