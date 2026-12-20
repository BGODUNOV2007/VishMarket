"""Локальный запуск трёх HTTP-сервисов и NATS JetStream."""

import argparse
import os
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
BROKER = os.getenv("NATS_SERVER") or shutil.which("nats-server") or str(ROOT / ".tools/nats-server")


class Cluster:
    def __init__(self, data, ports):
        self.data = Path(data).resolve()
        self.ports = ports
        self.processes = {}

    def url(self, name):
        return f"http://127.0.0.1:{self.ports[name]}"

    def start(self, name, log=None):
        env = dict(
            os.environ,
            DATA_DIR=str(self.data / name),
            NATS_URL=f"nats://127.0.0.1:{self.ports['nats']}",
            ORDERS_URL=self.url("orders"),
            PAYMENTS_URL=self.url("payments"),
        )
        if name == "nats":
            command = [
                BROKER,
                "-js",
                "-sd",
                str(self.data / name),
                "-a",
                "127.0.0.1",
                "-p",
                str(self.ports[name]),
            ]
        else:
            command = [
                sys.executable,
                "-m",
                "uvicorn",
                name + ".app:app",
                "--host",
                "127.0.0.1",
                "--port",
                str(self.ports[name]),
            ]
        self.processes[name] = subprocess.Popen(command, cwd=ROOT, env=env, stdout=log, stderr=log)

    def stop(self, name):
        process = self.processes.pop(name)
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()

    def close(self):
        for name in reversed(list(self.processes)):
            self.stop(name)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", default=8000, type=int, help="Первый из четырёх последовательных портов")
    port = parser.parse_args().port
    if not shutil.which(BROKER):
        parser.error("Установите nats-server или задайте NATS_SERVER. См. README.md")
    cluster = Cluster(
        ROOT / "data", {name: port + i for i, name in enumerate(["gateway", "orders", "payments", "nats"])}
    )

    def shutdown(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, shutdown)
    try:
        for name in ("nats", "orders", "payments", "gateway"):
            cluster.start(name)
        print(f"ВышМаркет · {cluster.url('gateway')}/docs · Ctrl+C для остановки", flush=True)
        while all(child.poll() is None for child in cluster.processes.values()):
            time.sleep(0.5)
        raise SystemExit("Один из процессов остановился. Проверьте журнал и наличие свободных портов.")
    except KeyboardInterrupt:
        pass
    finally:
        cluster.close()


if __name__ == "__main__":
    main()
