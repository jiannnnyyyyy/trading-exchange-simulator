import ctypes
import json
import os
import signal
import socket
import subprocess
import tempfile
import time
import urllib.request
from pathlib import Path


def available_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


root = Path(__file__).resolve().parents[1]
with tempfile.TemporaryDirectory(prefix="exchange-simulator-shutdown-") as directory:
    temporary = Path(directory)
    port = available_port()
    config = temporary / "config.toml"
    config.write_text(
        f'''[sse]
enabled = true
server_port = {port}
[sse.matcher]
symbol_info_path = "{(root / 'data/sse/symbol_data.csv').as_posix()}"
account_info_path = "{(root / 'data/sse/account_data.csv').as_posix()}"
[szse]
enabled = false
server_port = 8081
[szse.matcher]
symbol_info_path = "{(root / 'data/szse/symbol_data.csv').as_posix()}"
account_info_path = "{(root / 'data/szse/account_data.csv').as_posix()}"
''',
        encoding="utf-8",
    )
    process = subprocess.Popen(
        [str(root / "build" / "exchange-simulator.exe"), "--config", str(config)],
        creationflags=subprocess.CREATE_NEW_PROCESS_GROUP,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    try:
        ready = False
        for _ in range(60):
            if process.poll() is not None:
                raise RuntimeError("service exited before becoming ready")
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=0.5) as response:
                    ready = json.loads(response.read())["status"] == "ok"
                    break
            except Exception:
                time.sleep(0.1)
        if not ready:
            raise RuntimeError("service did not become ready")

        partial_request = socket.create_connection(("127.0.0.1", port), timeout=2)
        partial_request.sendall(
            b"POST /place HTTP/1.1\r\nHost: localhost\r\n"
            b"Content-Type: application/json\r\nContent-Length: 100\r\n\r\n{"
        )
        time.sleep(0.1)
        kernel = ctypes.windll.kernel32
        if not kernel.GenerateConsoleCtrlEvent(1, process.pid):
            raise ctypes.WinError(ctypes.get_last_error())
        try:
            return_code = process.wait(timeout=9)
        except subprocess.TimeoutExpired as error:
            process.kill()
            raise RuntimeError("service did not stop and drain within 9 seconds") from error
        if return_code != 0:
            output = process.stdout.read()
            raise RuntimeError(f"graceful shutdown failed, exit={return_code}, output={output}")
        partial_request.settimeout(1)
        try:
            partial_request.recv(4096)
        except OSError:
            pass
        partial_request.close()
        print("Graceful shutdown and partial-request drain test passed")
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)
