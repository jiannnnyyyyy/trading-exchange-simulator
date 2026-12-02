import argparse
from concurrent.futures import ThreadPoolExecutor
import http.client
import json
import math
import os
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import threading
import time
import urllib.request


ROOT = Path(__file__).resolve().parents[1]
thread_state = threading.local()


def available_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def toml_path(path):
    return Path(path).resolve().as_posix()


def percentile(samples, percent):
    ordered = sorted(samples)
    return ordered[max(0, math.ceil(percent * len(ordered)) - 1)]


def request_order(arguments):
    index, port, workload = arguments
    connection = getattr(thread_state, "connection", None)
    if connection is None:
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        thread_state.connection = connection

    started = time.perf_counter_ns()
    try:
        if workload == "health":
            connection.request("GET", "/health")
            response = connection.getresponse()
            body = json.loads(response.read())
            elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000
            return response.status, body.get("status") == "ok", elapsed_ms, None
        # 默认 workload=place：走 HTTP → 命令队列 → 撮合 → 结果回传全链路
        payload = json.dumps({
            "order_id": 1_000_000 + index,
            "user_id": 10001,
            "symbol": 600000,
            "price": 100,
            "size": 1,
            "action": "1",
            "order_type": "IOC",
        }).encode()
        connection.request("POST", "/place", payload, {"Content-Type": "application/json"})
        response = connection.getresponse()
        body = json.loads(response.read())
        elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000
        return response.status, bool(body.get("accepted")), elapsed_ms, None
    except Exception as error:
        connection.close()
        thread_state.connection = None
        elapsed_ms = (time.perf_counter_ns() - started) / 1_000_000
        return 0, False, elapsed_ms, str(error)


def wait_for_service(process, port, log):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if process.poll() is not None:
            log.flush()
            log.seek(0)
            raise RuntimeError("服务启动失败\n" + log.read().decode(errors="replace"))
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=0.5) as response:
                if response.status == 200:
                    return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError("等待 HTTP 服务就绪超时")


def stop_service(process):
    if process.poll() is not None:
        return
    if os.name == "nt":
        process.send_signal(signal.CTRL_BREAK_EVENT)
    else:
        process.send_signal(signal.SIGINT)
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)
        raise RuntimeError("服务未能在 10 秒内优雅停机")


def main():
    parser = argparse.ArgumentParser(description="对本地 C++ HTTP 下单接口做并发基准测试")
    parser.add_argument("--requests", type=int, default=5000, help="请求总数，默认 5000")
    parser.add_argument("--concurrency", type=int, default=8, help="并发工作线程，默认 8")
    parser.add_argument("--io-threads", type=int, default=1,
                        help="服务端 [server] io_threads（默认 1，可用 2 观察接入层是否成为瓶颈）")
    parser.add_argument("--workload", choices=("place", "health"), default="place",
                        help="place=下单全链路（默认）；health=只压接入层")
    arguments = parser.parse_args()
    if arguments.requests <= 0 or arguments.concurrency <= 0:
        parser.error("--requests 和 --concurrency 必须大于零")
    if arguments.io_threads <= 0:
        parser.error("--io-threads 必须大于零")

    executable = ROOT / "build" / "exchange-simulator.exe"
    if not executable.exists():
        raise SystemExit("找不到 build/exchange-simulator.exe，请先运行 CMake build")

    with tempfile.TemporaryDirectory(prefix="exchange-simulator-benchmark-") as temporary:
        directory = Path(temporary)
        port = available_port()
        config = directory / "config.toml"
        config.write_text(
            f'''[logging]
level = "error"
[server]
io_threads = {arguments.io_threads}
[sse]
enabled = true
server_port = {port}
[sse.matcher]
symbol_info_path = "{toml_path(ROOT / 'data/sse/symbol_data.csv')}"
account_info_path = "{toml_path(ROOT / 'data/sse/account_data.csv')}"
[szse]
enabled = false
server_port = 0
[szse.matcher]
symbol_info_path = "{toml_path(ROOT / 'data/szse/symbol_data.csv')}"
account_info_path = "{toml_path(ROOT / 'data/szse/account_data.csv')}"
''',
            encoding="utf-8",
        )
        with (directory / "service.log").open("w+b") as log:
            options = {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP} if os.name == "nt" else {}
            process = subprocess.Popen(
                [str(executable), "--config", str(config)],
                cwd=ROOT,
                stdout=log,
                stderr=subprocess.STDOUT,
                **options,
            )
            try:
                wait_for_service(process, port, log)
                workload = ((index, port, arguments.workload) for index in range(arguments.requests))
                started = time.perf_counter()
                with ThreadPoolExecutor(max_workers=arguments.concurrency) as pool:
                    results = list(pool.map(request_order, workload))
                elapsed = time.perf_counter() - started

                failures = [error for _, _, _, error in results if error]
                accepted = sum(ok for status, ok, _, _ in results if status == 200)
                http_failures = sum(status != 200 and error is None
                                    for status, _, _, error in results)
                latencies = [latency for _, _, latency, _ in results]
                with urllib.request.urlopen(
                    f"http://127.0.0.1:{port}/admin/state", timeout=5
                ) as response:
                    state = json.loads(response.read())

                print(json.dumps({
                    "requests": arguments.requests,
                    "concurrency": arguments.concurrency,
                    "io_threads": arguments.io_threads,
                    "workload": arguments.workload,
                    "elapsed_seconds": round(elapsed, 3),
                    "throughput_requests_per_second": round(arguments.requests / elapsed, 2),
                    "latency_ms": {
                        "p50": round(percentile(latencies, 0.50), 3),
                        "p95": round(percentile(latencies, 0.95), 3),
                        "p99": round(percentile(latencies, 0.99), 3),
                    },
                    "http_200": accepted,
                    "http_failures": http_failures,
                    "transport_errors": len(failures),
                    "final_state": state,
                    "first_transport_errors": failures[:3],
                }, indent=2, ensure_ascii=False))
            finally:
                stop_service(process)


if __name__ == "__main__":
    main()
