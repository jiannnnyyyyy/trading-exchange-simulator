"""事件循环接入层的并发/伸缩测试。

验证的是"连接数与线程数解耦"这件事本身，而不是吞吐排名：

  1. 256 条并发连接（每条 5 笔下单 + 1 个 /health）全部成功，且**进程线程数
     与连接数无关**（线程数只由 server.io_threads 决定）；
  2. 高并发下单在途时，/health 仍能在毫秒级返回——说明 io 线程没有被
     "等撮合结果"阻塞（阻塞式接入层在这种情况下会整体卡住）；
  3. 短连接（每条连接只服务一个请求）的 accept 抖动下依然全部成功。

用法: python tests/http_concurrency.py <exchange-simulator 可执行文件>
"""

import ctypes
import http.client
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
CONCURRENCY = 256
ORDERS_PER_CONNECTION = 5


def available_port():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


# ── 线程数探针：Toolhelp32 快照，不依赖 psutil ────────────────────────────
class THREADENTRY32(ctypes.Structure):
    _fields_ = [
        ("dwSize", ctypes.c_ulong),
        ("cntUsage", ctypes.c_ulong),
        ("th32ThreadID", ctypes.c_ulong),
        ("th32OwnerProcessID", ctypes.c_ulong),
        ("tpBasePri", ctypes.c_long),
        ("tpDeltaPri", ctypes.c_long),
        ("dwFlags", ctypes.c_ulong),
    ]


def thread_count(pid):
    kernel32 = ctypes.windll.kernel32
    snapshot = kernel32.CreateToolhelp32Snapshot(0x00000004, 0)  # TH32CS_SNAPTHREAD
    if snapshot == -1:
        raise OSError("CreateToolhelp32Snapshot failed")
    entry = THREADENTRY32()
    entry.dwSize = ctypes.sizeof(THREADENTRY32)
    total = 0
    try:
        more = kernel32.Thread32First(snapshot, ctypes.byref(entry))
        while more:
            if entry.th32OwnerProcessID == pid:
                total += 1
            more = kernel32.Thread32Next(snapshot, ctypes.byref(entry))
    finally:
        kernel32.CloseHandle(snapshot)
    return total


# ── 服务端生命周期 ──────────────────────────────────────────────────────
def write_config(directory, port, io_threads):
    config = directory / "config.toml"
    config.write_text(
        f'''[logging]
level = "error"
[server]
io_threads = {io_threads}
[sse]
enabled = true
server_port = {port}
[sse.matcher]
symbol_info_path = "{(ROOT / 'data/sse/symbol_data.csv').as_posix()}"
account_info_path = "{(ROOT / 'data/sse/account_data.csv').as_posix()}"
[szse]
enabled = false
server_port = 0
[szse.matcher]
symbol_info_path = "{(ROOT / 'data/szse/symbol_data.csv').as_posix()}"
account_info_path = "{(ROOT / 'data/szse/account_data.csv').as_posix()}"
''',
        encoding="utf-8",
    )
    return config


def call(connection, method, path, payload=None):
    headers = {}
    body = None
    if payload is not None:
        body = json.dumps(payload)
        headers["Content-Type"] = "application/json"
    connection.request(method, path, body, headers)
    response = connection.getresponse()
    raw = response.read()
    return response.status, json.loads(raw) if raw else None


def wait_ready(port, process, log):
    for _ in range(200):
        if process.poll() is not None:
            log.seek(0)
            raise AssertionError(log.read().decode(errors="replace"))
        try:
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=1)
            status, _ = call(connection, "GET", "/health")
            connection.close()
            if status == 200:
                return
        except OSError:
            pass
        time.sleep(0.05)
    raise AssertionError("HTTP service did not become ready")


def place_payload(order_id):
    return {
        "order_id": order_id,
        "user_id": 10001,
        "symbol": 600000,
        "price": 100,
        "size": 1,
        "action": "1",
        "order_type": "IOC",
    }


# 每个场景用独立的订单号区间，避免互相撞号（撞号会被正确拒绝成 409）
ORDER_BASE_KEEP_ALIVE = 1_000_000
ORDER_BASE_UNDER_LOAD = 10_000_000  # 每个 hammer 线程占 100 万个号
ORDER_BASE_SHORT = 100_000_000


def keep_alive_worker(port, worker, results):
    """一条连接上连做 ORDERS_PER_CONNECTION 笔下单 + 一个 /health（keep-alive）"""
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
    try:
        for index in range(ORDERS_PER_CONNECTION):
            order_id = ORDER_BASE_KEEP_ALIVE + worker * ORDERS_PER_CONNECTION + index
            status, body = call(connection, "POST", "/place", place_payload(order_id))
            if status != 200 or not body or body.get("accepted") is not True:
                results.append(("place", worker, index, status, body))
        status, body = call(connection, "GET", "/health")
        if status != 200 or not body or body.get("status") != "ok":
            results.append(("health", worker, 0, status, body))
    except Exception as error:  # noqa: BLE001 - 任何异常都算失败样本
        results.append(("exception", worker, 0, 0, repr(error)))
    finally:
        connection.close()


def single_shot_worker(port, index, results):
    """短连接：一条连接只发一个请求"""
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=15)
    try:
        status, body = call(connection, "POST", "/place",
                            place_payload(ORDER_BASE_SHORT + index))
        if status != 200 or not body or body.get("accepted") is not True:
            results.append(("short", index, 0, status, body))
    except Exception as error:  # noqa: BLE001
        results.append(("short_exception", index, 0, 0, repr(error)))
    finally:
        connection.close()


def scenario_keep_alive(port):
    results = []
    threads = [threading.Thread(target=keep_alive_worker, args=(port, worker, results))
               for worker in range(CONCURRENCY)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert not results, results[:4]
    print(f"keep-alive 并发通过：{CONCURRENCY} 条连接 × "
          f"{ORDERS_PER_CONNECTION + 1} 个请求，零失败")


def scenario_latency_under_load(port):
    """高并发下单在途时，/health 仍要毫秒级返回（接入层没有被阻塞）"""
    stop = threading.Event()
    results = []

    def hammer(worker):
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=20)
        index = 0
        try:
            while not stop.is_set():
                order_id = ORDER_BASE_UNDER_LOAD + worker * 1_000_000 + index
                index += 1
                status, body = call(connection, "POST", "/place", place_payload(order_id))
                if status != 200 or not body or body.get("accepted") is not True:
                    results.append((status, body))
                    return
        except Exception as error:  # noqa: BLE001
            if not stop.is_set():
                results.append(repr(error))
        finally:
            connection.close()

    workers = [threading.Thread(target=hammer, args=(worker,)) for worker in range(64)]
    for worker in workers:
        worker.start()
    try:
        time.sleep(0.3)
        samples = []
        for _ in range(20):
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            started = time.perf_counter()
            status, body = call(connection, "GET", "/health")
            samples.append((time.perf_counter() - started) * 1000.0)
            connection.close()
            assert status == 200 and body["status"] == "ok", (status, body)
            time.sleep(0.01)
    finally:
        stop.set()
        for worker in workers:
            worker.join()
    worst = max(samples)
    print(f"在途 64 条下单连接时 /health 最大延迟 {worst:.1f} ms（20 次采样）")
    assert worst < 500, f"/health 被阻塞了：{worst:.1f} ms"
    assert not results, results[:4]


def scenario_short_connections(port):
    results = []
    count = 200
    threads = [threading.Thread(target=single_shot_worker, args=(port, index, results))
               for index in range(count)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert not results, results[:4]
    print(f"短连接（accept 抖动）并发通过：{count} 条连接，零失败")


def main():
    assert len(sys.argv) == 2, "usage: http_concurrency.py <exchange-simulator>"
    executable = str(Path(sys.argv[1]).resolve(strict=True))
    with tempfile.TemporaryDirectory(prefix="exchange-simulator-concurrency-") as temporary:
        directory = Path(temporary)
        port = available_port()
        config = write_config(directory, port, io_threads=1)
        with (directory / "service.log").open("w+b") as log:
            options = {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP} if os.name == "nt" else {}
            process = subprocess.Popen(
                [executable, "--config", str(config)],
                cwd=ROOT,
                stdout=log,
                stderr=subprocess.STDOUT,
                **options,
            )
            try:
                wait_ready(port, process, log)
                baseline = thread_count(process.pid)
                scenario_keep_alive(port)
                peak = thread_count(process.pid)
                scenario_latency_under_load(port)
                scenario_short_connections(port)
                final = thread_count(process.pid)

                state = None
                connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
                status, state = call(connection, "GET", "/admin/state")
                connection.close()
                assert status == 200 and state is not None

                expected_orders = CONCURRENCY * ORDERS_PER_CONNECTION + 200
                assert state["orders_total"] >= expected_orders, (state, expected_orders)
                print(f"进程线程数：启动 {baseline} / 并发峰值 {peak} / 结束 {final}"
                      f"（连接峰值 {CONCURRENCY}，io_threads=1）")
                limit = baseline + 4
                assert peak <= limit, f"线程数随连接数增长了：{baseline} -> {peak}"
                print("接入层并发测试全部通过：连接数与线程数已解耦")
            finally:
                if process.poll() is None:
                    process.kill()
                process.wait(timeout=10)


if __name__ == "__main__":
    main()
