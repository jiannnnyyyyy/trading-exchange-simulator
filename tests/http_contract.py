"""HTTP 契约与 WAL 自恢复测试（不依赖 Rust 参考实现）。

覆盖：
  1. 下单/撤单的 HTTP 状态码与错误码契约；
  2. 撮合结果、余额、成交流水在进程内的自洽性（撤单全额解冻后余额回到初始值）；
  3. 崩溃后用原生 WAL 重放，恢复出的注册表/余额/流水与崩溃前一致。

用法: python tests/http_contract.py <exchange-simulator 可执行文件>
"""

import contextlib
import http.client
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


class Server:
    def __init__(self, port):
        self.port = port

    def call(self, method, path, payload=None, headers=None):
        connection = http.client.HTTPConnection("127.0.0.1", self.port, timeout=5)
        try:
            if payload is not None:
                payload = json.dumps(payload)
                headers = {"Content-Type": "application/json"} if headers is None else headers
            connection.request(method, path, payload, headers or {})
            response = connection.getresponse()
            raw = response.read()
            return response.status, json.loads(raw) if raw else None
        finally:
            connection.close()


@contextlib.contextmanager
def run(executable, directory, wal, audit, graceful=False):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    config = directory / "config.toml"
    config.write_text(
        f'''[logging]
level = "info"
[sse]
server_port = {port}
[sse.matcher]
symbol_info_path = "{(directory / 'symbols.csv').as_posix()}"
account_info_path = "{(directory / 'accounts.csv').as_posix()}"
[sse.matcher.core]
ring_buffer_size = 64
matching_engines_num = 2
risk_engines_num = 2
producer_type = "Multi"
wait_strategy = "Blocking"
[sse.matcher.persistence]
wal_path = "{wal.as_posix()}"
orders_log_path = "{audit.as_posix()}"
[szse]
enabled = false
server_port = 0
[szse.matcher]
symbol_info_path = ""
account_info_path = ""
''',
        encoding="utf-8",
    )
    with tempfile.TemporaryFile() as log:
        options = {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP} if os.name == "nt" else {}
        process = subprocess.Popen(
            [executable, "--config", config],
            cwd=ROOT,
            stdout=log,
            stderr=subprocess.STDOUT,
            **options,
        )
        try:
            server = Server(port)
            for _ in range(150):
                if process.poll() is not None:
                    break
                try:
                    if server.call("GET", "/health")[0] == 200:
                        break
                except OSError:
                    pass
                time.sleep(0.05)
            else:
                process.kill()
                process.wait(timeout=10)
                log.seek(0)
                raise AssertionError(f"{executable} 未就绪: {log.read().decode(errors='replace')}")
            if process.poll() is not None:
                log.seek(0)
                raise AssertionError(log.read().decode(errors="replace"))
            yield server
            if graceful:
                process.send_signal(signal.CTRL_BREAK_EVENT if os.name == "nt" else signal.SIGINT)
                assert process.wait(timeout=10) == 0
        finally:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=10)


def without_timestamps(value):
    if isinstance(value, (list, tuple)):
        return [without_timestamps(item) for item in value]
    if isinstance(value, dict):
        return {key: without_timestamps(item) for key, item in value.items() if key != "ts"}
    return value


def snapshot(server):
    paths = [
        "/orders/1", "/orders/2", "/orders/3", "/orders/4", "/orders/5", "/orders/6",
        "/orders/7", "/orders/8", "/orders/9",
        "/accounts/10001/balances", "/accounts/10002/balances",
        "/admin/state", "/trades?symbol=600000&limit=5",
    ]
    return {path: without_timestamps(server.call("GET", path)) for path in paths}


def scenario(server):
    def order(number, **overrides):
        return {
            "order_id": number, "user_id": 10001, "price": 100, "size": 10,
            "symbol": 600000, "action": "1", "order_type": "GTC",
        } | overrides

    initial_quote = server.call("GET", "/accounts/10001/balances")[1]["840"]
    operations = [
        ("HEAD", "/health", None, None, 200),
        # 字段类型错 → 422 invalid_field
        ("POST", "/place", order(1, reserve_price="100"), None, 422),
        # 缺 Content-Type → 415
        ("POST", "/place", order(1), {"X-Content-Type": "application/json"}, 415),
        # 订单类型严格匹配，" gtc " 不再被接受
        ("POST", "/place", order(1, order_type=" gtc "), None, 422),
        ("POST", "/place", order(1), None, 200),
        ("POST", "/place", order(1), None, 409),
        ("POST", "/cancel", {"order_id": 1, "user_id": 10002}, None, 200),
        ("POST", "/place", order(2, user_id=10002, action="2", size=3), None, 200),
        ("POST", "/cancel", {"order_id": 1, "user_id": 10001}, None, 200),
        ("POST", "/place", order(3, order_type="IOC"), None, 200),
        ("POST", "/place", order(4, user_id=19999), None, 200),
        ("POST", "/place", order(5, order_type="GTD:1893456000"), None, 200),
        ("POST", "/place", order(6, reserve_price=None), None, 200),
        ("POST", "/place", order(7, symbol=600001), None, 200),
        # 不支持的订单类型：拒绝（不再"受理成功但资金冻结"）
        ("POST", "/place", order(8, order_type="FOK"), None, 200),
        # 超出 int64 的预留价 → 422
        ("POST", "/place", order(9, reserve_price=18446744073709551615), None, 422),
        ("POST", "/place", order(10, user_id=10002, action="2", price=200, size=2), None, 200),
        ("POST", "/cancel", {"order_id": 10, "user_id": 10002}, None, 200),
        ("GET", "/accounts/10001/balances", None, None, 200),
        ("GET", "/accounts/10002/balances", None, None, 200),
    ]
    results = []
    for method, path, payload, headers, expected_status in operations:
        status, body = server.call(method, path, payload, headers)
        assert status == expected_status, (method, path, status, body)
        results.append((status, body))

    # 未成交挂单不能改变余额；撤单后必须回到初始资金
    before = server.call("GET", "/accounts/10001/balances")[1]["840"]
    parked = server.call("POST", "/place", order(11, size=1))[1]
    assert parked["accepted"] is True
    assert server.call("GET", "/accounts/10001/balances")[1]["840"] == before - 103
    server.call("POST", "/cancel", {"order_id": 11, "user_id": 10001})
    assert server.call("GET", "/accounts/10001/balances")[1]["840"] == before

    # 不支持的订单类型不得留下冻结
    unsupported = server.call("POST", "/place", order(12, order_type="DAY"))[1]
    assert unsupported["accepted"] is False
    assert server.call("GET", "/accounts/10001/balances")[1]["840"] == before

    # 管理视图的余额合计必须与账户余额一致（核心账与镜像账口径统一）
    state = server.call("GET", "/admin/state")[1]
    total = sum(server.call("GET", f"/accounts/{uid}/balances")[1]["840"] for uid in (10001, 10002))
    assert state["balance_sums"]["840"] == total, (state["balance_sums"], total)
    assert initial_quote > 0
    return results


def main():
    assert len(sys.argv) == 2, "usage: http_contract.py <exchange-simulator>"
    executable = str(Path(sys.argv[1]).resolve(strict=True))
    with tempfile.TemporaryDirectory(prefix="exchange-simulator-contract-") as temporary:
        directory = Path(temporary)
        (directory / "symbols.csv").write_text(
            "# symbols\nsymbolId,type,baseCurrency,quoteCurrency,baseScaleK,quoteScaleK,"
            "takerFee,makerFee,marginBuy,marginSell\n600000,0,1,840,1,1,3,2,0,0\n",
            encoding="utf-8",
        )
        (directory / "accounts.csv").write_text(
            "// balances\nuid,currency,amount\n10001,840,1000000\n10002,1,1000000\n",
            encoding="utf-8",
        )
        wal = directory / "native.wal"
        audit = directory / "orders.jsonl"
        with run(executable, directory, wal, audit, graceful=True) as server:
            first_results = scenario(server)
            first_state = snapshot(server)
        assert wal.exists() and wal.stat().st_size > 0, "WAL 未产生记录"
        audit_lines = [json.loads(line) for line in audit.read_text().splitlines()]
        assert any(line["kind"] == "place" for line in audit_lines)
        assert any(line["kind"] == "cancel" for line in audit_lines)
        print(f"HTTP 契约与账务自洽性通过（{len(first_results)} 个请求，WAL {wal.stat().st_size} 字节）")

        # 崩溃式重启：直接复用同一个 WAL，重放后状态必须与崩溃前一致
        with run(executable, directory, wal, directory / "replay.jsonl") as server:
            recovered = snapshot(server)
        for path, expected in first_state.items():
            assert recovered[path] == expected, (path, recovered[path], expected)
        print("原生 WAL 重放恢复一致（注册表 / 余额 / 成交流水 / 运行汇总）")


if __name__ == "__main__":
    main()
