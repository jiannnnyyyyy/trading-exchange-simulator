import json
import http.client
import socket
import struct
import urllib.error
import urllib.request


def fixed(value, length):
    return value.encode("ascii")[:length].ljust(length, b" ")


def checksum(data):
    return sum(data) & 0xFF


def send_sse(sock, message_type, sequence, body):
    header = struct.pack(">IQI", message_type, sequence, len(body))
    packet = header + body
    sock.sendall(packet + struct.pack(">I", checksum(packet)))


def recv_sse(sock):
    header = recv_exact(sock, 16)
    message_type, sequence, body_size = struct.unpack(">IQI", header)
    body = recv_exact(sock, body_size)
    recv_exact(sock, 4)
    return message_type, sequence, body


def send_szse(sock, message_type, body):
    packet = struct.pack(">II", message_type, len(body)) + body
    sock.sendall(packet + struct.pack(">I", checksum(packet)))


def recv_szse(sock):
    header = recv_exact(sock, 8)
    message_type, body_size = struct.unpack(">II", header)
    body = recv_exact(sock, body_size)
    recv_exact(sock, 4)
    return message_type, body


def recv_exact(sock, length):
    result = bytearray()
    while len(result) < length:
        chunk = sock.recv(length - len(result))
        if not chunk:
            raise RuntimeError("gateway closed connection early")
        result.extend(chunk)
    return bytes(result)


def http_json(path, method="GET", payload=None, port=8080):
    data = None if payload is None else json.dumps(payload).encode("utf-8")
    request = urllib.request.Request(
        f"http://127.0.0.1:{port}{path}", data=data, method=method,
        headers={"Content-Type": "application/json"} if data is not None else {},
    )
    with urllib.request.urlopen(request, timeout=3) as response:
        return json.loads(response.read())


def http_error(path, body, content_type="application/json"):
    request = urllib.request.Request(
        f"http://127.0.0.1:8080{path}", data=body, method="POST",
        headers={} if content_type is None else {"Content-Type": content_type},
    )
    try:
        urllib.request.urlopen(request, timeout=3)
    except urllib.error.HTTPError as error:
        return error.code, json.loads(error.read())
    raise AssertionError("expected HTTP error response")


def sse_logon(sock):
    body = fixed("client", 32) + fixed("sim", 32) + struct.pack(">H", 10)
    body += fixed("v1", 8) + struct.pack(">II", 20261123, 2)
    send_sse(sock, 40, 1, body)
    message_type, _, response = recv_sse(sock)
    assert message_type == 40
    assert response[:32].rstrip() == b"sim"


def sse_order(order_id, uid, side, price, size):
    body = struct.pack(">I", 10) + fixed("pbu001", 8) + fixed(f"c{order_id}", 10)
    body += fixed("600000", 12) + fixed(str(uid), 13) + bytes([1]) + fixed(side, 1)
    body += struct.pack(">qq", price, size) + fixed("1", 1) + fixed("0", 1)
    body += struct.pack(">Q", 20261123120000) + fixed("1", 2) + fixed("1001", 8)
    body += fixed("b001", 8) + fixed("u000123", 32)
    return body


def exercise_sse():
    unauthenticated = socket.create_connection(("127.0.0.1", 9010), timeout=3)
    unauthenticated.settimeout(3)
    send_sse(unauthenticated, 58, 1, sse_order(87999, 10001, "1", 100, 1))
    assert recv_sse(unauthenticated)[0] == 204
    unauthenticated.close()

    buyer = socket.create_connection(("127.0.0.1", 9010), timeout=3)
    seller = socket.create_connection(("127.0.0.1", 9010), timeout=3)
    buyer.settimeout(3)
    seller.settimeout(3)
    sse_logon(buyer)
    sse_logon(seller)
    send_sse(buyer, 58, 2, sse_order(88001, 10001, "1", 100, 10))
    assert recv_sse(buyer)[0] == 32
    send_sse(seller, 58, 2, sse_order(88002, 10002, "2", 100, 10))
    assert recv_sse(seller)[0] == 32
    seller_trade = recv_sse(seller)
    buyer_trade = recv_sse(buyer)
    assert seller_trade[0] == 103
    assert buyer_trade[0] == 103
    assert struct.unpack_from(">qq", seller_trade[2], 77) == (100, 10)
    buyer.close()
    seller.close()

    maker = socket.create_connection(("127.0.0.1", 9010), timeout=3)
    maker.settimeout(3)
    sse_logon(maker)
    send_sse(maker, 58, 2, sse_order(88003, 10002, "2", 99, 5))
    assert recv_sse(maker)[0] == 32
    taker_report = http_json("/place", "POST", {
        "order_id": 88004, "user_id": 10001, "action": "1",
        "order_type": "GTC", "price": 99, "size": 5, "symbol": 600000,
    })
    assert taker_report["accepted"] is True
    assert recv_sse(maker)[0] == 103
    assert http_json("/orders/88003")["status"] == "filled"
    maker.close()


def szse_logon(sock):
    body = fixed("client", 20) + fixed("sim", 20) + struct.pack(">i", 10)
    body += fixed("", 16) + fixed("", 32)
    send_szse(sock, 1, body)
    message_type, response = recv_szse(sock)
    assert message_type == 1
    assert response[:20].rstrip() == b"sim"


def szse_order(order_id, uid, side, price, size):
    body = fixed("010", 3) + fixed("b0001", 6) + fixed("000001", 8)
    body += fixed("102", 4) + struct.pack(">H", 1) + fixed("1", 2)
    body += struct.pack(">q", 20261123120000) + fixed("u0001", 8)
    body += fixed(f"c{order_id}", 10) + fixed(str(uid), 12) + fixed("b01", 4)
    body += fixed("o01", 4) + fixed(side, 1) + fixed("1", 1)
    body += struct.pack(">qq", size, price)
    body += struct.pack(">qqH", 0, 0, 0) + fixed("0", 1) + fixed("0", 1)
    return body


def exercise_szse():
    buyer = socket.create_connection(("127.0.0.1", 9011), timeout=3)
    seller = socket.create_connection(("127.0.0.1", 9011), timeout=3)
    buyer.settimeout(3)
    seller.settimeout(3)
    szse_logon(buyer)
    szse_logon(seller)
    send_szse(buyer, 100101, szse_order(88101, 20001, "1", 500, 10))
    assert recv_szse(buyer)[0] == 200102
    send_szse(seller, 100101, szse_order(88102, 20002, "2", 500, 10))
    assert recv_szse(seller)[0] == 200102
    assert recv_szse(seller)[0] == 200115
    assert recv_szse(buyer)[0] == 200115
    assert http_json("/orders/88101", port=8081)["status"] == "filled"
    buyer.close()
    seller.close()


def exercise_http_errors():
    assert http_json("/health?ignored=value")["status"] == "ok"
    encoded_order = http_json("/orders/%38%38%30%30%33")
    assert encoded_order["order_id"] == 88003

    # JSON 语法错 → 400 invalid_json；字段问题 → 422 invalid_field；媒体类型不对 → 415
    encoded_json_type = http_error("/place", b"{", "application/problem+json")
    assert encoded_json_type[0] == 400
    assert encoded_json_type[1]["error"] == "invalid_json"

    duplicate_query = urllib.request.Request("http://127.0.0.1:8080/trades?symbol=600000&symbol=600016")
    try:
        urllib.request.urlopen(duplicate_query, timeout=3)
    except urllib.error.HTTPError as error:
        assert error.code == 400
        assert json.loads(error.read())["error"] == "duplicate_query_field"
    else:
        raise AssertionError("duplicate query fields should be rejected")

    invalid_content_type = http_error("/place", b"{}", "text/plain")
    assert invalid_content_type[0] == 415
    assert invalid_content_type[1]["error"] == "unsupported_media_type"

    malformed_json = http_error("/place", b"{")
    assert malformed_json[0] == 400
    assert malformed_json[1]["error"] == "invalid_json"

    invalid_size = http_error("/place", json.dumps({
        "order_id": 88901, "user_id": 10001, "action": "1", "order_type": "GTC",
        "price": 100, "size": 0, "symbol": 600000,
    }).encode())
    assert invalid_size[0] == 422
    assert invalid_size[1]["field"] == "size"
    assert invalid_size[1]["rule"] == "min"

    invalid_action = http_error("/place", json.dumps({
        "order_id": 88902, "user_id": 10001, "action": "9", "order_type": "GTC",
        "price": 100, "size": 1, "symbol": 600000,
    }).encode())
    assert invalid_action[0] == 422
    assert invalid_action[1]["field"] == "action"

    # 订单类型严格匹配：带空白/小写不再被接受
    loose_order_type = http_error("/place", json.dumps({
        "order_id": 88908, "user_id": 10001, "action": "1", "order_type": " gtc ",
        "price": 100, "size": 1, "symbol": 600000,
    }).encode())
    assert loose_order_type[0] == 422
    assert loose_order_type[1]["field"] == "order_type"

    invalid_reserve_type = http_error("/place", json.dumps({
        "order_id": 88904, "user_id": 10001, "action": "1", "order_type": "GTC",
        "price": 100, "size": 1, "symbol": 600000, "reserve_price": "100",
    }).encode())
    assert invalid_reserve_type[0] == 422
    assert invalid_reserve_type[1]["field"] == "reserve_price"

    # 超出 int64 的预留价直接拒绝，而不是静默截断
    overflow_reserve = http_error("/place", json.dumps({
        "order_id": 88909, "user_id": 10001, "action": "1", "order_type": "GTC",
        "price": 100, "size": 1, "symbol": 600000, "reserve_price": 18446744073709551615,
    }).encode())
    assert overflow_reserve[0] == 422
    assert overflow_reserve[1]["rule"] == "max"

    nested_fields = http_error("/place", json.dumps({
        "metadata": {"order_id": 88905, "user_id": 10001, "action": "1", "order_type": "GTC",
                      "price": 100, "size": 1, "symbol": 600000},
    }).encode())
    assert nested_fields[0] == 422
    assert nested_fields[1]["error"] == "invalid_field"

    wrong_root = http_error("/place", b"[]")
    assert wrong_root[0] == 400
    assert wrong_root[1]["error"] == "invalid_json"

    wrong_required_type = http_error("/place", json.dumps({
        "order_id": "88906", "user_id": 10001, "action": "1", "order_type": "GTC",
        "price": 100, "size": 1, "symbol": 600000,
    }).encode())
    assert wrong_required_type[0] == 422
    assert wrong_required_type[1]["field"] == "order_id"

    duplicate = http_error("/place", json.dumps({
        "order_id": 88001, "user_id": 10001, "action": "1", "order_type": "GTC",
        "price": 100, "size": 1, "symbol": 600000,
    }).encode())
    assert duplicate[0] == 409
    assert duplicate[1]["error"] == "duplicate_order_id"

    # 不支持的订单类型：明确拒绝，且冻结资金必须全额退回
    initial_cash = http_json("/accounts/10001/balances")["840"]
    unsupported = http_json("/place", "POST", {
        "order_id": 88910, "user_id": 10001, "action": "1", "order_type": "FOK",
        "price": 100, "size": 1, "symbol": 600000,
    })
    assert unsupported["accepted"] is False
    assert unsupported["result_code"] == "MatchingUnsupportedCommand"
    assert http_json("/accounts/10001/balances")["840"] == initial_cash

    parked = http_json("/place", "POST", {
        "order_id": 88903, "user_id": 10001, "action": "1", "order_type": "GTC",
        "price": 100, "size": 1, "symbol": 600000,
    })
    assert parked["accepted"] is True
    frozen_cash = http_json("/accounts/10001/balances")["840"]
    assert frozen_cash == initial_cash - 103

    mismatched_cancel = http_json("/cancel", "POST", {
        "order_id": 88903, "user_id": 10002,
    })
    assert mismatched_cancel["accepted"] is False
    assert mismatched_cancel["result_code"] == "MatchingUnknownOrderId"
    assert mismatched_cancel["status"] == "new"
    assert http_json("/accounts/10001/balances")["840"] == frozen_cash

    correct_cancel = http_json("/cancel", "POST", {
        "order_id": 88903, "user_id": 10001,
    })
    assert correct_cancel["accepted"] is True
    # 撤单全额解冻：核心账与对外余额口径一致，都回到初始资金
    assert http_json("/accounts/10001/balances")["840"] == initial_cash


def exercise_http11_framing_and_keepalive():
    connection = http.client.HTTPConnection("127.0.0.1", 8080, timeout=3)
    connection.request("GET", "/health")
    response = connection.getresponse()
    assert response.status == 200
    assert json.loads(response.read())["status"] == "ok"

    connection.putrequest("POST", "/place")
    connection.putheader("Content-Type", "application/json; charset=utf-8")
    connection.putheader("Transfer-Encoding", "chunked")
    connection.endheaders()
    body = json.dumps({
        "order_id": 88907, "user_id": 10001, "action": "1", "order_type": "GTC",
        "price": 100, "size": 1, "symbol": 600000, "reserve_price": "100",
    }).encode("utf-8")
    connection.send(f"{len(body):X}\r\n".encode("ascii") + body + b"\r\n0\r\n\r\n")
    response = connection.getresponse()
    assert response.status == 422
    assert json.loads(response.read())["field"] == "reserve_price"

    connection.request("GET", "/health")
    response = connection.getresponse()
    assert response.status == 200
    assert json.loads(response.read())["status"] == "ok"
    connection.close()


if __name__ == "__main__":
    exercise_sse()
    exercise_szse()
    exercise_http_errors()
    exercise_http11_framing_and_keepalive()
    print("SSE and SZSE gateway smoke tests passed")
