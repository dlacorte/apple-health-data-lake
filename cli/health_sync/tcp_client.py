from __future__ import annotations
import json
import socket
import uuid
from datetime import datetime

BUFFER_SIZE = 65536

def _send_rpc(host: str, port: int, payload: dict) -> dict:
    raw = json.dumps(payload).encode("utf-8")
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(30)
        sock.connect((host, port))
        sock.sendall(raw)
        sock.shutdown(socket.SHUT_WR)
        chunks: list[bytes] = []
        while True:
            chunk = sock.recv(BUFFER_SIZE)
            if not chunk:
                break
            chunks.append(chunk)
    response = json.loads(b"".join(chunks).decode("utf-8"))
    if "error" in response:
        raise RuntimeError(f"TCP server error: {response['error']}")
    return response

def pull_health_metrics(host: str, port: int, start: datetime, end: datetime, metrics: list[str]) -> dict:
    payload = {
        "jsonrpc": "2.0",
        "id": str(uuid.uuid4()),
        "method": "callTool",
        "params": {
            "name": "health_metrics",
            "arguments": {
                "start": start.strftime("%Y-%m-%d %H:%M:%S +0000"),
                "end": end.strftime("%Y-%m-%d %H:%M:%S +0000"),
                "metrics": metrics,
            },
        },
    }
    return _send_rpc(host, port, payload)

def pull_workouts(host: str, port: int, start: datetime, end: datetime) -> dict:
    payload = {
        "jsonrpc": "2.0",
        "id": str(uuid.uuid4()),
        "method": "callTool",
        "params": {
            "name": "workouts",
            "arguments": {
                "start": start.strftime("%Y-%m-%d %H:%M:%S +0000"),
                "end": end.strftime("%Y-%m-%d %H:%M:%S +0000"),
            },
        },
    }
    return _send_rpc(host, port, payload)
