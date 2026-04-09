import json
from datetime import datetime, timezone
from unittest.mock import patch, MagicMock
from health_sync.tcp_client import pull_health_metrics, pull_workouts

MOCK_RESPONSE = {
    "jsonrpc": "2.0",
    "id": "test-id",
    "result": {"content": [{"type": "text", "text": "{}"}]},
}

def _make_mock_socket(response: dict):
    mock_sock = MagicMock()
    encoded = json.dumps(response).encode("utf-8")
    mock_sock.recv.side_effect = [encoded, b""]
    return mock_sock

def test_pull_health_metrics_sends_correct_rpc():
    mock_sock = _make_mock_socket(MOCK_RESPONSE)
    with patch("socket.socket") as mock_socket_class:
        mock_socket_class.return_value.__enter__.return_value = mock_sock
        start = datetime(2026, 4, 8, tzinfo=timezone.utc)
        end = datetime(2026, 4, 9, tzinfo=timezone.utc)
        result = pull_health_metrics("192.168.1.1", 9000, start, end, ["heart_rate"])
    assert result == MOCK_RESPONSE
    mock_sock.connect.assert_called_once_with(("192.168.1.1", 9000))
    sent_bytes = mock_sock.sendall.call_args[0][0]
    payload = json.loads(sent_bytes)
    assert payload["method"] == "callTool"
    assert payload["params"]["name"] == "health_metrics"
    assert "heart_rate" in payload["params"]["arguments"]["metrics"]
    assert payload["params"]["arguments"]["start"] == "2026-04-08 00:00:00 +0000"

def test_pull_health_metrics_raises_on_rpc_error():
    error_response = {"jsonrpc": "2.0", "id": "x", "error": {"code": -1, "message": "fail"}}
    mock_sock = _make_mock_socket(error_response)
    with patch("socket.socket") as mock_socket_class:
        mock_socket_class.return_value.__enter__.return_value = mock_sock
        import pytest
        with pytest.raises(RuntimeError, match="TCP server error"):
            pull_health_metrics("192.168.1.1", 9000,
                                datetime(2026, 4, 8, tzinfo=timezone.utc),
                                datetime(2026, 4, 9, tzinfo=timezone.utc),
                                ["heart_rate"])

def test_pull_workouts_sends_correct_tool_name():
    mock_sock = _make_mock_socket(MOCK_RESPONSE)
    with patch("socket.socket") as mock_socket_class:
        mock_socket_class.return_value.__enter__.return_value = mock_sock
        pull_workouts("192.168.1.1", 9000,
                      datetime(2026, 4, 8, tzinfo=timezone.utc),
                      datetime(2026, 4, 9, tzinfo=timezone.utc))
    sent_bytes = mock_sock.sendall.call_args[0][0]
    payload = json.loads(sent_bytes)
    assert payload["params"]["name"] == "workouts"
