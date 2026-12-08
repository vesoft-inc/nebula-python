# Copyright 2026 vesoft-inc
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import threading
from unittest.mock import MagicMock, patch

import pytest

from nebulagraph_python.client.constants import DEFAULT_MAX_TIMEOUT_MS
from nebulagraph_python.client.nebula_client import NebulaClient
from nebulagraph_python.client.nebula_pool import NebulaPool


def make_client(mock_connection_class, request_timeout_ms=60000):
    connection = MagicMock()
    mock_connection_class.return_value = connection
    auth_result = MagicMock()
    auth_result.get_session_id.return_value = 12345
    auth_result.get_version.return_value = "v5.0.0"
    connection.authenticate.return_value = auth_result
    client = NebulaClient(
        addresses="127.0.0.1:9669",
        user_name="user",
        request_timeout_ms=request_timeout_ms,
    )
    return client, connection


@patch("nebulagraph_python.client.nebula_client.GrpcConnection")
def test_streaming_execute_timeout_routing(mock_connection_class) -> None:
    client, connection = make_client(mock_connection_class, request_timeout_ms=3210)
    expected = MagicMock()
    connection.streaming_execute.return_value = expected

    assert client.streaming_execute("RETURN 1") is expected
    connection.streaming_execute.assert_called_once_with(12345, "RETURN 1", 3210)

    connection.streaming_execute.reset_mock()
    client.streaming_execute("RETURN 2", timeout=9876)
    connection.streaming_execute.assert_called_once_with(12345, "RETURN 2", 9876)

    connection.streaming_execute.reset_mock()
    client.streaming_execute("RETURN 3", timeout=0)
    connection.streaming_execute.assert_called_once_with(
        12345,
        "RETURN 3",
        DEFAULT_MAX_TIMEOUT_MS,
    )


@patch("nebulagraph_python.client.nebula_client.GrpcConnection")
def test_active_stream_accessor_and_close_order(mock_connection_class) -> None:
    client, connection = make_client(mock_connection_class)
    connection.has_active_stream.return_value = True
    assert client.has_active_streaming_result() is True

    order = []
    connection.close_active_stream.side_effect = lambda: order.append("stream")
    connection.execute.side_effect = lambda *args: order.append("session")
    connection.close.side_effect = lambda: order.append("connection")
    client.close()
    assert order == ["stream", "session", "connection"]


def test_pool_rejects_client_with_unread_stream() -> None:
    pool = NebulaPool.__new__(NebulaPool)
    pool._closed = False
    pool._lock = threading.Lock()
    pool._in_use = {}
    client = MagicMock(spec=NebulaClient)
    client.has_active_streaming_result.return_value = True

    with pytest.raises(RuntimeError, match="unread streaming result"):
        pool.return_client(client)
