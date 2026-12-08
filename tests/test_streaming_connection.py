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

import pytest

from nebulagraph_python.client._connection import GrpcConnection
from nebulagraph_python.data import HostAddress
from nebulagraph_python.error import ExecutingError
from nebulagraph_python.proto.graph_pb2 import ExecuteResponse, StreamingExecuteResponse
from tests.test_streaming_result_set import batch, metadata, success_final


class ResponseStream:
    def __init__(self, responses):
        self._responses = iter(responses)
        self.cancelled = False

    def __iter__(self):
        return self

    def __next__(self):
        return next(self._responses)

    def cancel(self):
        self.cancelled = True


class BlockingResponseStream:
    def __init__(self):
        self._first = True
        self._cancelled = threading.Event()

    def __iter__(self):
        return self

    def __next__(self):
        if self._first:
            self._first = False
            return metadata()
        self._cancelled.wait()
        raise RuntimeError("cancelled")

    def cancel(self):
        self._cancelled.set()


class Stub:
    def __init__(self, streams):
        self._streams = iter(streams)
        self.execute_calls = 0

    def StreamingExecute(self, request, timeout):
        return next(self._streams)

    def Execute(self, request, timeout):
        self.execute_calls += 1
        response = ExecuteResponse()
        response.status.code = b"00000"
        return response


def connection_with_stub(stub: Stub) -> GrpcConnection:
    connection = GrpcConnection()
    connection.stub = stub
    connection.server_addr = HostAddress("127.0.0.1", 9669)
    return connection


def test_active_stream_rejects_execute_and_releases_connection() -> None:
    stream = ResponseStream([metadata(), batch(7), success_final()])
    stub = Stub([stream])
    connection = connection_with_stub(stub)

    result = connection.streaming_execute(1, "RETURN 7", 3000)
    assert connection.has_active_stream() is True
    with pytest.raises(ExecutingError, match="unread streaming result"):
        connection.execute(1, "RETURN 8", 1000)

    assert result.next()["x"].cast_primitive() == 7
    assert result.has_next() is False
    assert connection.has_active_stream() is False
    assert connection.execute(1, "RETURN 8", 1000).status.code == b"00000"


def test_close_from_another_thread_unblocks_receive() -> None:
    connection = connection_with_stub(Stub([BlockingResponseStream()]))
    result = connection.streaming_execute(1, "BLOCK", 3000)
    completed = threading.Event()
    has_next_result = []

    def wait_for_next() -> None:
        has_next_result.append(result.has_next())
        completed.set()

    thread = threading.Thread(target=wait_for_next)
    thread.start()
    assert completed.wait(0.05) is False

    result.close()
    assert completed.wait(1) is True
    thread.join(timeout=1)
    assert has_next_result == [False]
    assert connection.has_active_stream() is False


def test_connection_is_reusable_after_explicit_close() -> None:
    stub = Stub([ResponseStream([metadata(), batch(1), success_final()])])
    connection = connection_with_stub(stub)
    result = connection.streaming_execute(1, "RETURN 1", 3000)

    result.close()

    assert connection.has_active_stream() is False
    assert connection.execute(1, "RETURN 2", 1000).status.code == b"00000"


def test_error_in_first_response_is_raised_and_releases_connection() -> None:
    error_response = StreamingExecuteResponse()
    error_response.final.status.code = b"42000"
    error_response.final.status.message = b"bad query"
    connection = connection_with_stub(Stub([ResponseStream([error_response])]))

    with pytest.raises(ExecutingError, match="server returned 42000: bad query"):
        connection.streaming_execute(1, "INVALID", 3000)

    assert connection.has_active_stream() is False
