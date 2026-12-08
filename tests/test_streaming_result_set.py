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

import struct

from nebulagraph_python._error_code import ErrorCode
from nebulagraph_python.decoder.data_types import ColumnType
from nebulagraph_python.proto.graph_pb2 import (
    ExecuteResponse,
    StreamingExecuteResponse,
)
from nebulagraph_python.proto.vector_pb2 import VectorBatch, VectorResultTable
from nebulagraph_python.result_set import ResultSet, StreamingResultSet


def metadata() -> StreamingExecuteResponse:
    response = StreamingExecuteResponse()
    response.metadata.is_little_endian = True
    response.metadata.row_type.num_columns = 1
    response.metadata.row_type.column_names.append("x")
    response.metadata.row_type.column_types.add(value_type=b"\x0b")
    return response


def batch(*values: int) -> StreamingExecuteResponse:
    response = StreamingExecuteResponse()
    vector = response.batch.vectors.add()
    vector.common_meta_data.num_records = len(values)
    vector.common_meta_data.vector_content_type = 0x102
    vector.vector_data = struct.pack(f"<{len(values)}q", *values)
    return response


def success_final() -> StreamingExecuteResponse:
    response = StreamingExecuteResponse()
    response.final.status.code = b"00000"
    response.final.cursor = b"cursor"
    response.final.summary.elapsed_time.total_server_time_us = 123
    response.final.summary.elapsed_time.parse_time_us = 3
    response.final.summary.elapsed_time.build_time_us = 5
    response.final.summary.elapsed_time.optimize_time_us = 7
    response.final.summary.elapsed_time.execution_time_us = 11
    response.final.summary.elapsed_time.serialize_time_us = 13
    response.final.summary.query_stats.num_affected_nodes = 17
    response.final.summary.query_stats.num_affected_edges = 19
    response.final.summary.query_stats.num_exported_records = 23
    response.final.summary.query_stats.exported_paths.append(b"/tmp/export")
    response.final.summary.num_warnings = 29
    return response


def make_result(
    responses: list[StreamingExecuteResponse],
) -> tuple[StreamingResultSet, list[bool]]:
    released = [False]
    result = StreamingResultSet(iter(responses), lambda: released.__setitem__(0, True))
    result.initialize()
    return result, released


def test_rows_across_batches_and_final_state() -> None:
    result, released = make_result([metadata(), batch(1, 2), batch(3), success_final()])

    assert result.get_column_names() == ["x"]
    assert result.get_column_types() == [ColumnType.INT64]
    assert result.row_size() == -1
    assert released == [False]

    first = result.next()
    assert first["x"].cast_primitive() == 1
    assert result.next()[0].cast_primitive() == 2
    assert result.next()["x"].cast_primitive() == 3
    assert result.has_next() is False

    assert result.is_succeeded() is True
    assert result.get_error_code() is ErrorCode.SUCCESSFUL_COMPLETION
    assert result.get_error() is None
    assert released == [True]
    assert first["x"].cast_primitive() == 1

    extra = result.get_extra_info()
    assert result.get_latency() == 123
    assert extra.cursor == "cursor"
    assert extra.affected_nodes == 17
    assert extra.affected_edges == 19
    assert extra.parse_time_us == 3
    assert extra.execution_time_us == 11
    assert extra.num_warnings == 29
    assert extra.num_exported_records == 23
    assert extra.export_paths == [b"/tmp/export"]

    result.close()
    assert result.get_error() is None


def test_incomplete_stream_and_malformed_batch() -> None:
    incomplete, released = make_result([metadata()])
    assert incomplete.has_next() is False
    assert incomplete.get_error() is not None
    assert released == [True]

    empty_batch = StreamingExecuteResponse(batch=VectorBatch())
    malformed, _ = make_result([metadata(), empty_batch, success_final()])
    assert malformed.has_next() is False
    assert malformed.get_error() is not None
    assert malformed.is_succeeded() is False


def test_empty_success_and_server_error() -> None:
    empty, _ = make_result([success_final()])
    assert empty.is_done() is True
    assert empty.is_succeeded() is True
    assert empty.has_next() is False
    assert empty.get_column_names() == []

    error_response = StreamingExecuteResponse()
    error_response.final.status.code = b"42000"
    error_response.final.status.message = b"bad query"
    failed, _ = make_result([error_response])
    assert failed.get_error() is not None
    assert failed.get_error_code() is ErrorCode.SYNTAX_ERROR_OR_ACCESS_RULE_VIOLATION
    assert failed.get_error_message() == "bad query"
    assert failed.is_succeeded() is False


def test_regular_result_set_still_uses_shared_schema_decoder() -> None:
    stream_metadata = metadata().metadata
    stream_batch = batch(41, 42).batch
    table = VectorResultTable(meta=stream_metadata, batch=[stream_batch])
    table.meta.num_records = 2
    table.meta.num_batches = 1

    response = ExecuteResponse(result=table)
    response.status.code = b"00000"
    response.summary.SetInParent()
    result = ResultSet(response)

    assert [record["x"].cast_primitive() for record in result] == [41, 42]


def test_regular_empty_result_without_metadata_remains_supported() -> None:
    response = ExecuteResponse()
    response.result.SetInParent()
    response.status.code = b"00000"
    response.summary.SetInParent()

    result = ResultSet(response)

    assert result.is_empty() is True
    assert result.column_names == []
    assert list(result) == []
