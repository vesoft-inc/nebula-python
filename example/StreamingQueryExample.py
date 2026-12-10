#!/usr/bin/env python3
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

"""Streaming query example

Run from the project root:
    PYTHONPATH=src python example/StreamingQueryExample.py
"""

import os
import time

from nebulagraph_python import NebulaClient, StreamingResultSet


def resolve_streaming_result(result: StreamingResultSet) -> None:
    """Consume every record and report errors raised after streaming starts."""
    print(f"streaming result columns: {result.get_column_names()}")
    print()

    while result.has_next():
        record = result.next()
        values = ["" if value.is_null() else value.cast() for value in record.values()]
        print("".join(f"| {value!s:>15} |" for value in values))

    if result.get_error() is not None:
        raise RuntimeError("streaming query failed") from result.get_error()


def streaming_query(client: NebulaClient) -> None:
    query = (
        "/*+ SET_VAR(exec_batch_size=1000) */ FOR i IN range(0,50000) RETURN i AS x"
    )

    # streaming_execute reads the first response before returning. The timer,
    # like the Java example, measures consumption after that first response.
    with client.streaming_execute(query) as result:
        start = time.perf_counter()
        resolve_streaming_result(result)
        elapsed_ms = (time.perf_counter() - start) * 1000
        print(f"streaming query cost time(exec_batch:1000): {elapsed_ms:.0f} ms")


def main() -> None:
    client = NebulaClient(
        addresses=os.getenv("NEBULA_HOST", "127.0.0.1:9669"),
        user_name=os.getenv("NEBULA_USER", "root"),
        password=os.getenv("NEBULA_PASSWORD", "NebulaGraph01"),
        connect_timeout_ms=1000,
        request_timeout_ms=3000,
    )
    try:
        streaming_query(client)
    finally:
        client.close()


if __name__ == "__main__":
    main()
