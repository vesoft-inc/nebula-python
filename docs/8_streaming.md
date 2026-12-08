# Streaming queries

`NebulaClient.streaming_execute` uses the `StreamingExecute` RPC and returns a
forward-only `StreamingResultSet`. The server must implement the current
streaming protocol. Some released graphd versions declare the RPC without
handling it, so calling them can wait until the request deadline instead of
returning `UNIMPLEMENTED`. The regular `execute` method remains available.

```python
with client.streaming_execute(
    "FOR i IN range(1, 5000) RETURN i"
) as result:
    for record in result:
        consume(record)
    if result.get_error() is not None:
        raise RuntimeError("streaming query failed") from result.get_error()
```

The call returns after the first response message. If that message contains
metadata, column information is immediately available. If it is a successful
final response, the returned result has no rows. A server or protocol error in
the first message is raised as `ExecutingError`. Later failures are available
from `get_error()` after iteration. Rows processed before a failure form an
incomplete result.

The next batch is received only after the current batch is consumed.
`row_size()` therefore returns `-1`. Final status, cursor, and statistics are
available only after a successful final response followed by a normal end of
the RPC.

Use one thread for iteration and metadata access. `close()` may be called from
another thread to cancel a blocked receive and is idempotent. Until the result
is fully read or closed, the client rejects other queries and pings, and
`NebulaPool.return_client` rejects returning the client. The request deadline
covers the whole iteration, including application processing time.

## Complete example

The runnable example corresponding to Java's
`GraphClientExample.streamingQuery` is
[`example/StreamingQueryExample.py`](../example/StreamingQueryExample.py).

Run it from the project root:

```bash
PYTHONPATH=src python example/StreamingQueryExample.py
```

The connection defaults to `127.0.0.1:9669`, user `root`, and password
`NebulaGraph01`. Override them with `NEBULA_HOST`, `NEBULA_USER`, and
`NEBULA_PASSWORD` as needed.
