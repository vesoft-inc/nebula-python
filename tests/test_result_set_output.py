import pytest

from nebulagraph_python.proto.graph_pb2 import ExecuteResponse
from nebulagraph_python.result_set import ResultSet


@pytest.mark.parametrize(
    ("code", "expected"),
    [(b"00000", "Empty result set"), (b"42000", "Error: invalid query")],
)
def test_print_matches_returned_output_for_results_without_rows(code, expected, capsys):
    response = ExecuteResponse()
    response.status.code = code
    response.status.message = b"invalid query" if code != b"00000" else b""
    response.summary.SetInParent()
    result = ResultSet(response)

    assert result.as_ascii_table().strip() == expected
    result.print()
    assert capsys.readouterr().out.strip() == expected
