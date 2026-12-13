import pytest

from spark_perf_agent.adapters.mcp.server import MCPServer

def test_run_not_implemented():
    server = MCPServer()
    with pytest.raises(NotImplementedError):
        server.run()