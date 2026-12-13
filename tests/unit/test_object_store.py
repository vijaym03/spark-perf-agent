import pytest

from spark_perf_agent.adapters.storage.object_store import ObjectStore

def test_read_bytes_not_implemented():
    store = ObjectStore()
    with pytest.raises(NotImplementedError):
        store.read_bytes("some_uri")