from __future__ import annotations

import subprocess
import sys


def test_legacy_imports_without_optional_sdk() -> None:
    subprocess.run(
        [
            sys.executable,
            "-c",
            """
import sys
sys.modules["aerospike_sdk"] = None
from strands_aerospike import AerospikeMemoryStore, AerospikeSessionManager, AerospikeStorage
try:
    from strands_aerospike.vector_memory_store import AerospikeVectorMemoryStore
except ImportError as err:
    assert "strands-aerospike[vector]" in str(err), str(err)
    assert "Python 3.11+" in str(err), str(err)
    assert "aerospike-sdk~=1.1.0" in str(err), str(err)
else:
    raise AssertionError("Vector store should require the optional SDK")
""",
        ],
        check=True,
    )
