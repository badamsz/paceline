"""The example in examples/ runs, so the README's walkthrough stays true."""
import importlib.util
import sys
from pathlib import Path

EXAMPLE = Path(__file__).resolve().parent.parent / "examples" / "paced_ingest.py"


def test_paced_ingest_example_reads_every_record_once():
    spec = importlib.util.spec_from_file_location("paceline_example", EXAMPLE)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    rows = mod.ingest(mod.FakeApi(records=1200, page=40), max_concurrency=4)
    assert sorted(r["id"] for r in rows) == list(range(1200))
