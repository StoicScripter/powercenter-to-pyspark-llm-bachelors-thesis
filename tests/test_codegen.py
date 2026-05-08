from __future__ import annotations

from pathlib import Path

from src.codegen.extractor import extract_python, persist


def test_extract_python_fence() -> None:
    raw = "intro\n```python\nx = 1\n```\nblah"
    assert extract_python(raw).strip() == "x = 1"


def test_extract_python_first_of_many() -> None:
    raw = "```python\na = 1\n```\nund\n```python\nb = 2\n```"
    assert extract_python(raw).strip() == "a = 1"


def test_extract_python_falls_back_to_generic_fence(caplog) -> None:
    raw = "```\ncode\n```"
    with caplog.at_level("WARNING"):
        assert extract_python(raw).strip() == "code"
    assert any("generischen Fence" in r.message for r in caplog.records)


def test_extract_python_no_fence_returns_raw(caplog) -> None:
    raw = "no fences here"
    with caplog.at_level("WARNING"):
        assert extract_python(raw).strip() == "no fences here"
    assert any("Keinen Codeblock" in r.message for r in caplog.records)


def test_persist_writes_file(tmp_path: Path) -> None:
    target = persist("DimCustomer", "print('x')\n", tmp_path)
    assert target == tmp_path / "DimCustomer.py"
    assert target.read_text(encoding="utf-8") == "print('x')\n"


def test_extract_python_from_sample_response(fixtures_dir: Path) -> None:
    raw = (fixtures_dir / "sample_response.md").read_text(encoding="utf-8")
    code = extract_python(raw)
    assert "SparkSession" in code
    assert "Hier ist die Migration" not in code
