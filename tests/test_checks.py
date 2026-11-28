import pytest

from ferment.lab import checks


def _tools(tmp_path, ruff_exit=0, ty_exit=0):
    """Stand-ins for the ruff and ty an install puts beside its Python."""
    bin_ = tmp_path / "bin"
    bin_.mkdir()
    for name, code, says in (("ruff", ruff_exit, "F401 unused import"), ("ty", ty_exit, "unresolved-attribute: rows")):
        tool = bin_ / name
        tool.write_text(f'#!/bin/sh\necho "{name} $*" > "{tmp_path}/{name}.args"\n'
                        f'[ {code} -eq 0 ] || echo "{says}"\nexit {code}\n')  # fmt: skip
        tool.chmod(0o755)
    return bin_


def test_a_clean_script_passes_both(tmp_path):
    script = tmp_path / "x.py"
    script.write_text("x = 1\n")
    assert checks.problems(script, _tools(tmp_path)) == []
    assert "--python" in (tmp_path / "ty.args").read_text()  # types resolved against this environment
    assert f"--config {checks.PYPROJECT}" in (tmp_path / "ruff.args").read_text()  # the repo's rules, anywhere


def test_each_tools_complaints_are_reported(tmp_path):
    script = tmp_path / "x.py"
    script.write_text("x = 1\n")
    with pytest.raises(checks.CheckFailed, match="(?s)ruff:\nF401.*ty:\nunresolved-attribute"):
        checks.check(script, _tools(tmp_path, ruff_exit=1, ty_exit=1))


def test_a_missing_tool_says_how_to_get_it(tmp_path):
    (tmp_path / "bin").mkdir()
    with pytest.raises(checks.CheckFailed, match="ruff isn't installed.*uv sync"):
        checks.check(tmp_path / "x.py", tmp_path / "bin")


def test_a_rule_can_be_left_to_the_fermenter(tmp_path):
    script = tmp_path / "x.py"
    script.write_text("x = 1\n")
    checks.problems(script, _tools(tmp_path), ignore=("unresolved-import",))
    assert "--ignore unresolved-import" in (tmp_path / "ty.args").read_text()


def test_on_the_fermenter_the_binaries_go_through_its_loader(tmp_path, monkeypatch):
    monkeypatch.setenv("FERMENT_LOADER", "/nix/store/x-glibc/lib/ld-linux-aarch64.so.1")
    monkeypatch.setenv("FERMENT_LOADER_LIBRARY_PATH", "/nix/store/x-glibc/lib")
    assert checks._bin("ruff", _tools(tmp_path)) == [
        "/nix/store/x-glibc/lib/ld-linux-aarch64.so.1", "--library-path", "/nix/store/x-glibc/lib",
        str(tmp_path / "bin" / "ruff")]  # fmt: skip
