"""Whitespace inside a literal is part of the computation."""

import pytest

from hedloom_flow.authoring import _implementation_of


@pytest.mark.parametrize("edit", ["a\n\nb", "a \nb"])
def test_multiline_literal_changes_fingerprint(tmp_path, edit):
    def load(text):
        path = tmp_path / "example.py"
        source = f'def body():\n    return """{text}"""\n'
        path.write_text(source)
        namespace = {"__name__": "example"}
        exec(compile(source, str(path), "exec"), namespace)
        return namespace["body"]

    original = _implementation_of(load("a\nb"))
    changed = _implementation_of(load(edit))
    assert original.fingerprint != changed.fingerprint
