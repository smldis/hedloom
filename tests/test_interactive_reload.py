"""Reloaded source keeps old plans bound to their authored implementation."""

from runtime_helpers import run_study
import pytest

from hedloom import Site, study


def test_rerun_edited_script_retains_old_plan_body(tmp_path):
    shell = pytest.importorskip("IPython.core.interactiveshell").InteractiveShell()
    source = tmp_path / "reload_study.py"
    template = '''from hedloom import operation, returned, study
@operation(outputs={"value": returned()})
def reload_value():
    return {"value": %r}
@study(name="interactive-reload-regression")
def reload_study():
    return {"value": reload_value().value}
subject = reload_study()
'''
    source.write_text(template % "before")
    shell.run_line_magic("run", str(source))
    first = shell.user_ns["subject"]
    # Shift declaration lines as well as editing the body, as in ordinary edits.
    source.write_text("\n\n" + template % "after")
    shell.run_line_magic("run", str(source))
    second = shell.user_ns["subject"]
    rebuilt = study(first.plan, name="old-rebuilt")
    site = Site(records_dir=str(tmp_path / "records"), runs_dir=str(tmp_path / "history"))
    for subject, expected in ((second, "after"), (first, "before"), (rebuilt, "before")):
        run = run_study(subject, site=site, name="reload")
        assert run.succeeded
        assert run.outputs["value"].value == expected


def test_attach_from_ipython_without_taking_over_prompt(tmp_path):
    shell = pytest.importorskip("IPython.core.interactiveshell").InteractiveShell()
    shell.push({"site": Site.local(tmp_path)})
    shell.run_cell("""
from hedloom import runtime
from hedloom_control import attach, connect
live = runtime(site, watch=True)
""").raise_error()
    with shell.user_ns["live"]:
        shell.run_cell("server = attach(live)").raise_error()
        with shell.user_ns["server"]:
            shell.run_cell("client = connect(server.socket_path)").raise_error()
            with shell.user_ns["client"]:
                shell.run_cell(
                    "assert client.json('runtime.runtime_id') == live.runtime_id"
                ).raise_error()
