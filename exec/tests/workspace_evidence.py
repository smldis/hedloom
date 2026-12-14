"""Workspace ownership for synthetic attempt journals in retention tests."""

OWNER = "a" * 32


def record_workspace(journal, number, workspace):
    journal.append(
        "submit_intent",
        **{
            "try": number,
            "transport": "fixture",
            "substrate": "fixture",
            "workspace": {"path": str(workspace.absolute()), "owner": OWNER},
        },
    )


def mark_workspace(workspace):
    marker = workspace / f".hedloom-workspace-{OWNER}"
    marker.touch(exist_ok=False)
    return marker
