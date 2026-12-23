# Hedloom Control agent guidance

Inherit the project guidance from `../AGENTS.md`. Read `../ONTOLOME.md`,
this unit's `ONTOLOME.md`, `README.md`, `unit.toml`, and `docs/index.md`
before changing the component. When working in the containing ASS checkout,
also follow its root guidance.

This unit owns local Unix-socket transport, Python evaluation, and connection
state for mutually trusted developers. Keep it independently installable,
standard-library only, and free of sibling imports. The caller owns exposed
objects; scheduling, execution, journals, and history remain outside this unit.

Preserve explicit opt-in, private socket permissions, bounded concurrent
requests, and the distinction between strong bindings, session variables, and
weak handles. Arbitrary Python is trusted execution, not a sandbox: do not
promise isolation, rollback, forced cancellation, or that a missing reply means
an operation did not happen. Keep the experimental interface and limitations
accurate in the published guide.

Run `python -m pytest -q tests` from this unit using its documented Python
environment or the containing ASS virtual environment. Tests require local Unix
sockets; report environmental restrictions separately from implementation bugs.
