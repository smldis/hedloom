# Hedloom Control

This experimental component owns local transport, Python evaluation and
connection state. The application owns the objects it exposes. A runtime
adapter reads a public active_runs() mapping without knowledge of scheduling,
execution, records or history. The component can also serve unrelated Python
objects and has no sibling imports.

A request borrows bindings. A session can deliberately extend object lifetimes.
A weak handle alone cannot. Neither scope confines code or guarantees that an
evaluation terminates. The caller must trust both endpoints. A successful
evaluation reports what Python returned, with no inference about the outcome
of any asynchronous action. A missing reply leaves side effects uncertain.

## Mode of being

**Development state:** `prototype`

This experimental, independently installable tool explores live Python control
without coupling the Hedloom runtime to a user interface or transport.
