# Bounded grep execution

Python grep tools use Python's standard `re` engine in a child process. Each
search accepts a pattern of at most 4,096 UTF-8 bytes and a batch of at most
100,000 strings totaling 8 MiB of UTF-8 text. Compilation and the entire batch
share a two-second worker deadline. Oversized or timed-out searches fail with
`RegexLimitError`. Narrow the input or simplify the pattern before retrying.

The async helper keeps the event loop responsive and kills/reaps its child on
cancellation. The synchronous helper also kills/reaps on timeout. Both retain
standard Python regex syntax and syntax-error messages. Context lines and output
formatting remain the caller's responsibility.

Normal Python installations launch the packaged, stdlib-only worker with the
current interpreter in isolated mode. MeshAgent's PyInstaller builds include
`meshagent/api/_pyinstaller_regex_hook.py` as a runtime hook and
`meshagent/api/_regex_worker.py` as data under `meshagent/api`. The hook dispatches
worker requests before application imports or service startup.

Applications that freeze the SDK themselves must include the same runtime hook
and worker data file. Without the hook, regex search fails closed; it does not
relaunch an arbitrary application or fall back to matching in the caller.

Studio's Dart room-storage grep uses the same input sizes and deadline, with a
native isolate or a browser Web Worker. Browser deployments must permit Blob
workers in their Content Security Policy (`worker-src blob:`). If worker startup
is unavailable or blocked, grep fails closed. The browser worker is terminated
and its Blob URL revoked after success, error or timeout.
