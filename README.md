# warmpy

Importing a big library takes seconds. Python pays that cost once per process, and a CLI starts a new process for every command, so a CLI pays it on every command. warmpy pays it once. The wrapped function runs in a background process that has already done its imports. The command you type becomes a small program that starts fast, sends its arguments to the background process, and shows the output.

A warmpy-decorated function creates a background process that starts on first use, serves later calls, and exits when idle. PersistentPerl used this trick for Perl CLIs twenty years ago, under the name `pperl`. warmpy is the same idea for Python

## Install

```
pip install warmpy
```

warmpy needs unix sockets that can pass file descriptors, which macOS and Linux provide. Where they are absent, every call runs in the calling process, slowly, with the same results.

## Use

```python
from warmpy import warm_parse

@warm_parse
def main(
    path:str=None,  # File to process; stdin if omitted
):
    "Process a file"
    from .core import process   # the slow import goes inside the body
    ...
```

`warm_parse` takes the place of `fastcore.script.call_parse`. The worker parses the command line from the function signature and docments, including types such as `Path` and enums. Invalid arguments can start a worker. `-h`, `--help` and `--pdb` run locally. After `--`, even `--warmpy-stop` and `--warmpy-once` are ordinary positional arguments.

`warm_parse(idle=1800, workers=4)` sets how many seconds of disuse end the background process and how many worker processes may exist at once. `pos` names parameters that stay positional even with defaults, as in `call_parse`.

The module that holds the wrapped function must import fast. Heavy imports go inside the function body. A slow module makes every call slow, and warmpy cannot fix that.

## The rule

The worker gets the command's arguments, stdin, stdout, stderr, working directory and environment. It returns the function's exit code. Ctrl-C still interrupts the running function.

## Processes

The first call starts a supervisor and one worker. The supervisor owns the socket and never imports your code. Each worker imports your code once, then serves one request at a time. When a request arrives and every worker is busy, the supervisor starts another worker, up to `workers` of them. After `idle` seconds without requests, the workers and the supervisor exit. Nobody manages these processes by hand.

## Failures

warmpy checks the version before sending a request. It stops an outdated server and starts a new one. If two commands start servers at once, both use the first one to bind the socket. If a socket refuses connections for a second, warmpy removes the stale socket. If setup fails before dispatch, the caller runs the function itself.

Once warmpy starts sending the request body, the worker may have run the command even if the caller never gets an exit code. In that case the caller reports the uncertain outcome and exits with status 1. Check the result before retrying.

## Stale code

The version check compares package versions, so an editable install that changed on disk is not detected. The background process keeps serving the code it imported. `yourcommand --warmpy-stop` ends it, and the next call starts fresh with the current code. `yourcommand --warmpy-once` (or `WARMPY=0 yourcommand`) runs one call in the current process and never starts or contacts the background process, which also makes it the right form for tests.

## The function's obligations

The function must not depend on module-level variables it changed during earlier calls. In a new process those changes are gone. In the background process they persist. warmpy cannot see the difference.

## Files

The socket and a log of background-process errors live under `$XDG_RUNTIME_DIR`, or `~/.cache/warmpy` when that is unset. Each combination of function, Python executable, and package version gets its own socket.
