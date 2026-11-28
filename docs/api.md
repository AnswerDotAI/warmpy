---
title: API Reference
description: Warm background-process CLI decorator
module: warmpy
---

`warm_parse` replaces `fastcore.script.call_parse` so slow imports stay loaded in a background worker process across CLI invocations. Argument parsing still runs in the calling process (`--help` and usage errors never start a worker), and stdin, stdout, stderr, cwd, environment variables, Ctrl-C, and exit codes behave identically to a normal command.

Keep the decorated module lightweight and place heavy imports inside the function body. Use `--warmpy-stop` to stop the background worker after editable changes, or `--warmpy-once` (or `WARMPY=0`) to run directly in the calling process.

```python
@warm_parse(idle=1800, workers=4)
def main(
    path: str = None, # File to process; reads stdin if omitted
):
    "Process a file."
    from .core import process
    process(path)
```

{{< doc warm_parse >}}
