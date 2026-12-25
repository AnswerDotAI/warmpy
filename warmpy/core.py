"""Keep Python CLIs warm by holding slow imports loaded in a background worker process.

`warm_parse` replaces `fastcore.script.call_parse`. The worker receives `sys.argv` and calls `fastcore.script.run_cli`, so arguments such as paths and enums keep their Python types. Help and debugging run in the caller. Invalid arguments can start a worker.

Keep the decorated module lightweight and place heavy imports inside the function body. Pass `--warmpy-stop` to stop the background worker after editable changes, or `--warmpy-once` (or `WARMPY=0`) to run directly in the calling process.

```python
@warm_parse(idle=1800, workers=4)
def main(
    path: str = None, # File to process; reads stdin if omitted
):
    "Process a file."
    from .core import process
    process(path)
```
"""
# - title: Warm CLI decorator

import hashlib, json, os, signal, socket, struct, subprocess, sys, threading, time, traceback
from collections import deque
from contextlib import suppress
from functools import partial, wraps
from importlib import import_module, metadata
from pathlib import Path
from typing import Callable
from fastcore.script import run_cli
from fastcore.foundation import working_directory
from fastcore.net import recv_exact, start_client, start_server, waitfor

__all__ = ['warm_parse']


def warm_parse(
    func: Callable = None, # CLI function to wrap; omit to configure options as `@warm_parse(...)`
    *,
    idle: int = 1800,      # Seconds of inactivity before idle workers and supervisor exit
    workers: int = 4,      # Maximum concurrent background worker processes
    pos: list[str] = None, # Parameter names exposed as positional CLI arguments (passed to `run_cli`)
) -> Callable:             # Wrapped CLI entrypoint callable directly in Python or from `sys.argv`
    """Like `fastcore.script.call_parse`, running the function body in a warm background worker process.

    Direct Python calls with arguments bypass warmpy and call `func` directly. Falls back silently to running in-process if `WARMPY=0`, `--warmpy-once`, `--pdb`, or platforms lacking `socket.send_fds` are used. After dispatch, a lost reply stops the command with an unknown outcome. Warmpy never runs it again.
    """
    if func is None: return partial(warm_parse, idle=idle, workers=workers, pos=pos)
    target = f'{func.__module__}:{func.__qualname__}'
    @wraps(func)
    def _f(*args, **kwargs):
        if args or kwargs: return func(*args, **kwargs)
        flags = sys.argv[1:sys.argv.index('--')] if '--' in sys.argv else sys.argv[1:]
        if '--warmpy-stop' in flags: return _stop_server(target)
        if '--warmpy-once' in flags: sys.argv.remove('--warmpy-once')
        elif {'-h','--help','--pdb'}.isdisjoint(flags):
            if (code := _warm_call(target, pos, idle, workers)) is not None: return code
        return _run(func, pos)
    return _f

def _sockpath(target):
    d = os.environ.get('XDG_RUNTIME_DIR')
    d = Path(d) if d else Path.home()/'.cache'/'warmpy'
    d.mkdir(mode=0o700, parents=True, exist_ok=True)
    h = hashlib.sha1(f'{target}|{sys.executable}'.encode()).hexdigest()[:16]
    return d/f'warmpy-{h}.sock'

def _token(target):
    top = target.split(':')[0].split('.')[0]
    try: pv = metadata.version(top)
    except Exception: pv = ''
    return f'argv|{metadata.version("warmpy")}|{top}={pv}|{sys.executable}'

def _send_frame(s, data): s.sendall(struct.pack('!I', len(data)) + data)

def _recv_frame(s, head=b''):
    size, = struct.unpack('!I', head + recv_exact(s, 4-len(head)))
    return recv_exact(s, size)


def _in_sockdir(path):
    "chdir to the socket's directory, so AF_UNIX names stay under the OS path-length cap."
    return working_directory(path.parent)

def _try_connect(path, patience=1.0):
    "Connect to `path`. A refusal can be a server between bind and listen, so only unlink as stale after `patience` seconds."
    deadline = time.monotonic() + patience
    while True:
        try:
            with _in_sockdir(path): return start_client(path.name)
        except FileNotFoundError: return None
        except ConnectionRefusedError:
            if time.monotonic() >= deadline:
                path.unlink(missing_ok=True)
                return None
            time.sleep(0.05)

def _spawn(target, path, idle, workers):
    with open(path.with_suffix('.log'), 'ab') as logf:
        subprocess.Popen([sys.executable, '-m', 'warmpy', target, str(path), str(idle), str(workers)],
            stdin=subprocess.DEVNULL, stdout=logf, stderr=logf, start_new_session=True)
    return waitfor(partial(_try_connect, path), timeout=5)

def _request(s, req):
    s.sendall(req)
    old = signal.signal(signal.SIGINT, lambda *a: s.sendall(b'\x03'))
    try: return int(json.loads(_recv_frame(s))['exit'])
    finally: signal.signal(signal.SIGINT, old)

def _stop(s):
    _send_frame(s, b'{"op":"stop"}')
    with suppress(ConnectionError): _recv_frame(s)

def _stop_server(target):
    if s := _try_connect(_sockpath(target)):
        with s:
            _recv_frame(s)
            _stop(s)
    return 0

def _warm_call(target, pos, idle, workers):
    "Return None only while it is safe to run the command locally."
    if workers<=0 or os.environ.get('WARMPY')=='0' or not hasattr(socket, 'send_fds'): return
    dispatched = False
    try:
        req = json.dumps(dict(op='call', argv=sys.argv, pos=pos, cwd=os.getcwd(), env=dict(os.environ))).encode()
        path, tok = _sockpath(target), _token(target).encode()
        for _ in range(2):
            with _try_connect(path) or _spawn(target, path, idle, workers) as s:
                if _recv_frame(s) != tok:
                    _stop(s)
                    continue
                if socket.send_fds(s, [struct.pack('!I', len(req))], [0, 1, 2]) != 4: return
                dispatched = True
                return _request(s, req)
    except Exception as e:
        if dispatched: raise SystemExit(f'warmpy: command may have run, no exit status received: {e}') from None

def _run(func, pos):
    try: return run_cli(func, pos=pos) or 0
    except KeyboardInterrupt: return 130


def _watch(conn, active):
    "Interrupt the running call if the client sends SIGINT or vanishes."
    with suppress(Exception):
        while active.is_set():
            b = conn.recv(1)
            if not active.is_set(): return
            if not b or b == b'\x03':
                os.kill(os.getpid(), signal.SIGINT)
                return

def _exit_code(e):
    if e.code is None: return 0
    if isinstance(e.code, int): return e.code
    print(e.code, file=sys.stderr)
    return 1

def _handle(conn, func):
    "Run one request from `conn` on the client's own stdio, cwd, and env; True means the client asked us to stop."
    buf, fds, _, _ = socket.recv_fds(conn, 4, 3)
    try:
        req = json.loads(_recv_frame(conn, buf))
        if req['op'] == 'stop': return True
        os.chdir(req['cwd'])
        os.environ.clear()
        os.environ.update(req['env'])
        saved = [os.dup(i) for i in (0, 1, 2)]
        for i, fd in enumerate(fds): os.dup2(fd, i)
    finally:
        for fd in fds: os.close(fd)
    active = threading.Event()
    active.set()
    threading.Thread(target=_watch, args=(conn, active), daemon=True).start()
    sys.argv = req['argv']
    try: code = _run(func, req['pos'])
    except SystemExit as e: code = _exit_code(e)
    except Exception:
        traceback.print_exc()
        code = 1
    finally:
        active.clear()
        sys.stdout.flush()
        sys.stderr.flush()
        for i, fd in enumerate(saved):
            os.dup2(fd, i)
            os.close(fd)
    _send_frame(conn, json.dumps(dict(exit=code)).encode())
    return False

def _work(target, ctlfd, idle):
    "Worker: import `target` once, then serve connections handed over `ctlfd` one at a time."
    mod, qual = target.split(':')
    func = getattr(import_module(mod), qual)
    func = getattr(func, '__wrapped__', func)
    ctl = socket.socket(fileno=ctlfd)
    ctl.settimeout(idle)
    while True:
        try: buf, fds, _, _ = socket.recv_fds(ctl, 1, 1)
        except TimeoutError: break
        if not buf or not fds: break
        conn = socket.socket(fileno=fds[0])
        stop = False
        with conn, suppress(Exception): stop = _handle(conn, func)
        with suppress(OSError): ctl.sendall(b'S' if stop else b'D')
        if stop: break

class _Worker:
    def __init__(self, target, idle):
        self.ctl, wrk = socket.socketpair()
        self.proc = subprocess.Popen([sys.executable, '-m', 'warmpy', '--worker', target, str(wrk.fileno()), str(idle)],
            pass_fds=[wrk.fileno()], stdin=subprocess.DEVNULL)
        wrk.close()
        self.conn = None


class _Supervisor:
    "Own the listening socket and hand queued connections to free workers."
    def __init__(self, target, path, idle, cap):
        self.target,self.path,self.idle,self.cap = target,Path(path),idle,cap
        self.token = _token(target).encode()
        self.workers,self.pending = {},deque()

    def stop(self):
        if self.sock is None: return
        self.sock.close()
        self.sock = None
        self.path.unlink(missing_ok=True)

    def drop(self, w):
        del self.workers[w.ctl]
        w.ctl.close()

    def dispatch(self):
        while self.pending:
            w = next((o for o in self.workers.values() if o.conn is None), None)
            if w is None:
                if len(self.workers) >= self.cap: return
                w = _Worker(self.target, self.idle)
                self.workers[w.ctl] = w
            try: socket.send_fds(w.ctl, [b'C'], [self.pending[0].fileno()])
            except OSError: self.drop(w)
            else: w.conn = self.pending.popleft()  # macOS needs our copy open until the worker has received it.

    def finish(self, w):
        try: status = w.ctl.recv(1)
        except OSError: status = b''
        if status == b'S':
            self.stop()
            with suppress(OSError): _send_frame(w.conn, b'{"exit": 0}')
        if w.conn: w.conn.close()
        w.conn = None
        if status != b'D': self.drop(w)

    def accept(self):
        conn,_ = self.sock.accept()
        try: _send_frame(conn, self.token)
        except OSError: conn.close()
        else: self.pending.append(conn)

    def run(self):
        from multiprocessing.connection import wait
        try:
            with _in_sockdir(self.path): self.sock = start_server(self.path.name, reuse_addr=False)
        except OSError: return  # another supervisor won the race
        try:
            while True:
                readers = [self.sock, *self.workers] if self.sock else self.workers
                for ch in wait(readers, None if self.workers else self.idle):
                    if ch in self.workers: self.finish(self.workers[ch])
                    elif self.sock: self.accept()
                self.dispatch()
                if not self.workers or not self.sock and not any(w.conn for w in self.workers.values()): break
        finally:
            self.stop()
            for ctl in self.workers: ctl.close()
