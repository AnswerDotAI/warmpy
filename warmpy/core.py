"""Keep Python CLIs warm by holding slow imports loaded in a background worker process.

`warm_parse` replaces `fastcore.script.call_parse` so slow imports stay loaded across invocations. Argument parsing still runs in the calling process (`--help` and usage errors never start a worker), and stdin, stdout, stderr, cwd, environment variables, Ctrl-C, and exit codes behave like a normal command.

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

import asyncio, hashlib, inspect, json, os, signal, socket, struct, subprocess, sys, threading, time, traceback
from collections import deque
from contextlib import suppress
from functools import partial, wraps
from importlib import import_module, metadata
from pathlib import Path
from typing import Callable
from fastcore.script import parse_cli
from fastcore.foundation import working_directory
from fastcore.xtras import trace

__all__ = ['warm_parse']


def warm_parse(
    func: Callable = None, # CLI function to wrap; omit to configure options as `@warm_parse(...)`
    *,
    idle: int = 1800,      # Seconds of inactivity before idle workers and supervisor exit
    workers: int = 4,      # Maximum concurrent background worker processes
    pos: list[str] = None, # Parameter names exposed as positional CLI arguments (passed to `parse_cli`)
) -> Callable:             # Wrapped CLI entrypoint callable directly in Python or from `sys.argv`
    """Like `fastcore.script.call_parse`, running the function body in a warm background worker process.

    Direct Python calls with arguments bypass warmpy and call `func` directly. Falls back silently to running in-process if `WARMPY=0`, `--warmpy-once`, `--pdb`, or platforms lacking `socket.send_fds` are used. After dispatch, a lost reply stops the command with an unknown outcome. Warmpy never runs it again.
    """
    if func is None: return partial(warm_parse, idle=idle, workers=workers, pos=pos)
    target = f'{func.__module__}:{func.__qualname__}'
    @wraps(func)
    def _f(*args, **kwargs):
        if args or kwargs: return func(*args, **kwargs)
        once,stop = _pop_flag('--warmpy-once'),_pop_flag('--warmpy-stop')
        if stop: return _stop_server(target)
        pargs,pa,pdb = parse_cli(func, pos=pos)
        if workers>0 and not (once or pdb) and os.environ.get('WARMPY')!='0' and hasattr(socket, 'send_fds'):
            if (code := _warm_call(target, pargs, pa, idle, workers)) is not None: return code
        return _run(trace(func) if pdb else func, pargs, pa)
    return _f


def _pop_flag(flag):
    "Remove `flag` from `sys.argv`, returning whether it was there"
    if flag not in sys.argv: return False
    sys.argv.remove(flag)
    return True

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
    return f'{metadata.version("warmpy")}|{top}={pv}|{sys.executable}'

def _send_frame(s, data): s.sendall(struct.pack('!I', len(data)) + data)

def _recvall(s, n, buf=b''):
    while len(buf) < n:
        got = s.recv(n - len(buf))
        if not got: raise ConnectionError('peer closed mid-frame')
        buf += got
    return buf

def _recv_frame(s, head=b''): return _recvall(s, struct.unpack('!I', _recvall(s, 4, head))[0])


def _in_sockdir(path):
    "chdir to the socket's directory, so AF_UNIX names stay under the OS path-length cap."
    return working_directory(path.parent)

def _try_connect(path, patience=1.0):
    "Connect to `path`. A refusal can be a server between bind and listen, so only unlink as stale after `patience` seconds."
    deadline = time.monotonic() + patience
    while True:
        s = socket.socket(socket.AF_UNIX)
        try:
            with _in_sockdir(path): s.connect(path.name)
            return s
        except FileNotFoundError: return None
        except OSError:
            if time.monotonic() >= deadline:
                with suppress(OSError): path.unlink()
                return None
            time.sleep(0.05)

def _spawn(target, path, idle, workers):
    with open(path.with_suffix('.log'), 'ab') as logf:
        subprocess.Popen([sys.executable, '-m', 'warmpy', target, str(path), str(idle), str(workers)],
            stdin=subprocess.DEVNULL, stdout=logf, stderr=logf, start_new_session=True)
    for _ in range(50):
        s = _try_connect(path)
        if s is not None: return s
        time.sleep(0.1)
    return None

def _request(s, req):
    s.sendall(req)
    old = signal.signal(signal.SIGINT, lambda *a: s.sendall(b'\x03'))
    try: return json.loads(_recv_frame(s))['exit']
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

def _warm_call(target, args, kw, idle, workers):
    "Return None only while it is safe to run the command locally."
    s = None
    try:
        req = json.dumps(dict(op='call', args=args, kw=kw, cwd=os.getcwd(), env=dict(os.environ))).encode()
        path, tok = _sockpath(target), _token(target).encode()
        for _ in range(2):
            s = _try_connect(path) or _spawn(target, path, idle, workers)
            if s is None: return
            if _recv_frame(s) == tok: break
            with s: _stop(s)
        else: return
        socket.send_fds(s, [struct.pack('!I', len(req))], [0, 1, 2])
    except Exception:
        if s is not None: s.close()
        return
    with s:
        try: return _request(s, req)
        except Exception as e: raise SystemExit(f'warmpy: command may have run, no exit status received: {e}') from None

def _run(func, args, kw):
    try:
        res = func(*args, **kw)
        return asyncio.run(res) if inspect.isawaitable(res) else res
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
    req = json.loads(_recv_frame(conn, buf))
    if req['op'] == 'stop':
        _send_frame(conn, b'{"exit": 0}')
        return True
    saved = [os.dup(i) for i in (0, 1, 2)]
    for i, fd in enumerate(fds):
        os.dup2(fd, i)
        os.close(fd)
    os.chdir(req['cwd'])
    os.environ.clear()
    os.environ.update(req['env'])
    active = threading.Event()
    active.set()
    threading.Thread(target=_watch, args=(conn, active), daemon=True).start()
    code = 0
    try:
        res = _run(func, req['args'], req['kw'])
        if isinstance(res, int): code = res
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
    while True:
        ctl.settimeout(idle)
        try: buf, fds, flags, addr = socket.recv_fds(ctl, 1, 1)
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

    def give(self, conn):
        "Keep the supervisor's copy open until completion. macOS breaks connections closed while in transit."
        socket.send_fds(self.ctl, [b'C'], [conn.fileno()])
        self.conn = conn

    def done(self):
        if self.conn: self.conn.close()
        self.conn = None
        try: return self.ctl.recv(1)
        except OSError: return b''


def _supervise(target, path, idle, cap):
    "Own the socket and assign pending requests to available workers."
    import selectors
    path = Path(path)
    sock = socket.socket(socket.AF_UNIX)
    try:
        with _in_sockdir(path): sock.bind(path.name)
    except OSError: return  # another supervisor won the race
    sock.listen()
    tok = _token(target).encode()
    sel = selectors.DefaultSelector()
    sel.register(sock, selectors.EVENT_READ)
    workers, pending, stopping = [], deque(), False

    def drop(w):
        sel.unregister(w.ctl)
        w.ctl.close()
        workers.remove(w)

    def dispatch():
        while pending:
            w = next((o for o in workers if o.conn is None), None)
            if w is None:
                if len(workers) >= cap: return
                w = _Worker(target, idle)
                workers.append(w)
                sel.register(w.ctl, selectors.EVENT_READ, w)
            try: w.give(pending[0])
            except OSError: drop(w)
            else: pending.popleft()

    try:
        while True:
            events = sel.select(timeout=idle)
            for key, _ in events:
                if w := key.data:
                    status = w.done()
                    if status != b'D': drop(w)
                    if status == b'S': stopping = True
                else:
                    conn, _ = sock.accept()
                    if stopping:
                        conn.close()
                        continue
                    try: _send_frame(conn, tok)
                    except OSError: conn.close()
                    else: pending.append(conn)
            dispatch()
            if (stopping or not events) and not any(w.conn for w in workers): break
    finally:
        path.unlink(missing_ok=True)
        for w in workers: w.ctl.close()

