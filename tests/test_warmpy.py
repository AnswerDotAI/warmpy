import hashlib, json, os, select, signal, socket, struct, subprocess, sys, threading

import pytest

APP = r'''
import os
from warmpy import warm_parse

@warm_parse
def main(
    msg:str='hi',  # Message, or stdin/cwd/env/ppid/boom
    code:int=0,    # Exit code
    sleep:float=0, # Delay before replying
):
    "warmpy test app"
    import sys, time
    if sleep:
        print('sleeping', flush=True)
        time.sleep(sleep)
    if msg == 'stdin': msg = sys.stdin.read().strip()
    elif msg == 'cwd': msg = os.getcwd()
    elif msg == 'env': msg = os.environ.get('WARMTEST', '')
    elif msg == 'ppid': msg = str(os.getppid())
    elif msg == 'hold':
        print(f'ready pid={os.getpid()}', flush=True)
        sys.stdin.readline()
        msg = 'released'
    elif msg == 'boom': raise ValueError('boom')
    print(f'{msg} pid={os.getpid()}')
    return code
'''

VAR_APP = r'''
import os
from warmpy import warm_parse

@warm_parse
def main(x:int, *ys:int, tot:bool=False):
    "warmpy variadic test app"
    print(f'{x+sum(ys) if tot else x} pid={os.getpid()}')
'''


class App:
    def __init__(self, root):
        self.root, self.children = root, []
        (root/'app.py').write_text(APP)
        (root/'run').mkdir()
        self.env = dict(os.environ, PYTHONPATH=str(root), XDG_RUNTIME_DIR=str(root/'run'))
        self.command = [sys.executable, '-c', 'import sys; from app import main; sys.exit(main())']

    def run(self, *args, env=None, **kwargs):
        return subprocess.run(self.command + list(args), capture_output=True, text=True, timeout=30,
            env=self.env | (env or {}), **kwargs)

    def start(self, *args):
        process = subprocess.Popen(self.command + list(args), stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, text=True, env=self.env)
        self.children.append(process)
        return process


@pytest.fixture
def app(tmp_path):
    app = App(tmp_path)
    try: yield app
    finally:
        for process in app.children:
            if process.poll() is None: process.kill()
            process.communicate(timeout=5)
        app.run('--warmpy-stop')


def pid_of(result): return int(result.stdout.rsplit('pid=', 1)[1])


def ready(*processes):
    streams = {process.stdout: process for process in processes}
    readable = select.select(list(streams), [], [], 5)[0]
    assert readable, 'client did not become ready'
    return streams[readable[0]], readable[0].readline()


def test_transparent_calls_interrupt_and_restart(app):
    once = app.run('--msg', 'solo', '--warmpy-once')
    assert once.returncode == 0 and once.stdout.startswith('solo pid=') and not list((app.root/'run').iterdir())
    first = app.run()
    assert first.returncode == 0 and first.stdout.startswith('hi pid='), first.stderr
    worker = pid_of(first)
    assert pid_of(app.run()) == worker
    result = app.run('--msg', 'bye', '--code', '3')
    assert result.returncode == 3 and result.stdout.startswith('bye pid=') and pid_of(result) == worker
    result = app.run('--msg', 'stdin', input='knock knock')
    assert result.stdout.startswith('knock knock pid=') and pid_of(result) == worker
    sub = app.root/'sub'
    sub.mkdir()
    result = app.run('--msg', 'cwd', cwd=sub)
    assert result.stdout.startswith(f'{sub} pid=') and pid_of(result) == worker
    result = app.run('--msg', 'env', env={'WARMTEST': 'zap'})
    assert result.stdout.startswith('zap pid=') and pid_of(result) == worker
    result = app.run('--msg', 'env')
    assert result.stdout.startswith(' pid=') and pid_of(result) == worker  # per-call environment doesn't leak
    result = app.run('--msg', 'boom')
    assert result.returncode == 1 and 'ValueError: boom' in result.stderr and not result.stdout
    assert pid_of(app.run()) == worker
    process = app.start('--sleep', '10')
    assert ready(process)[1] == 'sleeping\n'
    process.send_signal(signal.SIGINT)
    process.communicate(timeout=5)
    assert process.returncode == 130 and pid_of(app.run()) == worker
    cold = app.run(env={'WARMPY': '0'})
    assert cold.returncode == 0 and pid_of(cold) != worker
    assert pid_of(app.run()) == worker  # bypass didn't stop or replace the warm worker
    assert app.run('--warmpy-stop').returncode == 0
    assert pid_of(app.run()) != worker


@pytest.mark.parametrize('workers', [1, 4])
def test_cold_start_race_and_worker_limit(app, workers):
    (app.root/'app.py').write_text(APP.replace('@warm_parse', f'@warm_parse(workers={workers})'))
    processes = [app.start('--msg', 'hold') for _ in range(workers + 1)]
    waiting, active = set(processes), {}
    for _ in range(workers):
        process, line = ready(*waiting)
        waiting.remove(process)
        active[process] = int(line.rsplit('pid=', 1)[1])
    assert len(set(active.values())) == workers  # calls remain overlapped until stdin releases them
    first = next(iter(active))
    output = [first.communicate(input='go\n', timeout=5)]
    queued, line = ready(*waiting)
    assert int(line.rsplit('pid=', 1)[1]) == active[first]  # extra caller reuses the freed slot, not an additional worker
    output += [process.communicate(input='go\n', timeout=5) for process in processes if process is not first]
    assert all(process.returncode == 0 for process in processes), output
    assert pid_of(app.run()) in active.values()  # workers remain usable after the burst


def test_worker_supervisor_and_version_recovery(app):
    worker = pid_of(app.run())
    os.kill(worker, signal.SIGKILL)
    result = app.run()
    assert result.returncode == 0 and pid_of(result) != worker
    supervisor = int(app.run('--msg', 'ppid').stdout.split()[0])
    os.kill(supervisor, signal.SIGKILL)
    assert list((app.root/'run').glob('*.sock'))  # dead supervisor left its socket behind
    assert app.run().returncode == 0  # stale socket is removed and a new supervisor takes over
    assert app.run('--warmpy-stop').returncode == 0

    h = hashlib.sha1(f'app:main|{sys.executable}'.encode()).hexdigest()[:16]
    path = app.root/'run'/f'warmpy-{h}.sock'
    with socket.socket(socket.AF_UNIX) as server:
        # chdir only for bind: Unix socket path-length limits also apply to pytest's temporary directories.
        previous = os.getcwd()
        os.chdir(path.parent)
        try: server.bind(path.name)
        finally: os.chdir(previous)
        server.listen()
        server.settimeout(5)
        requests = []
        def outdated():
            connection, _ = server.accept()
            with connection:
                connection.settimeout(5)
                connection.sendall(struct.pack('!I', 5) + b'WRONG')
                length = struct.unpack('!I', connection.recv(4))[0]
                requests.append(json.loads(connection.recv(length)))
                path.unlink()
        peer = threading.Thread(target=outdated)
        peer.start()
        try: result = app.run()
        finally: peer.join(timeout=5)
        assert not peer.is_alive() and requests == [{'op': 'stop'}]
    assert result.returncode == 0 and result.stdout.startswith('hi pid='), result.stderr
    assert pid_of(app.run()) == pid_of(result)


def test_variadic_arguments_warm_and_cold(app):
    (app.root/'app.py').write_text(VAR_APP)
    first = app.run('2', '3', '4', '--tot')
    assert first.returncode == 0 and first.stdout.startswith('9 pid='), first.stderr
    assert pid_of(app.run('2', '3', '4', '--tot')) == pid_of(first)
    cold = app.run('2', '3', '4', '--tot', '--warmpy-once')
    assert cold.returncode == 0 and cold.stdout.startswith('9 pid=') and pid_of(cold) != pid_of(first)
