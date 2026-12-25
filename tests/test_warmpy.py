import json, os, select, signal, socket, subprocess, sys, threading

import pytest
from warmpy.core import _in_sockdir, _try_connect, _recv_frame, _send_frame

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
from fastcore.script import CliError, is_cli
from pathlib import Path

@warm_parse(pos=['path'])
async def main(path:Path=None, *ys:int, tot:bool=False):
    if not ys: raise CliError('missing numbers')
    if is_cli(main): print(f'{path.stem}:{sum(ys) if tot else ys[0]} pid={os.getpid()}')
    return path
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

def held(*processes):
    process,line = ready(*processes)
    return process, int(line.removeprefix('ready pid='))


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
    running = app.start('--msg', 'hold')
    assert held(running)[1] == worker
    assert app.run('--warmpy-stop').returncode == 0
    fresh = pid_of(app.run())
    assert fresh != worker and pid_of(app.run()) == fresh
    running.communicate(input='go\n', timeout=5)
    assert running.returncode == 0


@pytest.mark.parametrize('workers', [1, 4])
def test_cold_start_race_and_worker_limit(app, workers):
    (app.root/'app.py').write_text(APP.replace('@warm_parse', f'@warm_parse(workers={workers})'))
    processes = [app.start('--msg', 'hold') for _ in range(workers + 1)]
    waiting, active = set(processes), {}
    for _ in range(workers):
        process, pid = held(*waiting)
        waiting.remove(process)
        active[process] = pid
    assert len(set(active.values())) == workers  # calls remain overlapped until stdin releases them
    first = next(iter(active))
    output = [first.communicate(input='go\n', timeout=5)]
    _, pid = held(*waiting)
    assert pid == active[first]  # extra caller reuses the freed slot, not an additional worker
    output += [process.communicate(input='go\n', timeout=5) for process in processes if process is not first]
    assert all(process.returncode == 0 for process in processes), output
    assert pid_of(app.run()) in active.values()  # workers remain usable after the burst


def test_queued_client_survives_worker_exit(app):
    (app.root/'app.py').write_text(APP.replace('@warm_parse', '@warm_parse(workers=1)'))
    running = app.start('--msg', 'hold')
    _, worker = held(running)
    with _try_connect(next((app.root/'run').glob('*.sock'))) as queued:
        queued.settimeout(4)
        _recv_frame(queued)  # supervisor accepted this connection while its only worker was busy
        _send_frame(queued, b'{"op":"stop"}')
        os.kill(worker, signal.SIGKILL)
        assert json.loads(_recv_frame(queued))['exit']==0
    out,err = running.communicate(timeout=5)
    assert running.returncode and not out and 'may have run' in err, (out,err)

def test_worker_supervisor_and_version_recovery(app):
    worker = pid_of(app.run())
    os.kill(worker, signal.SIGKILL)
    result = app.run()
    assert result.returncode == 0 and pid_of(result) != worker
    probe = app.run('--msg', 'ppid')
    assert pid_of(probe) == pid_of(result)
    supervisor = int(probe.stdout.split()[0])
    os.kill(supervisor, signal.SIGKILL)
    path, = (app.root/'run').glob('*.sock')  # dead supervisor left its socket behind
    result = app.run()
    assert result.returncode == 0 and pid_of(app.run()) == pid_of(result)
    assert app.run('--warmpy-stop').returncode == 0

    with socket.socket(socket.AF_UNIX) as server:
        with _in_sockdir(path): server.bind(path.name)
        server.listen()
        server.settimeout(5)
        requests = []
        def outdated():
            connection, _ = server.accept()
            with connection:
                connection.settimeout(5)
                _send_frame(connection, b'WRONG')
                requests.append(json.loads(_recv_frame(connection)))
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
    args = ['notes.md', '2', '3', '4', '--xtra', 'tot#1']
    first = app.run(*args)
    assert first.returncode == 0 and first.stdout.startswith('notes:9 pid='), first.stderr
    assert pid_of(app.run(*args)) == pid_of(first)
    cold = app.run(*args, '--warmpy-once')
    assert cold.returncode == 0 and cold.stdout.startswith('notes:9 pid=') and pid_of(cold) != pid_of(first)
    failure = app.run('notes.md')
    assert failure.returncode == 1 and failure.stderr.strip() == 'missing numbers'
