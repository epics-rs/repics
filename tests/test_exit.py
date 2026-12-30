"""Interpreter exit with repics' threads still at work."""

import os
import subprocess
import sys

import pytest

SCRIPT = """
import asyncio, sys
from repics.ca.asyncio import caget, caput, camonitor
pv = sys.argv[1]
async def main():
    await caput(pv, 3, wait=True)
    await caget(pv)
    sub = camonitor(pv, lambda v: None)
    await asyncio.sleep(0.2)
    sub.close()
asyncio.run(main())
print("done")
"""


@pytest.mark.parametrize("run", range(10))
def test_exit_after_aio_camonitor_is_clean(ioc, run):
    # The dispatcher task is cancelled at loop close while its wait on the
    # hub is still on the runtime; that outcome must be posted before the
    # interpreter finalizes (it panicked in 8 of 20 runs before).
    p = subprocess.run([sys.executable, "-c", SCRIPT, ioc + "ai"], capture_output=True, text=True, timeout=30)
    assert p.returncode == 0, p.stderr
    assert "panicked" not in p.stderr, p.stderr
    assert p.stdout.strip() == "done"


SERVER_AND_CLIENT = """
from repics.pva import Context
from repics.pva.nt import NTScalar
from repics.pva.server import Server, SharedPV
server = Server(providers=[{"exit:x": SharedPV(nt=NTScalar("d"), initial=1.0)}], isolate=True)
ctxt = Context(conf=server.conf(), useenv=False)
assert float(ctxt.get("exit:x")) == 1.0
"""


@pytest.mark.parametrize("run", range(10))
def test_exit_with_a_server_and_a_client_open_is_clean(run):
    # The server's dispatcher thread is inside the extension when the
    # interpreter finalizes; Python 3.12 and older end it there.
    script = SERVER_AND_CLIENT + 'print("done")\n'
    p = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=30)
    assert p.returncode == 0, p.stderr
    assert p.stdout.strip() == "done"


FORK = """
import os, signal, sys, threading
got = threading.Event()
sub = ctxt.monitor("exit:x", lambda value: got.set())
assert got.wait(10)
pid = os.fork()
if pid == 0:
    signal.alarm(20)
    sys.exit(0)
print(os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]))
"""


@pytest.mark.skipif(not hasattr(os, "fork"), reason="no fork here")
@pytest.mark.parametrize("run", range(5))
def test_forked_child_exits_with_the_parents_monitor_open(run):
    # The child inherits the monitor but none of the threads that feed it.
    script = SERVER_AND_CLIENT + FORK
    p = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=60)
    assert p.returncode == 0, p.stderr
    assert p.stdout.strip() == "0", p.stderr


OWN_MONITOR_IN_THE_CHILD = """
import json, os, signal, sys, threading, time
from repics.pva import Context
from repics.pva.nt import NTScalar
from repics.pva.server import Server, SharedPV
r, w = os.pipe()
pid = os.fork()
if pid == 0:
    signal.alarm(20)
    ctxt = Context(conf=json.loads(os.read(r, 65536)), useenv=False)
    called = threading.Event()
    def slow(value):
        called.set()
        time.sleep(0.5)
        print("callback finished", flush=True)
    sub = ctxt.monitor("exit:x", slow)
    assert called.wait(10)
    sys.exit(0)
server = Server(providers=[{"exit:x": SharedPV(nt=NTScalar("d"), initial=1.0)}], isolate=True)
os.write(w, json.dumps(server.conf()).encode())
print(os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]))
"""


@pytest.mark.skipif(not hasattr(os, "fork"), reason="no fork here")
def test_forked_childs_own_monitor_finishes_its_callback_at_exit():
    p = subprocess.run([sys.executable, "-c", OWN_MONITOR_IN_THE_CHILD], capture_output=True, text=True, timeout=60)
    assert p.returncode == 0, p.stderr
    assert p.stdout.split("\n")[:2] == ["callback finished", "0"], p.stderr
