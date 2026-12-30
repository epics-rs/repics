"""What a forked child may do with repics, by what its parent did before."""

import os
import subprocess
import sys

import pytest

pytestmark = pytest.mark.skipif(not hasattr(os, "fork"), reason="no fork here")

PARENT = """
import asyncio, gc, os, signal, sys, threading
import repics._context, repics.ca.asyncio, repics.ca.server, repics.pva.asyncio, repics.pva.server
from repics import ca, pva
from repics.pv import PV, get_pv
from repics.pva.nt import NTScalar

def forked(child):
    pid = os.fork()
    if pid == 0:
        signal.alarm(20)
        child()
        sys.exit(0)
    return os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1])

def attempt(what):
    print(what, end=" -> ", flush=True)
    try:
        exec(what, globals())
    except RuntimeError as e:
        print("refused" if "'spawn'" in str(e) and "'forkserver'" in str(e) else e, flush=True)
    else:
        print("done", flush=True)

def attempts():
    for what in sys.argv[2:]:
        attempt(what)

seen, more = [], threading.Condition()

def saw(value):
    with more:
        seen.append(float(value))
        more.notify_all()

def wait_for(value):
    with more:
        assert more.wait_for(lambda: value in seen, 20), seen
"""

CA = """
name = sys.argv[1]
change = lambda value: ca.caput(name, value, wait=True)
change(1.0)
sub = ca.camonitor(name, saw)
pv = PV(name, callback=lambda **kw: saw(kw["value"] + 100))
"""

PVA = """
shared = pva.server.SharedPV(nt=NTScalar("d"), initial=1.0)
server = pva.server.Server(providers=[{"fork:x": shared}], isolate=True)
conf = server.conf()
ctxt = pva.Context(conf=conf, useenv=False)
sub = ctxt.monitor("fork:x", saw)
change = shared.post
"""

USE = """
change(2.0)
wait_for(2.0)
print("child", forked(attempts))
change(3.0)
wait_for(3.0)
print("parent goes on")
"""

CA_OPERATIONS = [
    "ca.caget(name)",
    "ca.caget('fork:other', timeout=1)",
    "ca.caput(name, 9.0)",
    "ca.caput(name, 9.0, wait=True)",
    "ca.camonitor(name, print)",
    "ca.connect(name)",
    "ca.cainfo(name)",
    "PV(name)",
    "pv.get()",
    "pv.char_value",
    "pv.precision",
    "pv.severity",
    "pv.add_callback(print)",
    "pv.run_callbacks()",
    "pv.put(9.0)",
    "pv.wait_for_connection()",
    "asyncio.run(ca.asyncio.caget(name))",
    "asyncio.run(ca.asyncio.caput(name, 9.0))",
    "ca.server.SharedPV(initial=0.0)",
    "ca.server.Server(providers=[{}], isolate=True)",
]

PVA_OPERATIONS = [
    "ctxt.get('fork:x')",
    "ctxt.put('fork:x', 9.0)",
    "ctxt.monitor('fork:x', print)",
    "ctxt.rpc('fork:x', shared_value)",
    "pva.Context(conf=conf, useenv=False)",
    "asyncio.run(pva.asyncio.Context(conf=conf, useenv=False).get('fork:x'))",
    "shared.post(9.0)",
    "shared.current()",
    "pva.server.SharedPV(nt=NTScalar('d'), initial=0.0)",
    "pva.server.Server(providers=[{}], isolate=True)",
]

CA_CLOSINGS = ["pv.disconnect()", "del pv", "sub.close()", "del sub"]

PVA_CLOSINGS = [
    "sub.__exit__(None, None, None)",
    "del sub",
    "ctxt.__exit__(None, None, None)",
    "del ctxt",
    "shared.close(sync=True)",
    "server.stop()",
    "del server, shared",
]

CA_NAMES = [
    "repr(pv)",
    "str(pv)",
    "pv.pvname",
    "pv.connected",
    "repr(sub)",
    "sub.name",
    "assert provider.keys() == ['fork:y']",
    "gc.collect()",
]

PVA_NAMES = [
    "repr(shared)",
    "repr(sub)",
    "sub.name",
    "repr(ctxt)",
    "repr(server)",
    "server.conf()",
    "repr(value)",
    "assert provider.keys() == ['fork:x']",
    "gc.collect()",
]


def run(script, *args):
    p = subprocess.run([sys.executable, "-c", PARENT + script, *args], capture_output=True, text=True, timeout=60)
    assert p.returncode == 0, p.stdout + p.stderr
    assert "Traceback" not in p.stderr, p.stderr
    return p.stdout.splitlines()


def outcomes(whats, outcome):
    return [f"{what} -> {outcome}" for what in whats] + ["child 0", "parent goes on"]


def test_child_of_a_parent_that_used_ca_is_refused(ioc):
    assert run(CA + USE, ioc + "ai", *CA_OPERATIONS) == outcomes(CA_OPERATIONS, "refused")


def test_child_of_a_parent_that_used_pva_is_refused():
    script = PVA + "shared_value = ctxt.get('fork:x').raw\n" + USE
    assert run(script, "", *PVA_OPERATIONS) == outcomes(PVA_OPERATIONS, "refused")


def test_child_closes_what_its_parent_has_open_over_ca(ioc):
    # The monitors are the parent's: they go on.
    assert run(CA + USE, ioc + "ai", *CA_CLOSINGS) == outcomes(CA_CLOSINGS, "done")


def test_child_closes_what_its_parent_has_open_over_pva():
    assert run(PVA + USE, "", *PVA_CLOSINGS) == outcomes(PVA_CLOSINGS, "done")


def test_child_may_name_what_it_inherited_over_ca(ioc):
    script = """
provider = ca.server.StaticProvider()
provider.add("fork:y", ca.server.SharedPV(initial=0.0))
"""
    assert run(CA + script + USE, ioc + "ai", *CA_NAMES) == outcomes(CA_NAMES, "done")


def test_child_may_name_what_it_inherited_over_pva():
    script = """
provider = pva.server.StaticProvider()
provider.add("fork:x", shared)
value = ctxt.get("fork:x")
"""
    assert run(PVA + script + USE, "", *PVA_NAMES) == outcomes(PVA_NAMES, "done")


def test_child_forked_before_repics_is_used_works_and_may_fork_as_well():
    use = f"""
def use(what):
    exec({PVA!r}, globals())
    change(2.0)
    wait_for(2.0)
    print(what, float(ctxt.get("fork:x")), flush=True)

def child():
    use("child")
    print("grandchild", forked(lambda: attempt("ctxt.get('fork:x')")), flush=True)

print("child", forked(child), flush=True)
use("parent")
"""
    assert run(use) == ["child 2.0", "ctxt.get('fork:x') -> refused", "grandchild 0", "child 0", "parent 2.0"]


def test_child_does_not_wait_for_an_asyncio_pv_to_lose_its_clients():
    script = """
import repics.pva.server.asyncio as aio
loop = asyncio.new_event_loop()
threading.Thread(target=loop.run_forever, daemon=True).start()
def on_loop(coro):
    return asyncio.run_coroutine_threadsafe(coro, loop).result(20)
async def serve():
    return aio.SharedPV(nt=NTScalar("d"), initial=1.0)
shared = on_loop(serve())
server = pva.server.Server(providers=[{"fork:x": shared}], isolate=True)
ctxt = pva.Context(conf=server.conf(), useenv=False)
sub = ctxt.monitor("fork:x", saw)
wait_for(1.0)
async def close():
    await shared.close(sync=True)
print("child", forked(lambda: attempt("asyncio.run(close())")))
sub.close()
"""
    assert run(script) == ["asyncio.run(close()) -> done", "child 0"]


def test_child_drops_what_another_thread_kept_to_itself_as_lost():
    # CPython drops another thread's `threading.local` before any fork hook.
    keep = """
class Kept:
    def __del__(self):
        attempt("ctxt.get('fork:x')")
local, kept, over = threading.local(), threading.Event(), threading.Event()
def keep():
    local.kept = Kept()
    kept.set()
    over.wait()
thread = threading.Thread(target=keep)
thread.start()
kept.wait()
print("child", forked(lambda: print("forked", flush=True)), flush=True)
over.set()
thread.join()
"""
    get = "ctxt.get('fork:x') -> "
    assert run(PVA + keep, "") == [get + "refused", "forked", "child 0", get + "done"]


def test_child_is_refused_in_a_fork_hook_older_than_repics():
    script = """
import os, sys
def hook():
    try:
        Context(conf={}, useenv=False)
    except RuntimeError as e:
        print("refused" if "'spawn'" in str(e) else e, flush=True)
os.register_at_fork(after_in_child=hook)
from repics.pva import Context
Context(conf={}, useenv=False)
pid = os.fork()
if pid == 0:
    os._exit(0)
os.waitpid(pid, 0)
"""
    p = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=30)
    assert (p.returncode, p.stdout) == (0, "refused\n"), p.stderr


@pytest.mark.parametrize("queue", ["CaWorkQueue", "PvaWorkQueue"])
def test_a_server_queue_made_before_the_fork_is_the_parents(queue):
    # The thread that drains it is not in the child.
    script = f"""
queue = repics._repics.{queue}()
print("child", forked(lambda: attempt("repics._repics.{queue}()")))
"""
    assert run(script) == [f"repics._repics.{queue}() -> refused", "child 0"]


def test_child_of_a_parent_that_used_pva_may_still_import_ca():
    script = """
import os, sys
from repics.pva import Context
Context(conf={}, useenv=False)
pid = os.fork()
if pid == 0:
    import repics.ca, repics.pv
    sys.exit(0)
print(os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]))
"""
    p = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=30)
    assert (p.returncode, p.stdout) == (0, "0\n"), p.stderr


@pytest.mark.parametrize(
    "lock, what, outcome",
    [
        ("repics._context._lock", "ca.caget(name)", "refused"),
        ("sub._dispatcher.lock", "ca.camonitor(name, print)", "refused"),
        ("repics.pv._pvs_lock", "get_pv('fork:other')", "refused"),
        ("pv._lock", "pv.disconnect()", "done"),
    ],
)
def test_child_does_not_wait_for_a_lock_another_thread_held(ioc, lock, what, outcome):
    held = f"""
held, forked_ = threading.Event(), threading.Event()
def hold(lock):
    with lock:
        held.set()
        forked_.wait()
threading.Thread(target=hold, args=({lock},)).start()
held.wait()
print("child", forked(attempts))
forked_.set()
"""
    assert run(CA + held, ioc + "ai", what) == [f"{what} -> {outcome}", "child 0"]
