"""repics.pva.Context against a p4p server."""

from __future__ import annotations

import asyncio
import pickle
import threading
import time

import numpy as np
import pytest

from repics import CaError, PvaDisconnected, PvaError, PvaRemoteError, PvaTimeout
from repics.pva import Cancelled, Context, Disconnected, Finished, Type, Value
from repics.pva.asyncio import Context as AsyncContext
from repics.pva.nt import NTURI

IMAGE_SHAPE = (1000, 1000)


@pytest.fixture(scope="module")
def ctxt(p4p_conf):
    with Context("pva", conf=p4p_conf, useenv=False) as C:
        yield C


@pytest.fixture(autouse=True)
def _name(pvname):
    global name
    name = pvname


def _wait(pred, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if pred():
            return True
        time.sleep(0.01)
    return False


def test_the_context_names_its_provider(ctxt):
    assert ctxt.name == AsyncContext.name == "pva"


def test_get_scalar_metadata(ctxt):
    v = ctxt.get(name("scalar"))
    assert v == 1.5
    assert v.name == name("scalar")
    assert (v.severity, v.status) == (1, 3)
    assert v.raw_stamp == (1700000000, 42)
    assert abs(v.timestamp - 1700000000.000000042) < 1e-6
    assert v.units == "mm"
    assert (v.lower_disp_limit, v.upper_disp_limit) == (-10.0, 10.0)
    assert (v.lower_ctrl_limit, v.upper_ctrl_limit) == (-5.0, 5.0)
    assert (v.upper_warning_limit, v.upper_alarm_limit) == (4.0, 8.0)
    assert isinstance(v.raw, Value)
    assert v.raw.getID() == "epics:nt/NTScalar:1.0"
    assert v.raw.alarm.message == "HIGH"


def test_get_raw_value_and_type(ctxt):
    V = ctxt.get(name("scalar")).raw
    assert V["value"] == 1.5
    assert V.display.units == "mm"
    assert set(V.keys()) >= {"value", "alarm", "timeStamp", "display", "control", "valueAlarm"}
    assert "value" in V.changedSet()
    T = V.type()
    assert T.getID() == "epics:nt/NTScalar:1.0"
    assert T["value"] == "d"
    assert T["alarm"].getID() == "alarm_t"
    assert dict(V.todict()["alarm"]) == {"severity": 1, "status": 3, "message": "HIGH"}
    info = ctxt.info(name("scalar"))
    assert info.getID() == "epics:nt/NTScalar:1.0"
    assert list(info) == list(T)


def test_get_string_and_array(ctxt):
    assert ctxt.get(name("string")) == "hello"
    a = ctxt.get(name("array"))
    assert isinstance(a, np.ndarray)
    np.testing.assert_array_equal(a, np.arange(5, dtype="f8"))
    assert a.element_count == 5


def test_get_list(ctxt):
    got = ctxt.get([name("integer"), name("string")])
    assert got == [7, "hello"]
    assert [g.name for g in got] == [name("integer"), name("string")]

def test_get_list_reports_each_entry(ctxt):
    with pytest.raises(PvaTimeout):
        ctxt.get([name("nope"), name("string")], timeout=0.3)
    got = ctxt.get([name("nope"), name("string")], timeout=0.3, throw=False)
    assert isinstance(got[0], PvaTimeout)
    assert got[1] == "hello"
    with pytest.raises(ValueError):
        ctxt.get([name("string")], request=[None, None])


def test_get_list_runs_as_one_batch(ctxt):
    # five searches that each time out after 0.3 s overlap: one batch ends
    # near 0.3 s, a sequential loop could not end before 1.5 s
    t0 = time.monotonic()
    got = ctxt.get([name(f"nope{i}") for i in range(5)], timeout=0.3, throw=False)
    elapsed = time.monotonic() - t0
    assert all(isinstance(g, PvaTimeout) for g in got)
    assert elapsed < 1.0, elapsed


def test_put_list_mixes_values_and_bare_values(ctxt):
    V = ctxt.get(name("integer")).raw
    V.unmark()
    V.value = 12
    try:
        assert ctxt.put([name("integer"), name("scalar")], [V, 2.5]) == [None, None]
        assert ctxt.get([name("integer"), name("scalar")]) == [12, 2.5]
    finally:
        ctxt.put([name("integer"), name("scalar")], [7, 1.5])
    with pytest.raises(ValueError):
        ctxt.put([name("integer"), name("scalar")], [1])


def test_put_list_value_that_cannot_be_built_fails_only_its_entry(ctxt):
    try:
        got = ctxt.put([name("integer"), name("scalar")], ["abc", 2.5], throw=False)
        assert isinstance(got[0], ValueError)
        assert got[1] is None
        assert ctxt.get([name("integer"), name("scalar")]) == [7, 2.5]
        with pytest.raises(ValueError):
            ctxt.put([name("integer"), name("scalar")], ["abc", 3.5])
        assert ctxt.get(name("scalar")) == 3.5
    finally:
        ctxt.put(name("scalar"), 1.5)


def test_put_list_reports_each_entry(ctxt):
    # an entry that fails while its current value is read, one the handler
    # refuses, and one that succeeds, in one call
    got = ctxt.put([name("nope"), name("integer"), name("scalar")], [1, 1000, 2.5], timeout=0.3, throw=False)
    try:
        assert isinstance(got[0], PvaTimeout)
        assert isinstance(got[1], PvaRemoteError)
        assert got[2] is None
        assert ctxt.get([name("integer"), name("scalar")]) == [7, 2.5]
        with pytest.raises(PvaRemoteError):
            ctxt.put([name("integer"), name("scalar")], [1000, 3.5])
        # throw=True raises after every entry was attempted
        assert ctxt.get(name("scalar")) == 3.5
    finally:
        ctxt.put(name("scalar"), 1.5)



def test_put_scalar_and_dict(ctxt, p4p_pvs):
    _, pvs, _ = p4p_pvs
    try:
        ctxt.put(name("scalar"), 2.5)
        assert ctxt.get(name("scalar")) == 2.5
        ctxt.put(name("scalar"), {"value": 3.0, "alarm": {"severity": 2}})
        v = ctxt.get(name("scalar"))
        assert (v, v.severity) == (3.0, 2)
        # the server's stored value must carry both fields (a marked-delta put)
        cur = pvs["scalar"].current()
        assert (cur.raw.value, cur.raw.alarm.severity) == (3.0, 2)
    finally:
        ctxt.put(name("scalar"), {"value": 1.5, "alarm": {"severity": 1}})
    v = ctxt.get(name("scalar"))
    assert (v, v.severity, v.raw.timeStamp.secondsPastEpoch) == (1.5, 1, 1700000000)


def test_put_value_marks_only(ctxt):
    V = ctxt.get(name("integer")).raw
    V.unmark()
    V.value = 11
    assert V.changedSet() == {"value"}
    ctxt.put(name("integer"), V)
    assert ctxt.get(name("integer")) == 11
    ctxt.put(name("integer"), 7)


def test_put_a_member_value_sends_what_is_marked_in_it(ctxt):
    V = Value(ctxt.get(name("scalar")).raw.type())
    V["alarm.status"] = 5
    try:
        ctxt.put(name("scalar"), {"value": 2.5, "alarm": V.alarm})
        v = ctxt.get(name("scalar"))
        assert (v, v.raw.alarm.todict()) == (2.5, {"severity": 1, "status": 5, "message": "HIGH"})
    finally:
        ctxt.put(name("scalar"), {"value": 1.5, "alarm": {"status": 3}})


@pytest.mark.parametrize("nothing", [{}, "unmarked"])
def test_a_put_with_nothing_marked_reaches_the_handler(ctxt, p4p_pvs, nothing):
    _, pvs, _ = p4p_pvs
    if nothing == "unmarked":
        nothing = Value(ctxt.get(name("counted")).raw.type())
    before = pvs["counted"].current().raw.value
    ctxt.put(name("counted"), nothing, process=True)
    assert ctxt.get(name("counted")) == before + 1


def test_put_rejected_by_handler(ctxt):
    with pytest.raises(PvaRemoteError, match="too big"):
        ctxt.put(name("scalar"), 1000.0)
    err = ctxt.put(name("scalar"), 1000.0, throw=False)
    assert isinstance(err, PvaRemoteError)
    assert ctxt.get(name("scalar")) == 1.5


def test_put_get_false_builds_from_the_put_type(ctxt, p4p_pvs):
    # no read: the value is built from the type the put operation reports,
    # so an unassigned field is the type's default, not the live value
    _, pvs, _ = p4p_pvs
    try:
        ctxt.put(name("scalar"), {"value": 4.5, "alarm": {"severity": 3}}, get=False)
        cur = pvs["scalar"].current()
        assert (cur.raw.value, cur.raw.alarm.severity) == (4.5, 3)
        ctxt.put([name("integer"), name("scalar")], [9, 5.5], get=False)
        assert (ctxt.get(name("integer")), ctxt.get(name("scalar"))) == (9, 5.5)
    finally:
        ctxt.put(name("integer"), 7)
        ctxt.put(name("scalar"), {"value": 1.5, "alarm": {"severity": 1}})


def test_put_op_reads_back_on_the_put_operation(ctxt):
    # the raw op handed to build: the readback comes with the open op, once
    seen = []

    def build(i, op):
        cur = op.current()
        seen.append((i, "alarm" in op.type.keys(), cur.value, op.current()))
        cur.unmark()
        cur.value = 2.0
        return cur

    assert ctxt._raw.put_many([(name("scalar"), None, True)], build) == [None]
    assert seen == [(0, True, 1.5, None)]
    assert ctxt.get(name("scalar")) == 2.0

    def build(i, op):
        seen.append(op.current())
        V = Value(op.type)
        V.value = 1.5
        return V

    assert ctxt._raw.put_many([(name("scalar"), None, False)], build) == [None]
    assert seen[1:] == [None]
    assert ctxt.get(name("scalar")) == 1.5


def test_put_wait_process(ctxt):
    ctxt.put(name("integer"), 8, wait=True)
    assert ctxt.get(name("integer")) == 8
    ctxt.put(name("integer"), 7, process=False, wait=False)
    assert ctxt.get(name("integer")) == 7
    with pytest.raises(ValueError):
        ctxt.put(name("integer"), 7, request="field()", wait=True)


def test_enum(ctxt):
    v = ctxt.get(name("enum"))
    assert v == 1
    assert v.choice == "On"
    assert v.enums == ["Off", "On", "Auto"]
    ctxt.put(name("enum"), "Auto")
    assert ctxt.get(name("enum")).choice == "Auto"
    ctxt.put(name("enum"), 0)
    assert ctxt.get(name("enum")).choice == "Off"
    ctxt.put(name("enum"), 1)


def test_table(ctxt):
    rows = ctxt.get(name("table"))
    assert rows.labels == ["name", "x", "n"]
    assert [dict(r) for r in rows] == [
        {"name": "a", "x": 1.0, "n": 1},
        {"name": "b", "x": 2.5, "n": 2},
    ]
    assert isinstance(rows[1]["x"], float)


def test_ndarray_zero_copy(ctxt, p4p_pvs):
    _, _, image = p4p_pvs
    a = ctxt.get(name("ndarray"))
    assert a.shape == IMAGE_SHAPE
    assert a.size >= 1_000_000
    assert a.dtype == np.uint16
    np.testing.assert_array_equal(a, image)
    assert a.attrib["ColorMode"] == 0
    # Zero copy: the array is a view over memory the Rust Arc<[u16]> owns.
    # The base chain ends at the PyCapsule holding that Arc, and every view
    # in the chain starts at the same address.
    chain = []
    base = a
    while isinstance(base, np.ndarray):
        chain.append(base)
        base = base.base
    assert type(base).__name__ == "PyCapsule", chain
    assert all(not x.flags.owndata for x in chain)
    assert len({x.ctypes.data for x in chain}) == 1
    assert not a.flags.writeable
    with pytest.raises(ValueError):
        a[0, 0] = 1


def test_rpc(ctxt):
    arg = NTURI([("a", "d"), ("b", "d")]).wrap(name("scalar"), kws={"a": 1.25, "b": 2.0})
    assert arg.getID() == "epics:nt/NTURI:1.0"
    r = ctxt.rpc(name("scalar"), arg)
    assert r == 3.25
    assert r.raw.getID() == "epics:nt/NTScalar:1.0"


@pytest.mark.parametrize("policy", [{}, {"nt": False}, {"unwrap": {"epics:nt/NTScalar:1.0": lambda V: V.value}}])
def test_rpc_answered_without_a_value(p4p_conf, policy):
    arg = NTURI([]).wrap(name("command"))
    with Context("pva", conf=p4p_conf, useenv=False, **policy) as C:
        assert C.rpc(name("command"), arg) is None
        assert C.rpc(name("command"), arg, throw=False) is None


def test_rpc_without_an_argument(ctxt):
    assert ctxt.rpc(name("echo"), None).todict() == {}


def test_an_rpc_reply_counts_as_marked(ctxt):
    spec = [("a", "i"), ("s", ("S", None, [("b", "i")]))]
    reply = ctxt.rpc(name("echo"), Value(Type(spec), {"a": 1}))
    assert reply.changedSet() == {"a", "s.b"}
    assert Value(Type([("r", ("S", None, spec))]), {"r": reply}).todict() == {"r": {"a": 1, "s": {"b": 0}}}
    reply.unmark("s")
    assert reply.changedSet() == {"a"}


def test_a_refusal_is_the_servers_text_alone(ctxt):
    with pytest.raises(PvaRemoteError) as rpc:
        ctxt.rpc(name("refusing"), None)
    with pytest.raises(PvaRemoteError) as put:
        ctxt.put(name("refusing"), 1)
    assert str(rpc.value) == str(put.value) == "not while it moves"


def test_the_errors_are_the_builtins_p4p_raises(ctxt):
    with pytest.raises(TimeoutError, match="timed out after 0.2 s"):
        ctxt.rpc(name("nobody-serves-this"), None, timeout=0.2)
    with pytest.raises(RuntimeError, match="not while it moves"):
        ctxt.rpc(name("refusing"), None)
    assert issubclass(PvaTimeout, asyncio.TimeoutError)
    assert issubclass(PvaDisconnected, RuntimeError)
    assert issubclass(Finished, Disconnected) and issubclass(Cancelled, RuntimeError)
    for cls in (PvaTimeout, PvaDisconnected, PvaRemoteError):
        assert issubclass(cls, PvaError) and not issubclass(cls, CaError)
        e = pickle.loads(pickle.dumps(cls("why")))
        assert (type(e), repr(e)) == (cls, f"{cls.__name__}('why')")


def test_monitor(ctxt, p4p_pvs):
    _, pvs, _ = p4p_pvs
    got = []
    ready = threading.Event()

    def cb(v):
        got.append(v)
        ready.set()

    with ctxt.monitor(name("integer"), cb, notify_disconnect=True) as sub:
        assert sub.name == name("integer")
        assert _wait(lambda: len(got) >= 2)
        assert isinstance(got[0], Disconnected)
        assert got[1] == 7
        assert got[1].raw.changedSet() >= {"value"}
        pvs["integer"].post(20)
        pvs["integer"].post(21)
        assert _wait(lambda: len(got) >= 4)
        assert [int(g) for g in got[2:4]] == [20, 21]
        assert got[3].raw.changedSet() == {"value"}
        sub.pause()
        time.sleep(0.2)  # STOP is in flight; let the server apply it
        n = len(got)
        pvs["integer"].post(30)
        time.sleep(0.2)
        assert len(got) == n
        sub.resume()
        assert _wait(lambda: len(got) > n)
        assert got[-1] == 30
    pvs["integer"].post(7)


def test_monitor_squashes_when_slow(ctxt, p4p_pvs):
    _, pvs, _ = p4p_pvs
    got = []
    entered = threading.Event()
    gate = threading.Event()

    def cb(v):
        entered.set()
        gate.wait(5.0)
        got.append(int(v))

    with ctxt.monitor(name("integer"), cb, limit=2):
        # Post only once the monitor is running: the p4p server can hold a
        # post that lands in its START window until the next post.
        assert entered.wait(5.0)
        for i in range(50):
            pvs["integer"].post(100 + i)
        time.sleep(0.2)
        gate.set()
        assert _wait(lambda: got and got[-1] == 149)
    # limit=2 plus the one in flight: far fewer than 51 deliveries, newest kept
    assert len(got) < 20
    pvs["integer"].post(7)


def test_monitor_with_queue(ctxt):
    import queue

    q = queue.Queue()
    with ctxt.monitor(name("string"), lambda v: None, queue=q):
        job = q.get(timeout=5.0)
    assert callable(job)
    job()


def test_missing_pv_times_out(ctxt):
    t0 = time.monotonic()
    with pytest.raises(PvaTimeout):
        ctxt.get(name("nope"), timeout=0.3)
    assert time.monotonic() - t0 < 2.0
    err = ctxt.get(name("nope"), timeout=0.3, throw=False)
    assert isinstance(err, PvaTimeout)


def test_put_connect_timeout_bounds_an_unbounded_put(ctxt):
    t0 = time.monotonic()
    with pytest.raises(PvaTimeout):
        ctxt.put(name("nope"), 1, timeout=None, connect_timeout=0.3)
    assert time.monotonic() - t0 < 2.0
    got = ctxt.put([name("nope"), name("integer")], [1, 7], timeout=None, connect_timeout=0.3, throw=False)
    assert isinstance(got[0], PvaTimeout)
    assert got[1] is None


def test_put_timeout_bounds_the_opening_too(ctxt):
    t0 = time.monotonic()
    with pytest.raises(PvaTimeout) as ei:
        ctxt.put(name("nope"), 1, timeout=0.3, connect_timeout=30.0)
    assert time.monotonic() - t0 < 2.0
    assert str(ei.value) == "timed out after 0.3 s"


def test_put_timeout_names_the_seconds_given_not_what_was_left():
    from p4p.nt import NTScalar
    from p4p.server import Server
    from p4p.server.thread import SharedPV

    class Silent:
        def put(self, pv, op):
            pass

    def build(i, op):
        time.sleep(0.2)  # of the 0.5 s, before the server is asked
        V = Value(op.type)
        V.value = 8
        return V

    pv = SharedPV(handler=Silent(), nt=NTScalar("i"), initial=7)
    with Server(providers=[{"repics-pva-silent:x": pv}], isolate=True) as S:
        with Context("pva", conf=S.conf(), useenv=False) as C:
            C.connect("repics-pva-silent:x", timeout=30.0)
            (e,) = C._raw.put_many([("repics-pva-silent:x", None, False)], build, timeout=0.5)
    assert isinstance(e, PvaTimeout) and str(e) == "timed out after 0.5 s"


def test_put_while_the_server_is_down_fails_at_the_connect_bound_and_is_never_sent():
    from p4p.nt import NTScalar
    from p4p.server import Server
    from p4p.server.thread import SharedPV

    class Store:
        def put(self, pv, op):
            pv.post(op.value().raw)
            op.done()

    pv = SharedPV(handler=Store(), nt=NTScalar("i"), initial=7)
    providers = [{"repics-pva-drop:x": pv}]
    S = Server(providers=providers, isolate=True)
    conf = S.conf()  # the restart reuses these ports, so the client finds it again
    try:
        with Context("pva", conf=conf, useenv=False) as C:
            C.put("repics-pva-drop:x", 8)
            S.stop()
            t0 = time.monotonic()
            with pytest.raises(PvaTimeout):
                C.put("repics-pva-drop:x", 77, timeout=None, connect_timeout=0.3)
            assert time.monotonic() - t0 < 2.0
            S = Server(providers=providers, conf=conf, useenv=False)
            assert C.get("repics-pva-drop:x", timeout=10.0) == 8
            time.sleep(0.5)
            assert pv.current() == 8
    finally:
        S.stop()


def test_put_whose_server_is_lost_while_it_runs_is_not_sent_again():
    from p4p.nt import NTScalar
    from p4p.server import Server
    from p4p.server.thread import SharedPV

    puts = []
    first = threading.Event()

    class Slow:
        def put(self, pv, op):
            puts.append(op.value())
            if first.is_set():
                op.done()
            first.set()

    pv = SharedPV(handler=Slow(), nt=NTScalar("i"), initial=7)
    providers = [{"repics-pva-lost:x": pv}]
    S = Server(providers=providers, isolate=True)
    conf = S.conf()  # the restart reuses these ports, so the client finds it again
    lost = []

    def put():
        try:
            C.put("repics-pva-lost:x", 8, timeout=20.0)
        except Disconnected as e:
            lost.append(str(e))

    try:
        with Context("pva", conf=conf, useenv=False) as C:
            t = threading.Thread(target=put)
            t.start()
            assert first.wait(10.0)
            S.stop()
            S = Server(providers=providers, conf=conf, useenv=False)
            t.join(30.0)
            assert C.get("repics-pva-lost:x", timeout=10.0) == 7
        assert puts == [8]
        assert lost and "not known whether it was executed" in lost[0]
    finally:
        S.stop()


def test_connect(ctxt):
    host = ctxt.connect(name("scalar"))
    assert host.startswith("127.0.0.1:")


def test_context_useenv_false_ignores_environment(monkeypatch, p4p_conf):
    monkeypatch.setenv("EPICS_PVA_ADDR_LIST", "192.0.2.1")
    monkeypatch.setenv("EPICS_PVA_AUTO_ADDR_LIST", "NO")
    with Context("pva", conf=p4p_conf, useenv=False) as C:
        assert C.get(name("string")) == "hello"
