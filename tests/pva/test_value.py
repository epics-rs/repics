"""Local Value / Type / nt semantics, no network."""

from __future__ import annotations

import subprocess
import sys

import numpy as np
import pytest

from repics.pva import Type, Value
from repics.pva.nt import NTEnum, NTNDArray, NTScalar, NTTable, NTURI


def test_type_and_value_basics():
    T = Type([("value", "d"), ("a", ("S", None, [("b", "i"), ("c", "as")]))], id="x:y")
    assert T.getID() == "x:y"
    assert set(T.keys()) == {"value", "a"}
    V = Value(T, {"value": 1.5, "a": {"b": 2, "c": ["p", "q"]}})
    assert V.value == 1.5
    assert V["a.b"] == 2
    assert list(V.a.c) == ["p", "q"]
    assert set(V.changedSet()) == {"value", "a.b", "a.c"}
    V.unmark()
    assert set(V.changedSet()) == set()
    V["a.b"] = 3
    assert V.changed("a.b") and not V.changed("value")
    assert V.a.changed("b")
    assert V.todict() == {"value": 1.5, "a": {"b": 3, "c": ["p", "q"]}}
    with pytest.raises(KeyError):
        V["nope"]
    with pytest.raises(AttributeError):
        V.nope


def test_type_aspy_round_trips():
    T = Type([("value", "d"), ("a", ("S", None, [("b", "i"), ("c", "as")]))], id="x:y")
    T2 = Type(T.aspy())
    assert T2 == T and T2.getID() == "x:y"
    # An explicit id overrides the one carried in the spec.
    assert Type(T.aspy(), id="new:id").getID() == "new:id"
    # A three-member list must not be mistaken for a (code, id, members) tuple.
    assert Type([("a", "i"), ("b", "i"), ("c", "i")]).keys() == ["a", "b", "c"]


def test_ntscalar_wrap_unwrap_metadata():
    nt = NTScalar("d", display=True, control=True, valueAlarm=True)
    V = nt.wrap(2.5, timestamp=1700000000.25, severity=1, message="HIGH")
    assert V.getID() == "epics:nt/NTScalar:1.0"
    assert (V.timeStamp.secondsPastEpoch, V.timeStamp.nanoseconds) == (1700000000, 250000000)
    assert (V.alarm.severity, V.alarm.message) == (1, "HIGH")
    u = nt.unwrap(V)
    assert u == 2.5 and u.severity == 1 and u.timestamp == pytest.approx(1700000000.25)
    assert u.raw is V
    # a wrapped scalar type carries its metadata structures
    assert {"display", "control", "valueAlarm"} <= set(V.keys())
    # wrapping a marked Value is a no-op passthrough
    assert nt.wrap(V) is V


def test_ntscalar_array_and_string():
    V = NTScalar("ai").wrap([1, 2, 3])
    assert V.value.dtype == np.int32 and list(V.value) == [1, 2, 3]
    S = NTScalar("s").wrap("hi")
    assert NTScalar("s").unwrap(S) == "hi"


def test_ntenum():
    nt = NTEnum()
    V = nt.wrap({"index": 1, "choices": ["a", "b"]})
    assert (V.value.index, list(V.value.choices)) == (1, ["a", "b"])
    u = nt.unwrap(V)
    assert u == 1 and str(u) == "b" and u.choice == "b"  # an int that prints its choice, as p4p
    assert repr(u) == "ntenum(1, b)" and u.severity == 0
    W = nt.wrap("a", choices=["a", "b"])
    assert W.value.index == 0
    with pytest.raises(ValueError):
        nt.wrap("zzz", choices=["a", "b"])


def test_nttable():
    nt = NTTable([("name", "s"), ("x", "d")])
    V = nt.wrap([{"name": "n1", "x": 1.0}, {"name": "n2", "x": 2.0}])
    assert list(V.labels) == ["name", "x"]
    rows = nt.unwrap(V)
    assert [dict(r) for r in rows] == [{"name": "n1", "x": 1.0}, {"name": "n2", "x": 2.0}]


def test_ntndarray_round_trip_shape_and_dtype():
    nt = NTNDArray()
    img = np.arange(12, dtype="u2").reshape(3, 4)
    V = nt.wrap(img)
    assert V.getID() == "epics:nt/NTNDArray:1.0"
    assert [d.size for d in V.dimension] == [4, 3]  # x then y, like p4p
    out = nt.unwrap(V)
    assert out.shape == (3, 4) and out.dtype == np.uint16
    np.testing.assert_array_equal(out, img)


def test_an_attribute_keeps_the_alarm_and_time_of_a_partly_marked_value():
    A = NTScalar("d").wrap(4.0, timestamp=(100, 7), severity=2)
    A.unmark()
    A.value = 4.0
    V = NTNDArray().wrap(np.zeros((2, 2), "u1"), attrib={"gain": A})
    a = next(a for a in V.attribute if a.name == "gain")
    assert (a.value, a.alarm.severity, a.timeStamp.secondsPastEpoch, a.timeStamp.nanoseconds) == (4.0, 2, 100, 7)


def test_an_array_may_lie_anyhow_in_memory():
    packed = np.frombuffer(b"\0" + np.arange(12, dtype="u2").tobytes(), "<u2", offset=1)
    assert not packed.flags.aligned
    for data in packed, np.arange(24, dtype="u2")[::2]:
        V = NTScalar("aH").wrap(data)
        np.testing.assert_array_equal(V.value, data)
        out = NTNDArray().unwrap(NTNDArray().wrap(data.reshape(3, 4)))
        np.testing.assert_array_equal(out, data.reshape(3, 4))


def test_nturi():
    nt = NTURI([("a", "d"), ("b", "s")])
    V = nt.wrap("pv:name", kws={"a": 1.5, "b": "x"})
    assert V.getID() == "epics:nt/NTURI:1.0"
    assert V.path == "pv:name" and V.scheme == ""
    assert (V.query.a, V.query.b) == (1.5, "x")
    W = nt.wrap("pv:name", args=(2.0,))
    assert set(W.query.keys()) == {"a"} and W.query.a == 2.0
    with pytest.raises(ValueError, match="Unable to initialize NTURI"):
        nt.wrap("pv:name", kws={"zzz": 1})


_PYTHON_INSIDE_A_VALUE = """
import builtins
import sys
import threading
from repics.pva import Type, Value
pair = ("S", None, [("p", "i"), ("q", "i")])
apart = ("S", None, [("p", "i"), ("d", "ad"), ("q", "i")])
v = Value(
    Type([("s", "s"), ("x", "d"), ("d", "ad"), ("l", "as"), ("a", pair), ("b", pair), ("any", "v"), ("c", apart)]),
    {"x": 1.5, "b": {"p": 3, "q": 4}},
)

class Text:
    def __init__(self, text):
        self.text = text

    def __str__(self):
        return self.text()

class Seven:
    def __index__(self):
        v["a.q"] = 8
        return 7

def while_read(name, value):
    done = threading.Event()

    def read():
        while not done.is_set():
            v[name]
            v.todict()

    t = threading.Thread(target=read)
    t.start()
    for _ in range(200):
        v[name] = value
    done.set()
    t.join()

def slow():
    threading.Event().wait(0.001)
    return "slow"

def write_while_read(read, before, after):
    # The first array a process reads imports numpy's C interface.
    real, wrote = builtins.__import__, []

    def write_first(*args, **kw):
        if not wrote:
            wrote.append(True)
            v["b"] = {"p": 5, "q": 6}
        return real(*args, **kw)

    builtins.__import__ = write_first
    got = read()
    builtins.__import__ = real
    assert wrote and got == before and read() == after, got

def lists(d):
    return {k: x.tolist() if hasattr(x, "tolist") else x for k, x in dict(d).items()}

def two_read_while_one_writes():
    real, odd, k = builtins.__import__, [], 1
    v["c"] = {"p": k, "q": k}

    def after_a_write(*args, **kw):
        builtins.__import__ = real
        seen = k
        while k < seen + 2:
            threading.Event().wait(0.001)
        return real(*args, **kw)

    def read():
        for _ in range(300):
            for c in v["c"].todict(), v.todict()["c"], dict(dict(v.tolist())["c"]):
                if c["p"] != c["q"]:
                    odd.append(c)

    builtins.__import__ = after_a_write
    sys.setswitchinterval(1e-6)
    threads = [threading.Thread(target=read) for _ in range(2)]
    for t in threads:
        t.start()
    while any(t.is_alive() for t in threads):
        k += 1
        v["c"] = {"p": k, "q": k}
    assert builtins.__import__ is real and not odd, odd[:3]
    assert v["c"]["p"] == k
"""


@pytest.mark.parametrize(
    "case",
    [
        pytest.param("v['a'] = v['b']; assert v.todict()['a'] == {'p': 3, 'q': 4}", id="own-structure"),
        pytest.param("v['any'] = v['b']; assert v['any'].todict() == {'p': 3, 'q': 4}", id="own-variant"),
        pytest.param("v['s'] = Text(lambda: str(v['x'])); assert v['s'] == '1.5'", id="text-reads"),
        pytest.param("v['a'] = {'p': Seven()}; assert v.todict()['a'] == {'p': 7, 'q': 8}", id="number-writes"),
        pytest.param("while_read('s', Text(slow))", id="threads-text"),
        pytest.param("while_read('l', [Text(slow)] * 5)", id="threads-text-list"),
        pytest.param("while_read('d', [1.0] * 50000)", id="threads-list"),
    ],
)
def test_assignment_that_runs_python(case):
    # A deadlock stops the whole interpreter, so it is watched from outside.
    subprocess.run([sys.executable, "-c", _PYTHON_INSIDE_A_VALUE + case], timeout=60, check=True)


@pytest.mark.parametrize(
    "case",
    [
        pytest.param(
            "write_while_read(lambda: lists(v.todict())['b'], {'p': 3, 'q': 4}, {'p': 5, 'q': 6})",
            id="todict",
        ),
        pytest.param(
            "write_while_read(lambda: lists(v.tolist())['b'], [('p', 3), ('q', 4)], [('p', 5), ('q', 6)])",
            id="tolist",
        ),
        pytest.param("two_read_while_one_writes()", id="threads"),
    ],
)
def test_a_read_shows_one_value(case):
    subprocess.run([sys.executable, "-c", _PYTHON_INSIDE_A_VALUE + case], timeout=60, check=True)


def test_a_refused_dict_changes_nothing():
    v = Value(Type([("a", ("S", None, [("p", "i"), ("q", "i")]))]))
    with pytest.raises(KeyError, match="nope"):
        v["a"] = {"p": 1, "nope": 2}
    assert v.a.p == 0 and not v.changed()


_DOTTED = ("S", None, [("a.b", "i")])


@pytest.mark.parametrize(
    "members, value, back",
    [
        pytest.param([("a.b", "i"), ("c", "s")], {"a.b": 7}, {"a.b": 7, "c": ""}, id="at-the-top"),
        pytest.param([("s", _DOTTED)], {"s": {"a.b": 7}}, {"s": {"a.b": 7}}, id="structure"),
        pytest.param([("s.t", _DOTTED)], {"s.t": {"a.b": 7}}, {"s.t": {"a.b": 7}}, id="dotted-structure"),
        pytest.param([("l", ("aS", None, _DOTTED[2]))], {"l": [{"a.b": 7}]}, {"l": [{"a.b": 7}]}, id="structure-array"),
        pytest.param(
            [("a", ("S", None, [("b", "s")])), ("a.b", "i")],
            {"a.b": 7},
            {"a": {"b": ""}, "a.b": 7},
            id="beside-the-same-path",
        ),
        pytest.param([("", "i"), ("c", "s")], {"": 7}, {"": 7, "c": ""}, id="empty"),
    ],
)
def test_a_member_name_is_no_path(members, value, back):
    v = Value(Type(members), value)
    assert v.todict() == back
    assert Value(v.type(), v).todict() == back
    assert Value(Type([("any", "v")]), {"any": v}).todict() == {"any": back}


def test_a_dotted_member_below_a_view():
    v = Value(Type([("o", ("S", None, [("s", _DOTTED)]))]))
    v["o.s"] = {"a.b": 7}
    assert v.todict() == {"o": {"s": {"a.b": 7}}}
    v["o"]["s"] = {"a.b": 8}
    assert v.todict() == {"o": {"s": {"a.b": 8}}}


def test_a_dotted_member_in_a_union():
    v = Value(Type([("u", ("U", None, [("m", _DOTTED)]))]), {"u": ("m", {"a.b": 7})})
    assert v.todict() == {"u": {"a.b": 7}}


def test_a_table_column_named_as_a_pv():
    t = NTTable([("X:Y.VAL", "d"), ("plain", "d")])
    v = t.wrap([{"X:Y.VAL": 1.5, "plain": 2.0}, {"X:Y.VAL": 2.5, "plain": 3.0}])
    assert v["value"].todict()["X:Y.VAL"].tolist() == [1.5, 2.5]
    t.assign(v, [{"X:Y.VAL": 4.5, "plain": 5.0}])
    assert v["value"].todict()["X:Y.VAL"].tolist() == [4.5]


def test_bytes_are_the_text_they_hold():
    U = ("U", None, [("i", "i"), ("s", "s")])
    T = Type([("s", "s"), ("i", "i"), ("as", "as"), ("u", U), ("v", "v")])
    text = "µm".encode()
    V = Value(T, {"s": text, "i": b"42", "as": [text, "nm"], "u": text, "v": text})
    assert (V.s, V.i, V["as"], V.u, V.v) == ("µm", 42, ["µm", "nm"], "µm", "µm")
    V["as"], V.v = text, [text, "nm"]
    assert (V["as"], V.v) == (["µm"], ["µm", "nm"])
    V["as"] = np.array([b"mm", b"nm"])
    assert V["as"] == ["mm", "nm"]
    V["as"] = b""
    assert V["as"] == []
    with pytest.raises(ValueError, match="utf-8"):
        V.s = b"\xff"
    assert V.s == "µm"


@pytest.mark.parametrize("to", [
    [("i", "i"), ("l", "l")],
    [("s", "s"), ("i", "i"), ("l", "l")],
])
def test_a_copied_union_keeps_the_member_it_selects(to):
    big = 5_000_000_000  # an i would take it, cut to 32 bits
    A = Value(Type([("d", ("S", None, [
        ("u", ("U", None, [("i", "i"), ("l", "l")])),
        ("au", ("aU", None, [("i", "i"), ("l", "l")])),
    ]))]), {"d": {"u": ("l", big), "au": [("l", big), None]}})
    B = Value(Type([("d", ("S", None, [("u", ("U", None, to)), ("au", ("aU", None, to))]))]))
    B.d = A.d
    assert (B.d.u, B.d.au) == (big, [big, None])
    assert B.changedSet(expand=True) == {"d.u", "d.au"}


@pytest.mark.parametrize("name, value, read", [
    ("a", "t", lambda f: f),
    ("b", 3, lambda f: f),
    ("p", {"y": 1, "z": 2}, lambda f: f.todict()),
])
def test_a_copied_union_takes_the_member_of_the_same_type(name, value, read):
    p, q = ("S", None, [("y", "i")]), ("S", None, [("y", "i"), ("z", "i")])
    here, there = [("a", "s"), ("b", "i"), ("p", q)], [("a", "i"), ("b", "s"), ("p", p), ("q", q)]
    A = Value(Type([("d", ("S", None, [("u", ("U", None, here)), ("au", ("aU", None, here))]))]),
              {"d": {"u": (name, value), "au": [(name, value)]}})
    B = Value(Type([("d", ("S", None, [("u", ("U", None, there)), ("au", ("aU", None, there))]))]))
    B.d = A.d
    assert (read(B.d.u), read(B.d.au[0])) == (value, value)
    B.d.u, B.d.au = A.d.u, A.d.au
    assert (read(B.d.u), read(B.d.au[0])) == (value, value)


@pytest.mark.parametrize("spec, value, read", [
    (("U", None, [("a", "i"), ("s", ("S", "sid", [("y", "i")]))]), ("s", {"y": 1}), lambda f: f),
    (("aU", None, [("a", "i"), ("s", ("S", "sid", [("y", "i")]))]), [("s", {"y": 1})], lambda f: f[0]),
    ("v", Value(Type([("y", "i")], "sid"), {"y": 1}), lambda f: f),
    ("av", [Value(Type([("y", "i")], "sid"), {"y": 1})], lambda f: f[0]),
])
def test_a_value_with_structures_in_unions_is_assigned(spec, value, read):
    T = Type([("d", ("S", None, [("f", spec)]))])
    A = Value(T, {"d": {"f": value}})
    B = Value(T, {"d": A.d})
    assert (read(B.d.f).getID(), read(B.d.f).y) == ("sid", 1)


PART = [("a", "i"), ("b", "s"), ("n", ("S", None, [("x", "i"), ("y", "i")]))]
PARTS = Type([
    ("s", ("S", None, PART)), ("t", ("S", None, PART)), ("w", ("S", None, [("s", ("S", None, PART))])),
    ("as", ("aS", None, PART)), ("u", ("U", None, [("i", "i"), ("p", ("S", None, PART))])),
    ("au", ("aU", None, [("i", "i"), ("p", ("S", None, PART))])), ("v", "v"), ("av", "av"),
])
OLD = {"a": 1, "b": "old", "n": {"x": 2, "y": 3}}
NEW = {"a": 7, "b": "new", "n": {"x": 8, "y": 9}}
NOTHING = {"a": 0, "b": "", "n": {"x": 0, "y": 0}}


def parts(*marks, **fields):
    """A Value of PARTS that holds ``fields``, with ``marks`` alone marked."""
    V = Value(PARTS, fields)
    V.unmark()
    for m in marks:
        V.mark(m)
    return V


def taken(old, marked):
    """``old`` with the members ``marked`` taken from NEW."""
    n = {k: (NEW if f"n.{k}" in marked else old)["n"][k] for k in ("x", "y")}
    return {**{k: (NEW if k in marked else old)[k] for k in ("a", "b")}, "n": n}


@pytest.mark.parametrize("marks, marked", [
    (["s.a", "s.n.y"], {"a", "n.y"}),
    (["s.n"], {"n.x", "n.y"}),
    (["s"], {"a", "b", "n.x", "n.y"}),
    ([None], {"a", "b", "n.x", "n.y"}),
    (["t.a"], set()),
])
def test_a_values_marked_members_alone_are_copied(marks, marked):
    V = parts(*marks, s=NEW)
    W = parts(t=OLD, w={"s": OLD})
    W.t = V.s
    W["w"] = {"s": V.s}
    assert W.t.todict() == W.w.s.todict() == taken(OLD, marked)
    assert W.changedSet(expand=True) == {f"{to}.{m}" for to in ("t", "w.s") for m in marked}
    W = Value(PARTS, {"t": V.s})
    assert (W.t.todict(), W.t.changedSet(expand=True)) == (taken(NOTHING, marked), marked)
    W = Value(PARTS, V)
    assert (W.s.todict(), W.s.changedSet(expand=True)) == (taken(NOTHING, marked), marked)


def test_a_member_that_is_not_marked_need_not_fit():
    src = Value(Type([("a", "i"), ("b", ("S", None, [("x", "i")])), ("z", "i")]), {"a": 7, "z": 1})
    src.unmark("z")
    W = parts(t=OLD)
    W.t = src
    assert (W.t.todict(), W.changedSet()) == ({**OLD, "a": 7}, {"t.a"})
    src.mark("z")
    with pytest.raises(KeyError, match="no such member field .*z"):
        W.t = src


@pytest.mark.parametrize("field, take, read", [
    ("as", lambda s: [s], lambda f: f[0]),
    ("u", lambda s: s, lambda f: f),
    ("u", lambda s: ("p", s), lambda f: f),
    ("au", lambda s: [s], lambda f: f[0]),
    ("au", lambda s: [("p", s)], lambda f: f[0]),
])
def test_an_element_built_from_a_value_holds_its_marked_members(field, take, read):
    V = parts("s.a", "s.n.y", s=NEW)
    W = Value(PARTS, {field: take(V.s)})
    held = taken(NOTHING, {"a", "n.y"})
    assert read(W[field]).todict() == held
    # an element is sent whole, so nothing of it counts as unmarked
    again = parts(t=OLD)
    again.t = read(W[field])
    assert again.t.todict() == held
    assert read(W[field]).changedSet(expand=True) == {"a", "b", "n.x", "n.y"}


@pytest.mark.parametrize("field, give, read", [
    ("as", lambda s: [s], lambda f: f[0]),
    ("u", lambda s: ("p", s), lambda f: f),
    ("au", lambda s: [("p", s)], lambda f: f[0]),
    ("v", lambda s: s, lambda f: f),
    ("av", lambda s: [s], lambda f: f[0]),
])
def test_a_member_of_an_element_can_be_unmarked(field, give, read):
    E = read(Value(PARTS, {field: give(Value(PARTS, {"s": NEW}).s)})[field])
    assert E.changedSet() == {"a", "b", "n.x", "n.y"}
    E.unmark("n")
    E.mark("a", False)
    assert E.changedSet() == {"b"}
    W = parts(t=OLD)
    W.t = E
    assert W.t.todict() == taken(OLD, {"b"})


def test_a_variant_takes_a_value_whole():
    V = parts("s.a", s=NEW)
    W = Value(PARTS, {"v": V.s, "av": [V.s]})
    assert W.v.todict() == W.av[0].todict() == NEW


@pytest.mark.parametrize("put, selected, held", [
    (lambda s: ("p", {"a": 7}), "p", {**OLD, "a": 7}),
    (lambda s: ("p", s), "p", {**OLD, "a": 7}),
    (lambda s: {"a": 7}, "p", {**OLD, "a": 7}),
    (lambda s: {"a": 7}, "q", {**OLD, "a": 7}),
    (lambda s: ("p", {"a": 7}), "q", {**NOTHING, "a": 7}),
    (lambda s: s, "p", {**NOTHING, "a": 7}),
])
def test_the_selected_member_of_a_union_keeps_what_it_is_not_given(put, selected, held):
    S = ("S", None, PART)
    U = ("U", None, [("i", "i"), ("p", S), ("q", S)])
    V = parts("s.a", s=NEW)
    W = Value(Type([("u", U), ("d", ("S", None, [("u", U)]))]), {"u": (selected, OLD), "d": {"u": (selected, OLD)}})
    W.unmark()
    W.u = put(V.s)
    W["d"] = {"u": put(V.s)}
    assert W.u.todict() == W.d.u.todict() == held
    assert W.changedSet() == {"u", "d.u"}


def test_nothing_given_to_the_selected_member_of_a_union_is_no_change():
    W = parts(u=("p", OLD), t=OLD)
    for nothing in ({}, ("p", {}), ("p", W.t)):
        W.u = nothing
    assert (W.u.todict(), W.changedSet()) == (OLD, set())
    W.u = ("i", 3)
    W.u = ("p", {})
    assert (W.u.todict(), W.changedSet()) == (NOTHING, {"u"})


def test_a_dict_is_a_unions_structure_member():
    members = [("n", "i"), ("s", ("S", None, [("y", "i")]))]
    V = Value(Type([("u", ("U", None, members)), ("au", ("aU", None, members))]))
    V.u = {"y": 1}
    V.au = [{"y": 2}, ("n", 3)]
    assert (V.u.y, V.au[0].y, V.au[1]) == (1, 2, 3)
    with pytest.raises(ValueError, match="no union member accepts a dict"):
        Value(Type([("u", ("U", None, [("n", "i")]))])).u = {"y": 1}


def test_nested_structures_become_dicts_or_lists_at_every_depth():
    S = ("S", None, [("y", "i")])
    U = [("a", S), ("b", "i")]
    T = Type([
        ("aS", ("aS", None, [("in", S)])), ("aU", ("aU", None, U)), ("av", "av"),
        ("s", S), ("u", ("U", None, U)), ("v", "v"),
    ])
    other = Value(Type([("q", "i")]), {"q": 4})
    V = Value(T, {
        "aS": [{"in": {"y": 1}}, None], "aU": [("a", {"y": 2}), ("b", 3)], "av": [5, other],
        "s": {"y": 6}, "u": ("a", {"y": 7}), "v": other,
    })
    assert V.todict() == {
        "aS": [{"in": {"y": 1}}, None], "aU": [{"y": 2}, 3], "av": [5, {"q": 4}],
        "s": {"y": 6}, "u": {"y": 7}, "v": {"q": 4},
    }
    assert V.tolist() == [
        ("aS", [[("in", [("y", 1)])], None]), ("aU", [[("y", 2)], 3]), ("av", [5, [("q", 4)]]),
        ("s", [("y", 6)]), ("u", [("y", 7)]), ("v", [("q", 4)]),
    ]


def test_a_member_is_named_as_in_p4p():
    S = ("S", None, [("y", "i"), ("z", "i")])
    V = Value(Type([("i", "i"), ("d", ("S", None, [("s", S)])), ("aS", ("aS", None, S[2]))]), {
        "i": 5, "d": {"s": {"y": 1}}, "aS": [{"y": 2}],
    })
    assert V.todict("d.s") == V.d.todict(name="s") == {"y": 1, "z": 0}
    assert V.tolist("d.s") == V.items("d.s") == V.d.items("s") == [("y", 1), ("z", 0)]
    assert (V.todict("i"), V.tolist("i")) == (5, 5)
    assert V.todict("aS") == [{"y": 2, "z": 0}]
    assert V.tolist("aS") == [[("y", 2), ("z", 0)]]
    assert V.todict(["i"]) == V.todict(fields=["i"]) == {"i": 5}
    assert V.todict("d.s", fields=["z"]) == {"z": 0}
    assert V.todict("d", tuple) == (("s", (("y", 1), ("z", 0))),)
    assert V.asSet() == V.changedSet() == {"i", "d.s.y", "aS"}
    for read in (V.todict, V.tolist, V.items):
        with pytest.raises(KeyError, match="no such member field .*nope"):
            read("nope")


def _enum(**value):
    E = ("S", "enum_t", [("index", "i"), ("choices", "as")])
    V = Value(Type([("value", E), ("aS", ("aS", *E[1:])), ("u", ("U", None, [("e", E)]))]), value)
    V.unmark()
    return V


@pytest.mark.parametrize("given, index", [
    (1, 1), ("On", 1), (b"On", 1), ("1", 1), ("7", 2), (np.int32(1), 1), (True, 1), (1.7, 1), (9, 9),
])
def test_an_enum_takes_an_index_or_a_label(given, index):
    choices = ["Off", "On", "7"]
    V = _enum(value={"choices": choices})
    V["value"] = given
    assert V.changedSet() == {"value.index"}
    assert V.todict("value") == {"index": index, "choices": choices}
    V = _enum(u=("e", {"choices": choices}))
    V.u = ("e", given)
    assert V.u.todict() == {"index": index, "choices": choices}


def test_an_enum_built_from_an_index_has_no_choices():
    V = _enum(value=1, aS=[2, "3"], u=("e", 4))
    assert [e.index for e in (V.value, *V.aS, V.u)] == [1, 2, 3, 4]
    assert V.value.choices == []


@pytest.mark.parametrize("given, error", [
    ("Of", ValueError), ("", ValueError), (None, TypeError), ([1], TypeError),
])
def test_an_enum_refuses_what_names_no_choice(given, error):
    V = _enum(value={"index": 1, "choices": ["Off", "On"]})
    with pytest.raises(error):
        V.value = given
    with pytest.raises(error):
        _enum(value=given)
    assert V.value.index == 1 and not V.changedSet()


def test_a_structure_that_is_no_enum_takes_no_number():
    V = Value(Type([("value", ("S", None, [("index", "i"), ("choices", "as")]))]))
    with pytest.raises(TypeError, match="a structure takes a dict or Value, not int"):
        V.value = 1


@pytest.mark.parametrize("code, value", [("i", 1), ("s", "On"), ("v", 1)])
def test_an_enum_takes_no_member_of_another_type(code, value):
    with pytest.raises(TypeError, match="a structure takes a dict or Value"):
        Value(_enum().type(), Value(Type([("value", code)]), {"value": value}))


def _plain(value):
    if isinstance(value, list):
        return [_plain(v) for v in value]
    return value.tolist() if isinstance(value, (np.ndarray, Value)) else value


def _copied(code, value, target):
    A = Value(Type([("d", ("S", None, [("u", code)]))]), {"d": {"u": value}})
    B = Value(Type([("d", ("S", None, [("u", target)]))]))
    B.d = A.d
    return B


_X, _NARROW = ("S", None, [("x", "l")]), ("S", None, [("x", "b")])
_MORE = ("S", None, [("x", "l"), ("y", "s")])


@pytest.mark.parametrize("code, value, members, name, read", [
    ("i", np.int32(300), [("b", "b"), ("c", "l")], "c", 300),
    ("i", np.int32(300), [("a", "b"), ("c", "H"), ("d", "d")], "d", 300.0),
    ("B", np.uint8(200), [("b", "b"), ("c", "h")], "c", 200),
    ("f", np.float32(0.5), [("b", "l"), ("c", "d")], "c", 0.5),
    ("ai", np.array([300], "i4"), [("b", "ab"), ("c", "al")], "c", [300]),
    ("aH", np.array([60000], "u2"), [("b", "ah"), ("c", "af")], "c", [60000.0]),
    (_X, Value(Type(_X[2]), {"x": 300}), [("b", _NARROW), ("c", _MORE)], "c", [("x", 300), ("y", "")]),
])
def test_a_union_takes_a_copy_into_a_member_that_holds_it(code, value, members, name, read):
    U, aU = ("U", None, members), ("aU", None, members)
    B = _copied(("U", None, [("a", code)]), ("a", value), U)
    assert f"union u.{name} " in str(B) and _plain(B.d.u) == read
    assert _plain(_copied(("aU", None, [("a", code)]), [("a", value), None], aU).d.u) == [read, None]
    assert _plain(_copied("v", value, U).d.u) == read
    assert _plain(_copied("av", [value, None], aU).d.u) == [read, None]


@pytest.mark.parametrize("code, value, members", [
    ("l", 300, [("b", "b")]),
    ("l", 300, [("a", "b"), ("i", "i"), ("L", "L"), ("d", "d"), ("s", "s")]),
    ("L", 300, [("a", "l")]),
    ("d", 0.5, [("a", "f"), ("l", "l")]),
    ("al", [300], [("a", "ab"), ("l", "l")]),
    ("s", "1", [("a", "i")]),
    (_X, {"x": 300}, [("a", _NARROW)]),
    (_MORE, {"x": 300}, [("a", _X)]),
    (("aS", *_X[1:]), [{"x": 300}], [("a", ("aS", *_NARROW[1:]))]),
    (("S", None, [("u", ("U", None, [("a", "l")]))]), {"u": ("a", 300)},
     [("a", ("S", None, [("u", ("U", None, [("a", "b")]))]))]),
])
def test_a_union_takes_no_copy_when_every_member_is_narrower(code, value, members):
    refused = pytest.raises(ValueError, match="no union member has the type of the value or a wider")
    with refused:
        _copied(("U", None, [("a", code)]), ("a", value), ("U", None, members))
    with refused:
        _copied(("aU", None, [("a", code)]), [("a", value)], ("aU", None, members))


def test_a_union_copies_into_the_member_of_the_same_name_among_those_that_hold_it():
    B = _copied(("U", None, [("a", "i")]), ("a", 300), ("U", None, [("c", "l"), ("a", "d")]))
    assert "union u.a double = 300" in str(B)


def test_a_structure_goes_into_the_union_member_that_holds_it():
    V = Value(Type([("s", _X), ("n", ("U", None, [("a", _NARROW)])),
                    ("u", ("U", None, [("a", _NARROW), ("b", _MORE)]))]), {"s": {"x": 300}})
    V.u = V.s
    assert "union u.b " in str(V) and V.u.todict() == {"x": 300, "y": ""}
    with pytest.raises(ValueError, match="no union member has the type of the value or a wider"):
        V.n = V.s


def test_a_structure_that_did_not_change_is_passed_on_whole():
    T = Type([("value", "d"), ("alarm", ("S", None, [("severity", "i")]))])
    u = Value(T, {"value": 1, "alarm": {"severity": 2}})
    u.unmark("alarm")
    assert Value(T, {"alarm": u["alarm"]}).alarm.severity == 0
    assert Value(T, {"alarm": u["alarm"].todict()}).alarm.severity == 2
    u.mark()
    assert Value(T, {"alarm": u["alarm"]}).alarm.severity == 2
