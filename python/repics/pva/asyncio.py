"""pvAccess client, asyncio flavour (``p4p.client.asyncio`` shaped).

Every operation is a coroutine on the shared runtime; nothing blocks the
event loop. ``monitor`` returns a ``Subscription`` driven by the loop's one
dispatcher task; its callback may be a plain function or a coroutine
function.
"""

from __future__ import annotations

import asyncio
import functools
import inspect
import weakref
from typing import Any, Callable

from .._repics import PvaContext, PvaError, PvaMonitorHub, Type, Value
from .._monitor import LoopDispatcher, per_loop
from ._common import Cancelled as Cancelled
from ._common import Disconnected as Disconnected
from ._common import Finished as Finished
from ._common import (
    RemoteError,
    Wrapping,
    effective_conf,
    put_plan,
    rpc_argument,
    settle_puts,
)
from ._common import log as _log
from ._monitor import SubscriptionBase

__all__ = [
    "Context",
    "Subscription",
    "Type",
    "Value",
    "RemoteError",
    "timesout",
]


def timesout(deftimeout: float | None = 5.0) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
    """Give a coroutine function a ``timeout=`` for the whole call, in
    seconds; None waits without limit."""

    def decorate(fn: Callable[..., Any]) -> Callable[..., Any]:
        @functools.wraps(fn)
        async def wrapper(*args: Any, timeout: float | None = deftimeout, **kws: Any) -> Any:
            return await asyncio.wait_for(fn(*args, **kws), timeout)

        return wrapper

    return decorate


def _is_list(x: Any) -> bool:
    return isinstance(x, (list, tuple))


_dispatchers: "weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, LoopDispatcher]" = weakref.WeakKeyDictionary()


def _dispatcher() -> LoopDispatcher:
    return per_loop(_dispatchers, lambda loop: LoopDispatcher(PvaMonitorHub(), loop, "repics pvmonitor"))


class Subscription(SubscriptionBase):
    """A running monitor driven by the one dispatcher task of the loop
    that created it.

    A coroutine callback is awaited before the next item is taken, so a
    slow consumer back-pressures into the Rust queue (which squashes)
    instead of piling up Python objects.
    """

    def __init__(
        self,
        ctxt: Context,
        name: str,
        cb: Callable[[Any], Any],
        request: str | None,
        notify_disconnect: bool,
        limit: int | None,
    ):
        super().__init__(_dispatcher(), ctxt, name, cb, request, notify_disconnect, limit)

    async def _deliver(self, item: Any) -> None:
        try:
            r = self._cb(item)
            if inspect.isawaitable(r):
                await r
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 - a callback must not kill the drain loop
            _log.exception("pva monitor callback failed")


class Context:
    """A pvAccess client whose operations are coroutines."""

    name = "pva"

    def __init__(
        self,
        provider: str = "pva",
        conf: dict | None = None,
        useenv: bool = True,
        nt: Any = None,
        unwrap: Any = None,
    ):
        if provider != "pva":
            raise ValueError(f"only the 'pva' provider exists, not {provider!r}")
        self._raw = PvaContext(effective_conf(conf, useenv))
        self._wrapping = Wrapping(nt, unwrap)

    def close(self) -> None:
        self._raw.close()

    async def __aenter__(self) -> "Context":
        return self

    async def __aexit__(self, *exc: object) -> None:
        self.close()

    def __enter__(self) -> "Context":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    async def _one(self, coro: Any, throw: bool) -> Any:
        try:
            return await coro
        except PvaError as e:
            if throw:
                raise
            return e

    async def get(self, name: Any, request: Any = None, timeout: float | None = 5.0, throw: bool = True) -> Any:
        if _is_list(name):
            reqs = request if _is_list(request) else [request] * len(name)
            return await asyncio.gather(*(self.get(n, r, timeout, throw) for n, r in zip(name, reqs)))

        async def one() -> Any:
            V = await self._raw.get_async(name, request, timeout)
            return self._wrapping.unwrap(V, name)

        return await self._one(one(), throw)

    async def put(
        self,
        name: Any,
        values: Any,
        request: Any = None,
        timeout: float | None = 5.0,
        throw: bool = True,
        process: Any = None,
        wait: bool | None = None,
        get: bool = True,
        connect_timeout: float | None = None,
    ) -> Any:
        """Write; see ``repics.pva.Context.put`` for the arguments."""
        if _is_list(name):
            if not _is_list(values) or len(values) != len(name):
                raise ValueError(f"{len(name)} PVs need a list of {len(name)} values")
            names, vals = list(name), list(values)
            reqs = list(request) if _is_list(request) else [request] * len(names)
        else:
            names, vals, reqs = [name], [values], [request]
        entries, build = put_plan(self._wrapping, names, vals, reqs, process, wait, get)
        results = settle_puts(await self._raw.put_many_async(entries, build, timeout, connect_timeout), throw)
        return results if _is_list(name) else results[0]

    async def rpc(self, name: str, value: Value | None, request: Any = None, timeout: float | None = None, throw: bool = True) -> Any:
        async def one() -> Any:
            V = await self._raw.rpc_async(name, rpc_argument(value), request, timeout)
            return self._wrapping.unwrap(V, name)

        return await self._one(one(), throw)

    async def info(self, name: str, timeout: float | None = 5.0) -> Type:
        return await self._raw.info_async(name, timeout)

    async def connect(self, name: str, timeout: float | None = 5.0) -> str:
        return await self._raw.connect_async(name, timeout)

    def monitor(
        self,
        name: str,
        cb: Callable[[Any], Any],
        request: Any = None,
        notify_disconnect: bool = False,
        limit: int | None = None,
    ) -> Subscription:
        """Subscribe from within a running loop; ``cb`` may be a coroutine function."""
        return Subscription(self, name, cb, request, notify_disconnect, limit)
