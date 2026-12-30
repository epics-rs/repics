"""What a forked child must not take over from its parent.

A lock that another thread held at the fork is never released in the child,
and what the parent has seen is frozen there. The extension refuses operations
in such a child; see ``usable`` in ``src/runtime.rs``.
"""

from __future__ import annotations

import os
import weakref
from typing import Any, NoReturn, TypeVar

from ._repics import usable

T = TypeVar("T")

# By id: a user's subclass of PV need not be hashable.
_anew: "weakref.WeakValueDictionary[int, Any]" = weakref.WeakValueDictionary()


def anew_in_child(obj: T) -> T:
    """Have a forked child call ``obj._at_fork_reinit()``; ``obj``."""
    _anew[id(obj)] = obj
    return obj


class Refused:
    """In place of what the parent has seen: every look at it raises."""

    def __getitem__(self, key: str) -> NoReturn:
        usable()
        raise KeyError(key)

    get = __getitem__

    def keys(self) -> NoReturn:
        self["keys"]


def _reinit() -> None:
    for obj in list(_anew.values()):
        obj._at_fork_reinit()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_reinit)
