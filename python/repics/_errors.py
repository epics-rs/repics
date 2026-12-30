"""The pvAccess exceptions.

Each is also the builtin that p4p raises for it, so an ``except
TimeoutError`` or ``except RuntimeError`` written for p4p catches it.
None is a ``CaError``.
"""

import asyncio

# A class of its own before Python 3.11.
_TIMEOUTS = (TimeoutError,) if asyncio.TimeoutError is TimeoutError else (TimeoutError, asyncio.TimeoutError)


class PvaError(Exception):
    """pvAccess operation failed."""


class PvaTimeout(PvaError, *_TIMEOUTS):
    """pvAccess operation timed out."""


class PvaDisconnected(PvaError, RuntimeError):
    """The channel is not connected."""


class PvaRemoteError(PvaError, RuntimeError):
    """The server rejected the operation."""


for _cls in (PvaError, PvaTimeout, PvaDisconnected, PvaRemoteError):
    _cls.__module__ = "repics"
