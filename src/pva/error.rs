//! The pvAccess exception family and the `PvaError` mapping.
//!
//! Kept apart from the CA family so `except CaError` never catches a PVA
//! failure and vice versa; both derive from `Exception` only.

use epics_pva_rs::PvaError as RsPvaError;
use pyo3::create_exception;
use pyo3::exceptions::PyException;
use pyo3::prelude::*;

use crate::error::timed_out_after;

create_exception!(repics, PvaError, PyException, "pvAccess operation failed.");
create_exception!(
    repics,
    PvaTimeout,
    PvaError,
    "pvAccess operation timed out."
);
create_exception!(
    repics,
    PvaDisconnected,
    PvaError,
    "The channel is not connected."
);
create_exception!(
    repics,
    PvaRemoteError,
    PvaError,
    "The server rejected the operation."
);

pub fn map_pva(e: RsPvaError) -> PyErr {
    match e {
        // p4p reports an unresolved name as a timeout too: the search
        // simply never answered within the deadline.
        RsPvaError::Timeout | RsPvaError::ChannelNotFound(_) => PvaTimeout::new_err(e.to_string()),
        RsPvaError::Disconnected => PvaDisconnected::new_err(e.to_string()),
        RsPvaError::RemoteError(ref status) => PvaRemoteError::new_err(
            status
                .message()
                .filter(|m| !m.is_empty())
                .map_or_else(|| e.to_string(), str::to_owned),
        ),
        other => PvaError::new_err(other.to_string()),
    }
}

/// [`map_pva`] for a put whose value was sent already.
pub fn map_sent(e: RsPvaError) -> PyErr {
    match e {
        RsPvaError::Disconnected => PvaDisconnected::new_err(
            "channel disconnected after the put was sent; it is not known whether it was executed",
        ),
        e => map_pva(e),
    }
}

/// `left` seconds to wait, of the `given` ones the caller asked for.
#[derive(Clone, Copy)]
pub struct TimeLeft {
    pub left: f64,
    pub given: f64,
}

impl From<f64> for TimeLeft {
    fn from(secs: f64) -> Self {
        TimeLeft {
            left: secs,
            given: secs,
        }
    }
}

/// Bound `fut` by `timeout`, raising `PvaTimeout` on the deadline.
/// The CA flavour in `crate::runtime::bounded` raises `CaTimeout`, which a
/// PVA caller must never see.
pub async fn bounded<B, F, T>(timeout: Option<B>, fut: F) -> PyResult<T>
where
    B: Into<TimeLeft>,
    F: std::future::Future<Output = PyResult<T>>,
{
    match timeout.map(Into::into) {
        None => fut.await,
        Some(TimeLeft { left, given }) => {
            let d = std::time::Duration::from_secs_f64(left.max(0.0));
            match tokio::time::timeout(d, fut).await {
                Ok(r) => r,
                Err(_) => Err(PvaTimeout::new_err(timed_out_after(given))),
            }
        }
    }
}
