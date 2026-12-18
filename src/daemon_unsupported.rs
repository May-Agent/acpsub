//! The daemon's unsupported-platform surface.
//!
//! The daemon transport and handoff protocol are built on Unix-domain
//! sockets. Other platforms keep the API present and receive an explicit
//! unsupported error; `acpsub serve` remains available there.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::error::{Error, Result};
use crate::state::AppState;

/// The default daemon socket path, kept for a consistent CLI surface.
#[must_use]
pub fn default_socket_path() -> Option<PathBuf> {
    dirs::home_dir().map(|home| home.join(".local/share/acpsub/daemon.sock"))
}

/// Report that the Unix-socket daemon is unavailable on this platform.
pub async fn run(_state: Arc<AppState>, _socket_path: &Path) -> Result<()> {
    Err(Error::io(
        "the acpsub daemon is not supported on this platform",
        std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "the daemon transport currently requires Unix-domain sockets",
        ),
    ))
}
