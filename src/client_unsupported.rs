//! The daemon client's unsupported-platform surface.
//!
//! The daemon transport is a Unix-domain socket. On other platforms the
//! client API stays present so the crate and CLI compile, and every use
//! fails explicitly instead of being missing at compile time.

use std::path::Path;

use aither_mcp::protocol::CallToolResult;
use serde_json::Value;

use crate::error::{Error, Result};

fn unsupported() -> Error {
    Error::io(
        "the acpsub daemon client is not supported on this platform",
        std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "the daemon transport currently requires Unix-domain sockets",
        ),
    )
}

/// Report that the Unix-socket daemon client is unavailable.
pub async fn call(
    _socket: &Path,
    _tool: &str,
    _arguments: Value,
    _config: Option<&Path>,
) -> Result<CallToolResult> {
    Err(unsupported())
}

/// Report that the Unix-socket daemon cannot be started on this platform.
pub fn start_daemon(_socket: &Path, _config: Option<&Path>) -> Result<std::process::Child> {
    Err(unsupported())
}
