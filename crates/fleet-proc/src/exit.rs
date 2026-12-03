//! Exit classification.

use std::process::ExitStatus;

/// How a child terminated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ExitKind {
    /// Exited with status 0.
    Success,
    /// Exited with a non-zero status code.
    Code(i32),
    /// Terminated by a signal (Unix).
    Signal(i32),
    /// Status unavailable (wait failed or platform cannot say).
    Unknown,
}

impl ExitKind {
    /// Classify a std [`ExitStatus`].
    #[must_use]
    pub fn from_status(status: ExitStatus) -> Self {
        if status.success() {
            return Self::Success;
        }
        if let Some(code) = status.code() {
            return Self::Code(code);
        }
        #[cfg(unix)]
        {
            use std::os::unix::process::ExitStatusExt;
            if let Some(sig) = status.signal() {
                return Self::Signal(sig);
            }
        }
        Self::Unknown
    }

    /// True for [`ExitKind::Success`].
    #[must_use]
    pub fn is_success(self) -> bool {
        self == Self::Success
    }
}

impl From<ExitStatus> for ExitKind {
    fn from(status: ExitStatus) -> Self {
        Self::from_status(status)
    }
}
