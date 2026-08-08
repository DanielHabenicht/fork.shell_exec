/// A chunk of output produced by a running command, as it arrives.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShellEvent {
    Stdout(Vec<u8>),
    Stderr(Vec<u8>),
}

/// The full, buffered result of a command, regardless of whether it succeeded.
///
/// Unlike [`crate::Execution::execute`], which discards `stdout` on failure and `stderr` on
/// success, this keeps both streams so callers can inspect either one no matter the outcome.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionOutput {
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub success: bool,
}
