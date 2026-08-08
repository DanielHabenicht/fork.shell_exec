use self::argument::{Argument, CommandArgument};
use self::environment::EnvCollector;
use self::errors::Result;
pub use self::errors::ShellError;
pub use self::event::{ExecutionOutput, ShellEvent};
pub use self::execution::{Execution, ExecutionHandle};
use self::script::Script;
pub use self::shell::Shell;

mod argument;
mod environment;
mod errors;
mod event;
mod execution;
mod script;
mod shell;
