# Shell Exec
[<img alt="github" src="https://img.shields.io/badge/github-caido/shell_exec-8da0cb?style=for-the-badge&labelColor=555555&logo=github" height="20">](https://github.com/caido/shell_exec)
[<img alt="crates.io" src="https://img.shields.io/crates/v/shell_exec?color=fc8d62&logo=rust&style=for-the-badge" height="20">](https://crates.io/crates/shell_exec)

Execute shell scripts asynchronously on multiple platforms.
The goal of the library is to provide a simple interface to execute a user provided script on any shell.
We try to avoid as much as possible writing temporary files.

```rust
use std::time::Duration;
use shell_exec::{Execution, Shell};

let execution = Execution::builder()
    .shell(Shell::Bash)
    .cmd(
        r#"
        INPUT=`cat -`;
        echo "hello $INPUT"
        "#
        .to_string(),
    )
    .timeout(Duration::from_millis(10000))
    .build();

let data = execution.execute(b"world").await.unwrap();

assert_eq!(b"hello world"[..], data);
```

`execute`/`execute_with_envs` only ever return one stream: `stdout` on success, `stderr` on
failure. For cases where you need both streams regardless of outcome, or want to observe
output as it's produced (e.g. a long running command), use `execute_full` or `spawn`:

```rust
use shell_exec::{Execution, Shell, ShellEvent};

fn build() -> Execution {
    Execution::builder()
        .shell(Shell::Bash)
        .cmd(r#"echo out; echo warning 1>&2"#.to_string())
        .timeout(Duration::from_millis(10000))
        .build()
}

// Buffered: wait for completion, get both streams and the exit status.
let output = build().execute_full(Vec::new()).await.unwrap();
assert!(output.success);
assert_eq!(output.stdout, b"out");
assert_eq!(output.stderr, b"warning\n");

// Streaming: react to output as it arrives, without waiting for completion.
let mut handle = build().spawn(Vec::new()).await.unwrap();
while let Some(event) = handle.recv().await {
    match event {
        ShellEvent::Stdout(chunk) => { /* ... */ }
        ShellEvent::Stderr(chunk) => { /* ... */ }
    }
}
let status = handle.wait().await.unwrap();
```
