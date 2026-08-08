use std::ffi::OsStr;
use std::iter;
use std::process::{ExitStatus, Stdio};
use std::time::Duration;

use bstr::ByteSlice;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::{Child, Command};
use tokio::sync::mpsc;
use tokio::time::timeout;
use typed_builder::TypedBuilder;

use crate::{
    CommandArgument, EnvCollector, ExecutionOutput, Result, Script, Shell, ShellError, ShellEvent,
};

/// Size of the chunks read from the child's stdout/stderr pipes while streaming.
const READ_CHUNK_SIZE: usize = 8192;
/// Number of buffered [`ShellEvent`]s the streaming channel holds before a producer awaits a reader.
const EVENT_CHANNEL_CAPACITY: usize = 32;

#[derive(TypedBuilder)]
pub struct Execution {
    shell: Shell,
    timeout: Duration,
    cmd: String,
    #[builder(default)]
    init: Option<String>,
}

impl Execution {
    pub async fn execute(self, data: &[u8]) -> Result<Vec<u8>> {
        self.execute_with_envs(data, iter::empty::<(&str, &str)>())
            .await
    }

    pub async fn execute_with_envs<I, K, V>(self, data: &[u8], envs: I) -> Result<Vec<u8>>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<OsStr>,
        V: AsRef<OsStr>,
    {
        let (mut cmd_handle, _script) = spawn_child(self.shell, self.cmd, self.init, envs).await?;

        // Write STDIN
        let mut stdin = cmd_handle
            .stdin
            .take()
            .expect("Stdin missing for cmd handle");

        let write_stdin = async move {
            if let Err(err) = stdin.write_all(data).await {
                log::error!(target: "Shell", "Failed to write data to shell: {:?}", err);
            }
            drop(stdin);
            Ok(())
        };

        // Get output
        let get_output = async move {
            let timeout_output = timeout(self.timeout, cmd_handle.wait_with_output())
                .await
                .map_err(|_e| ShellError::Timeout)?;
            let output = timeout_output.map_err(ShellError::FailedOutput)?;

            if output.status.success() {
                let stripped_cmd_stdout = output.stdout.trim_end().to_vec();
                Ok(stripped_cmd_stdout)
            } else {
                Err(ShellError::Failure(
                    String::from_utf8_lossy(&output.stderr).into_owned(),
                ))
            }
        };

        // Wait for result
        // NOTE: Here, write_stdin will never complete the select since it always returns Ok.
        // This allows us to avoid spawning a task for it, but we don't care what is does.
        tokio::select! {
          Err(err) = write_stdin => Err(err),
          result = get_output => result,
        }
    }

    /// Runs the command to completion, returning both `stdout` and `stderr` in full,
    /// regardless of whether the command succeeded.
    ///
    /// This is a buffered convenience built on top of [`Execution::spawn`] for callers that
    /// don't need to observe output incrementally, only need the final, complete result.
    pub async fn execute_full(self, data: Vec<u8>) -> Result<ExecutionOutput> {
        self.execute_full_with_envs(data, iter::empty::<(&str, &str)>())
            .await
    }

    pub async fn execute_full_with_envs<I, K, V>(
        self,
        data: Vec<u8>,
        envs: I,
    ) -> Result<ExecutionOutput>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<OsStr>,
        V: AsRef<OsStr>,
    {
        let mut handle = self.spawn_with_envs(data, envs).await?;

        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        while let Some(event) = handle.recv().await {
            match event {
                ShellEvent::Stdout(chunk) => stdout.extend_from_slice(&chunk),
                ShellEvent::Stderr(chunk) => stderr.extend_from_slice(&chunk),
            }
        }

        let status = handle.wait().await?;
        Ok(ExecutionOutput {
            stdout: stdout.trim_end().to_vec(),
            stderr,
            success: status.success(),
        })
    }

    /// Spawns the command and returns immediately with a handle streaming `stdout`/`stderr`
    /// chunks as they're produced, instead of waiting for the command to finish.
    ///
    /// Useful for long running commands where output should be observed incrementally (e.g.
    /// to report progress) rather than collected all at once. See [`ExecutionHandle`].
    pub async fn spawn(self, data: Vec<u8>) -> Result<ExecutionHandle> {
        self.spawn_with_envs(data, iter::empty::<(&str, &str)>())
            .await
    }

    pub async fn spawn_with_envs<I, K, V>(self, data: Vec<u8>, envs: I) -> Result<ExecutionHandle>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<OsStr>,
        V: AsRef<OsStr>,
    {
        let (mut cmd_handle, script) = spawn_child(self.shell, self.cmd, self.init, envs).await?;
        let shell_timeout = self.timeout;

        let mut stdin = cmd_handle
            .stdin
            .take()
            .expect("Stdin missing for cmd handle");
        let mut stdout = cmd_handle
            .stdout
            .take()
            .expect("Stdout missing for cmd handle");
        let mut stderr = cmd_handle
            .stderr
            .take()
            .expect("Stderr missing for cmd handle");

        let (tx, rx) = mpsc::channel(EVENT_CHANNEL_CAPACITY);

        let task = tokio::spawn(async move {
            // Keep the prepared script (e.g. a temp .bat file) alive until the process is
            // done reading it, not just until it was spawned.
            let _script = script;

            // Fire-and-forget: we don't care about the result, only that the data was offered.
            tokio::spawn(async move {
                if let Err(err) = stdin.write_all(&data).await {
                    log::error!(target: "Shell", "Failed to write data to shell: {:?}", err);
                }
                drop(stdin);
            });

            let pump = async {
                let mut stdout_buf = [0u8; READ_CHUNK_SIZE];
                let mut stderr_buf = [0u8; READ_CHUNK_SIZE];
                let mut stdout_done = false;
                let mut stderr_done = false;

                while !stdout_done || !stderr_done {
                    tokio::select! {
                        res = stdout.read(&mut stdout_buf), if !stdout_done => {
                            match res {
                                Ok(0) => stdout_done = true,
                                Ok(n) => {
                                    if tx.send(ShellEvent::Stdout(stdout_buf[..n].to_vec())).await.is_err() {
                                        stdout_done = true;
                                    }
                                }
                                Err(_) => stdout_done = true,
                            }
                        }
                        res = stderr.read(&mut stderr_buf), if !stderr_done => {
                            match res {
                                Ok(0) => stderr_done = true,
                                Ok(n) => {
                                    if tx.send(ShellEvent::Stderr(stderr_buf[..n].to_vec())).await.is_err() {
                                        stderr_done = true;
                                    }
                                }
                                Err(_) => stderr_done = true,
                            }
                        }
                    }
                }

                cmd_handle.wait().await.map_err(ShellError::FailedOutput)
            };

            // NOTE: kill_on_drop(true) ensures that if `pump` is dropped here on timeout,
            // the still-owned `cmd_handle` gets killed rather than left running.
            timeout(shell_timeout, pump)
                .await
                .map_err(|_e| ShellError::Timeout)?
        });

        Ok(ExecutionHandle { events: rx, task })
    }
}

/// Builds and spawns the child process for `cmd` under `shell`, wired up with piped
/// stdin/stdout/stderr. The returned [`Script`] must be kept alive for as long as the child
/// process may still be reading it (e.g. a temp script file), not just until spawn time.
async fn spawn_child<I, K, V>(
    shell: Shell,
    cmd: String,
    init: Option<String>,
    envs: I,
) -> Result<(Child, Script)>
where
    I: IntoIterator<Item = (K, V)>,
    K: AsRef<OsStr>,
    V: AsRef<OsStr>,
{
    let script = Script::build(shell, cmd, init).await?;

    // NOTE: If kill_on_drop is proven not sufficiently reliable, we might want to explicitly kill the process
    // before exiting the function. This approach is slower since it awaits the process termination.
    let mut builder = Command::new(shell.to_string());
    for arg in shell.command_args() {
        builder.argument(arg);
    }
    let mut env_collector = EnvCollector::new(shell);
    for (key, val) in envs {
        env_collector.acc(key.as_ref(), val.as_ref());
        builder.env(key, val);
    }
    if let Some((key, val)) = env_collector.collect() {
        builder.env(key, val);
    }
    let child = builder
        .argument(&script.argument())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(ShellError::FailedSpawn)?;

    Ok((child, script))
}

/// A handle to a running command spawned via [`Execution::spawn`].
///
/// Yields [`ShellEvent`]s for `stdout`/`stderr` chunks as they're produced. Dropping the
/// handle (or otherwise not calling [`ExecutionHandle::recv`] or [`ExecutionHandle::wait`])
/// still lets the underlying process run to completion or timeout in the background.
pub struct ExecutionHandle {
    events: mpsc::Receiver<ShellEvent>,
    task: tokio::task::JoinHandle<Result<ExitStatus>>,
}

impl ExecutionHandle {
    /// Waits for the next chunk of output. Returns `None` once the command has finished and
    /// all remaining output has been delivered.
    pub async fn recv(&mut self) -> Option<ShellEvent> {
        self.events.recv().await
    }

    /// Waits for the command to finish and returns its exit status.
    ///
    /// Safe to call without having drained [`ExecutionHandle::recv`] first: any unread events
    /// are drained and discarded here so the producer never blocks waiting for a reader that
    /// isn't coming.
    pub async fn wait(mut self) -> Result<ExitStatus> {
        while self.events.recv().await.is_some() {}
        self.task.await.map_err(ShellError::FailedJoin)?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[cfg(unix)]
    async fn should_execute_sh() {
        let execution = Execution::builder()
            .shell(Shell::Sh)
            .cmd(r#"jq -r .hello"#.to_string())
            .timeout(Duration::from_millis(10000))
            .build();

        let data = execution.execute(b"{\"hello\":\"world\"}").await.unwrap();

        assert_eq!(b"world"[..], data);
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn should_execute_bash() {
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
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn should_execute_with_envs() {
        let execution = Execution::builder()
            .shell(Shell::Sh)
            .cmd(r#"echo $TEST | jq -r .hello"#.to_string())
            .timeout(Duration::from_millis(10000))
            .build();

        let data = execution
            .execute_with_envs(b"", [("TEST", "{\"hello\":\"world\"}")])
            .await
            .unwrap();

        assert_eq!(b"world"[..], data);
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn should_execute_init_script() {
        let execution = Execution::builder()
            .shell(Shell::Sh)
            .cmd(r#"echo "$TEST""#.to_string())
            .init(Some(r#"export TEST="HELLO WORLD!""#.to_string()))
            .timeout(Duration::from_millis(10000))
            .build();

        let data = execution.execute(b"").await.unwrap();

        assert_eq!(b"HELLO WORLD!"[..], data);
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn should_return_err() {
        let execution = Execution::builder()
            .shell(Shell::Sh)
            .cmd(r#"nonexistantcommand"#.to_string())
            .timeout(Duration::from_millis(10000))
            .build();

        let err = execution.execute(b"").await.unwrap_err();

        assert!(matches!(err, ShellError::Failure(_)));
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn should_timeout() {
        let execution = Execution::builder()
            .shell(Shell::Sh)
            .cmd(r#"sleep 5"#.to_string())
            .timeout(Duration::from_millis(200))
            .build();

        let err = execution.execute(b"").await.unwrap_err();

        assert!(matches!(err, ShellError::Timeout));
    }

    #[tokio::test]
    #[cfg(windows)]
    async fn should_execute_cmd() {
        let execution = Execution::builder()
            .shell(Shell::Cmd)
            .cmd(
                r#"
                set /p input=""
                echo hello %input%
                "#
                .to_string(),
            )
            .timeout(Duration::from_millis(10000))
            .build();

        let data = execution.execute(b"world").await.unwrap();

        assert_eq!(b"hello world"[..], data);
    }

    #[tokio::test]
    #[cfg(windows)]
    async fn should_execute_powershell() {
        let execution = Execution::builder()
            .shell(Shell::Powershell)
            .cmd(
                r#"
                $InputValue = $input | ForEach-Object ToUpper
                Write-Host "hello`n & $InputValue"
                "#
                .to_string(),
            )
            .timeout(Duration::from_millis(10000))
            .build();

        let data = execution.execute(b"world").await.unwrap();

        assert_eq!(b"hello\n & WORLD"[..], data);
    }

    #[tokio::test]
    #[cfg(windows)]
    async fn should_execute_wsl() {
        let execution = Execution::builder()
            .shell(Shell::Wsl)
            .cmd(
                r#"
                INPUT=$(cat);
                echo "hello $INPUT"
                "#
                .to_string(),
            )
            .timeout(Duration::from_millis(10000))
            .build();

        let data = execution.execute(b"world").await.unwrap();

        assert_eq!(b"hello world"[..], data);
    }

    #[tokio::test]
    #[cfg(windows)]
    async fn should_execute_wsl_env() {
        let execution = Execution::builder()
            .shell(Shell::Wsl)
            .cmd(
                r#"
                echo "hello $INPUT"
                "#
                .to_string(),
            )
            .timeout(Duration::from_millis(10000))
            .build();

        let data = execution
            .execute_with_envs(b"", [("INPUT", "world")])
            .await
            .unwrap();

        assert_eq!(b"hello world"[..], data);
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn should_stream_stdout_and_stderr() {
        let execution = Execution::builder()
            .shell(Shell::Sh)
            .cmd(r#"echo out1; echo err1 1>&2; echo out2"#.to_string())
            .timeout(Duration::from_millis(10000))
            .build();

        let mut handle = execution.spawn(Vec::new()).await.unwrap();

        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        while let Some(event) = handle.recv().await {
            match event {
                ShellEvent::Stdout(chunk) => stdout.extend_from_slice(&chunk),
                ShellEvent::Stderr(chunk) => stderr.extend_from_slice(&chunk),
            }
        }

        let status = handle.wait().await.unwrap();

        assert!(status.success());
        assert_eq!(stdout, b"out1\nout2\n");
        assert_eq!(stderr, b"err1\n");
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn should_stop_streaming_on_timeout() {
        let execution = Execution::builder()
            .shell(Shell::Sh)
            .cmd(r#"sleep 5"#.to_string())
            .timeout(Duration::from_millis(200))
            .build();

        let handle = execution.spawn(Vec::new()).await.unwrap();
        let err = handle.wait().await.unwrap_err();

        assert!(matches!(err, ShellError::Timeout));
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn execute_full_should_capture_both_streams_on_failure() {
        let execution = Execution::builder()
            .shell(Shell::Sh)
            .cmd(r#"echo out; echo err 1>&2; exit 1"#.to_string())
            .timeout(Duration::from_millis(10000))
            .build();

        let output = execution.execute_full(Vec::new()).await.unwrap();

        assert!(!output.success);
        assert_eq!(output.stdout, b"out");
        assert_eq!(output.stderr, b"err\n");
    }

    #[tokio::test]
    #[cfg(unix)]
    async fn execute_full_should_capture_stderr_on_success() {
        let execution = Execution::builder()
            .shell(Shell::Sh)
            .cmd(r#"echo warn 1>&2; echo ok"#.to_string())
            .timeout(Duration::from_millis(10000))
            .build();

        let output = execution.execute_full(Vec::new()).await.unwrap();

        assert!(output.success);
        assert_eq!(output.stdout, b"ok");
        assert_eq!(output.stderr, b"warn\n");
    }

    #[tokio::test]
    #[cfg(windows)]
    async fn should_stream_stdout_and_stderr() {
        let execution = Execution::builder()
            .shell(Shell::Cmd)
            .cmd(
                r#"
                echo out1
                echo err1 1>&2
                echo out2
                "#
                .to_string(),
            )
            .timeout(Duration::from_millis(10000))
            .build();

        let mut handle = execution.spawn(Vec::new()).await.unwrap();

        let mut stdout = Vec::new();
        let mut stderr = Vec::new();
        while let Some(event) = handle.recv().await {
            match event {
                ShellEvent::Stdout(chunk) => stdout.extend_from_slice(&chunk),
                ShellEvent::Stderr(chunk) => stderr.extend_from_slice(&chunk),
            }
        }

        let status = handle.wait().await.unwrap();

        assert!(status.success());
        assert_eq!(stdout, b"out1\r\nout2\r\n");
        // cmd.exe's `echo` treats the space before `1>&2` as literal text.
        assert_eq!(stderr, b"err1 \r\n");
    }

    #[tokio::test]
    #[cfg(windows)]
    async fn execute_full_should_capture_both_streams_on_failure() {
        let execution = Execution::builder()
            .shell(Shell::Cmd)
            .cmd(
                r#"
                echo out
                echo err 1>&2
                exit /b 1
                "#
                .to_string(),
            )
            .timeout(Duration::from_millis(10000))
            .build();

        let output = execution.execute_full(Vec::new()).await.unwrap();

        assert!(!output.success);
        assert_eq!(output.stdout, b"out");
        // cmd.exe's `echo` treats the space before `1>&2` as literal text.
        assert_eq!(output.stderr, b"err \r\n");
    }

    #[tokio::test]
    #[cfg(windows)]
    async fn execute_full_should_capture_stderr_on_success() {
        let execution = Execution::builder()
            .shell(Shell::Cmd)
            .cmd(
                r#"
                echo warn 1>&2
                echo ok
                "#
                .to_string(),
            )
            .timeout(Duration::from_millis(10000))
            .build();

        let output = execution.execute_full(Vec::new()).await.unwrap();

        assert!(output.success);
        assert_eq!(output.stdout, b"ok");
        // cmd.exe's `echo` treats the space before `1>&2` as literal text.
        assert_eq!(output.stderr, b"warn \r\n");
    }
}
