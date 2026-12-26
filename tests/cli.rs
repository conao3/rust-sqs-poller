use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

fn cli() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_sqs-poller"));
    command
        .env_clear()
        .env("AWS_ACCESS_KEY_ID", "mock-access-key")
        .env("AWS_SECRET_ACCESS_KEY", "mock-secret-key")
        .env("AWS_CONFIG_FILE", "/dev/null")
        .env("AWS_SHARED_CREDENTIALS_FILE", "/dev/null")
        .env("AWS_EC2_METADATA_DISABLED", "true")
        .env("AWS_REGION", "us-east-1")
        .env("AWS_MAX_ATTEMPTS", "1")
        .env("AWS_ENDPOINT_URL", "http://127.0.0.1:1")
        .env("AWS_ENDPOINT_URL_SQS", "http://127.0.0.1:1");
    command
}

fn startup(args: &[&str]) -> Output {
    let mut child = cli()
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if child.try_wait().unwrap().is_some() {
            return child.wait_with_output().unwrap();
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("CLI did not exit after receiving invalid startup arguments");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn cli_rejects_non_finite_interval_with_exit_2() {
    let output = startup(&[
        "--queue-url",
        "https://example.invalid/q",
        "--min-interval-secs",
        "NaN",
    ]);

    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(
            "error: need 0 < min-interval-secs <= max-interval-secs and multiplier >= 1.0"
        ),
        "unexpected stderr: {stderr}"
    );
}

#[test]
fn cli_checks_sqs_bounds_before_loading_aws() {
    for (flag, value, error) in [
        (
            "--wait-time-seconds",
            "21",
            "wait-time-seconds must be between 0 and 20",
        ),
        (
            "--max-messages",
            "11",
            "max-messages must be between 1 and 10",
        ),
        (
            "--visibility-timeout-seconds",
            "43201",
            "visibility-timeout-seconds must be between 0 and 43200",
        ),
    ] {
        let output = startup(&["--queue-url", "https://example.invalid/q", flag, value]);
        assert_eq!(output.status.code(), Some(2));
        assert!(String::from_utf8_lossy(&output.stderr).contains(error));
    }
}

#[test]
fn cli_rejects_an_unusable_http_sink_at_startup() {
    let output = startup(&[
        "--queue-url",
        "https://example.invalid/q",
        "--endpoint",
        "file:///invalid",
    ]);
    assert_eq!(output.status.code(), Some(2));
    let error = if cfg!(feature = "http") {
        "endpoint must be an absolute HTTP or HTTPS URL"
    } else {
        "--endpoint needs the http feature"
    };
    assert!(String::from_utf8_lossy(&output.stderr).contains(error));
}

#[test]
fn cli_rejects_an_empty_command_at_startup() {
    let output = startup(&["--queue-url", "https://example.invalid/q", "--command", ""]);
    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("error: command must not be empty"));
}

#[cfg(unix)]
mod queue {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{Ipv4Addr, TcpListener, TcpStream};
    use std::os::unix::process::CommandExt;
    use std::process::{Child, ExitStatus, Stdio};
    use std::time::{Duration, Instant};

    pub struct Running(pub Child);
    impl Drop for Running {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    pub fn request(listener: &TcpListener) -> (TcpStream, String, String) {
        let deadline = Instant::now() + Duration::from_secs(10);
        let (mut stream, _) = loop {
            match listener.accept() {
                Ok(connection) => break connection,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(
                        Instant::now() < deadline,
                        "no request reached the mock queue"
                    );
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(error) => panic!("mock queue accept failed: {error}"),
            }
        };
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        stream
            .set_write_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut reader = BufReader::new(&mut stream);
        let mut headers = String::new();
        loop {
            let mut line = String::new();
            assert_ne!(reader.read_line(&mut line).unwrap(), 0);
            if line == "\r\n" {
                break;
            }
            headers.push_str(&line);
        }
        let length = headers
            .lines()
            .filter_map(|line| line.split_once(':'))
            .find(|(key, _)| key.eq_ignore_ascii_case("content-length"))
            .unwrap()
            .1
            .trim()
            .parse()
            .unwrap();
        let mut body = vec![0; length];
        reader.read_exact(&mut body).unwrap();
        (stream, headers, String::from_utf8(body).unwrap())
    }

    pub fn respond(stream: TcpStream, body: &str) {
        respond_with(stream, "200 OK", body);
    }

    pub fn respond_with(mut stream: TcpStream, status: &str, body: &str) {
        write!(
            stream,
            "HTTP/1.1 {status}\r\nContent-Type: application/x-amz-json-1.0\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len(),
        )
        .unwrap();
    }

    pub fn mock_queue() -> (TcpListener, String) {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        listener.set_nonblocking(true).unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        (listener, endpoint)
    }

    pub fn wait_for_exit(child: &mut Running) -> ExitStatus {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                return status;
            }
            assert!(Instant::now() < deadline, "CLI failed to exit");
            std::thread::sleep(Duration::from_millis(10));
        }
    }

    pub fn command(endpoint: &str, args: &[&str]) -> std::process::Command {
        let mut command = super::cli();
        command
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("AWS_ENDPOINT_URL", endpoint)
            .env("AWS_ENDPOINT_URL_SQS", endpoint)
            .args(["--queue-url", &format!("{endpoint}/queue")])
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0);
        command
    }

    pub fn spawn(endpoint: &str, args: &[&str]) -> Running {
        Running(command(endpoint, args).spawn().unwrap())
    }

    pub fn signal(signal: &str, target: &str) {
        assert!(std::process::Command::new("kill")
            .args([signal, "--", target])
            .status()
            .unwrap()
            .success());
    }

    pub fn stderr(child: &mut Running) -> String {
        let mut text = String::new();
        let mut pipe = child.0.stderr.take().unwrap();
        pipe.read_to_string(&mut text).unwrap();
        text
    }
}

#[cfg(unix)]
#[test]
fn cli_receives_deletes_and_exits_while_a_receive_is_in_flight() {
    use queue::{mock_queue, request, respond, wait_for_exit, Running};
    use std::io::Read;

    let (listener, endpoint) = mock_queue();
    let queue_url = format!("{endpoint}/queue");
    let mut child = Running(
        cli()
            .env("AWS_ENDPOINT_URL", &endpoint)
            .env("AWS_ENDPOINT_URL_SQS", &endpoint)
            .args([
                "--queue-url",
                &queue_url,
                "--region",
                "us-east-1",
                "--visibility-timeout-seconds",
                "90",
                "--max-messages",
                "1",
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );

    let (receive, headers, body) = request(&listener);
    assert!(headers
        .to_ascii_lowercase()
        .contains("x-amz-target: amazonsqs.receivemessage"));
    assert!(body.contains(r#""VisibilityTimeout":90"#), "{body}");
    assert!(body.contains(r#""MaxNumberOfMessages":1"#), "{body}");
    respond(
        receive,
        r#"{"Messages":[{"MessageId":"mock-id","ReceiptHandle":"mock-receipt","Body":"mock body"}]}"#,
    );

    let (delete, headers, body) = request(&listener);
    assert!(headers
        .to_ascii_lowercase()
        .contains("x-amz-target: amazonsqs.deletemessage"));
    assert!(body.contains(r#""ReceiptHandle":"mock-receipt""#), "{body}");
    respond(delete, "{}");

    let (_pending, headers, _) = request(&listener);
    assert!(headers
        .to_ascii_lowercase()
        .contains("x-amz-target: amazonsqs.receivemessage"));
    assert!(Command::new("kill")
        .args(["-TERM", &child.0.id().to_string()])
        .status()
        .unwrap()
        .success());
    assert!(wait_for_exit(&mut child).success());
    let mut stdout = String::new();
    child
        .0
        .stdout
        .take()
        .unwrap()
        .read_to_string(&mut stdout)
        .unwrap();
    assert_eq!(
        stdout.trim_end(),
        r#"{"messageId":"mock-id","body":"mock body","attributes":{}}"#
    );
    let mut stderr = String::new();
    child
        .0
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut stderr)
        .unwrap();
    assert!(
        stderr.contains("received 1, deleted 1, failed 0, empty polls 0, receive errors 0"),
        "{stderr}"
    );
}

#[cfg(unix)]
#[test]
fn cli_reports_the_service_error_code_and_message() {
    use queue::{mock_queue, request, respond_with, signal, spawn, stderr, wait_for_exit};

    for (status, kind, message) in [
        ("403 Forbidden", "AccessDeniedException", "not authorized"),
        ("400 Bad Request", "QueueDoesNotExist", "no such queue"),
    ] {
        let (listener, endpoint) = mock_queue();
        let mut child = spawn(
            &endpoint,
            &["--min-interval-secs", "0.01", "--max-interval-secs", "0.01"],
        );
        let (receive, _, _) = request(&listener);
        respond_with(
            receive,
            status,
            &format!(r#"{{"__type":"com.amazonaws.sqs#{kind}","message":"{message}"}}"#),
        );
        let (_pending, _, _) = request(&listener);
        signal("-TERM", &child.0.id().to_string());
        assert!(wait_for_exit(&mut child).success());
        let stderr = stderr(&mut child);
        assert!(
            stderr.contains("receive failed: service error: "),
            "{stderr}"
        );
        assert!(stderr.contains(kind), "{stderr}");
        assert!(stderr.contains(message), "{stderr}");
        assert_eq!(stderr.matches("service error").count(), 1, "{stderr}");
    }
}

#[cfg(unix)]
#[test]
fn cli_stops_when_standard_output_is_closed() {
    use queue::{mock_queue, request, respond, spawn, stderr, wait_for_exit};

    let (listener, endpoint) = mock_queue();
    let mut child = spawn(&endpoint, &[]);
    let (receive, _, _) = request(&listener);
    drop(child.0.stdout.take());
    respond(
        receive,
        r#"{"Messages":[{"MessageId":"a","ReceiptHandle":"a","Body":"a"},{"MessageId":"b","ReceiptHandle":"b","Body":"b"}]}"#,
    );
    assert_eq!(wait_for_exit(&mut child).code(), Some(1));
    let stderr = stderr(&mut child);
    assert!(stderr.contains("standard output is closed"), "{stderr}");
    assert!(
        stderr.contains("received 1, deleted 0, failed 1"),
        "{stderr}"
    );
    assert!(listener.accept().is_err(), "a request followed the failure");
}

#[cfg(unix)]
#[test]
fn cli_keeps_handling_messages_when_standard_error_is_closed() {
    use queue::{mock_queue, request, respond, signal, spawn, wait_for_exit};
    use std::io::Read;

    let (listener, endpoint) = mock_queue();
    let mut child = spawn(
        &endpoint,
        &["--command", "sh", "-c", "echo $SQS_MESSAGE_ID; exit 1"],
    );
    let (receive, _, _) = request(&listener);
    drop(child.0.stderr.take());
    respond(
        receive,
        r#"{"Messages":[{"MessageId":"a","ReceiptHandle":"a","Body":"a"},{"MessageId":"b","ReceiptHandle":"b","Body":"b"}]}"#,
    );
    let (_pending, headers, _) = request(&listener);
    assert!(headers
        .to_ascii_lowercase()
        .contains("x-amz-target: amazonsqs.receivemessage"));
    signal("-TERM", &child.0.id().to_string());
    assert_eq!(wait_for_exit(&mut child).code(), Some(0));
    let mut stdout = String::new();
    let mut pipe = child.0.stdout.take().unwrap();
    pipe.read_to_string(&mut stdout).unwrap();
    assert_eq!(stdout, "a\nb\n");
}

#[cfg(unix)]
#[test]
fn cli_exits_1_when_standard_output_and_error_are_closed() {
    use queue::{command, mock_queue, request, respond, wait_for_exit, Running};
    use std::net::Shutdown;
    use std::os::{fd::OwnedFd, unix::net::UnixStream};

    let (listener, endpoint) = mock_queue();
    // Shutting the socket down closes it even if a concurrent test has just
    // forked and still holds a copy of the descriptor.
    let (output, reader) = UnixStream::pair().unwrap();
    reader.shutdown(Shutdown::Both).unwrap();
    let mut child = Running(
        command(&endpoint, &[])
            .stdout(OwnedFd::from(output.try_clone().unwrap()))
            .stderr(OwnedFd::from(output))
            .spawn()
            .unwrap(),
    );
    let (receive, _, _) = request(&listener);
    respond(
        receive,
        r#"{"Messages":[{"MessageId":"a","ReceiptHandle":"a","Body":"a"}]}"#,
    );
    assert_eq!(wait_for_exit(&mut child).code(), Some(1));
}

#[cfg(unix)]
#[test]
fn cli_lets_the_active_command_finish_after_a_terminal_interrupt() {
    use queue::{mock_queue, request, respond, signal, spawn, stderr, wait_for_exit};
    use std::io::{BufRead, BufReader};

    let (listener, endpoint) = mock_queue();
    let mut child = spawn(
        &endpoint,
        &[
            "--command",
            "sh",
            "-c",
            "echo started; sleep 1; echo finished",
        ],
    );
    let (receive, _, _) = request(&listener);
    respond(
        receive,
        r#"{"Messages":[{"MessageId":"a","ReceiptHandle":"a","Body":"a"}]}"#,
    );
    let mut lines = BufReader::new(child.0.stdout.take().unwrap()).lines();
    assert_eq!(lines.next().unwrap().unwrap(), "started");
    // A terminal delivers Ctrl-C to the whole foreground process group.
    signal("-INT", &format!("-{}", child.0.id()));
    assert_eq!(
        lines.next().map(Result::unwrap).as_deref(),
        Some("finished")
    );
    let (delete, headers, _) = request(&listener);
    assert!(headers
        .to_ascii_lowercase()
        .contains("x-amz-target: amazonsqs.deletemessage"));
    respond(delete, "{}");
    assert!(wait_for_exit(&mut child).success());
    let stderr = stderr(&mut child);
    assert!(
        stderr.contains("received 1, deleted 1, failed 0"),
        "{stderr}"
    );
}
