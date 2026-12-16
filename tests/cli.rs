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

#[cfg(unix)]
#[test]
fn cli_receives_deletes_and_exits_while_a_receive_is_in_flight() {
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::{Ipv4Addr, TcpListener, TcpStream};
    use std::process::Child;

    struct Running(Child);
    impl Drop for Running {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    fn request(listener: &TcpListener) -> (TcpStream, String, String) {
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

    fn respond(mut stream: TcpStream, body: &str) {
        write!(
            stream,
            "HTTP/1.1 200 OK\r\nContent-Type: application/x-amz-json-1.0\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len(),
        )
        .unwrap();
    }

    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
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
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Some(status) = child.0.try_wait().unwrap() {
            assert!(status.success(), "{status}");
            break;
        }
        assert!(
            Instant::now() < deadline,
            "CLI failed to exit after SIGTERM"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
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
