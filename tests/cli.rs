use std::process::Command;

#[test]
fn cli_rejects_non_finite_interval_with_exit_2() {
    let output = Command::new(env!("CARGO_BIN_EXE_sqs-poller"))
        .args([
            "--queue-url",
            "https://example.invalid/q",
            "--min-interval-secs",
            "NaN",
        ])
        .output()
        .expect("failed to execute sqs-poller");

    assert_eq!(output.status.code(), Some(2));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(
            "error: need 0 < min-interval-secs <= max-interval-secs and multiplier >= 1.0"
        ),
        "unexpected stderr: {stderr}"
    );
}
