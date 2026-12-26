use std::io::Write as _;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use sqs_poller::{run_with_options, Config, HandlerResult, Message, RunOptions};
use tokio_util::sync::CancellationToken;

/// Polls an SQS queue with an exponential backoff while the queue is
/// empty, resetting the moment a message arrives.
///
/// Each message goes to exactly one sink: an HTTP endpoint, a command,
/// or standard output (the default). A message is deleted only when its
/// sink accepts it.
#[derive(Parser, Debug)]
#[command(version, about)]
struct Args {
    /// The queue to poll.
    #[arg(long, env = "SQS_POLLER_QUEUE_URL")]
    queue_url: String,

    /// POST each message body to this URL. The message is deleted when
    /// the endpoint answers with a 2xx status.
    #[arg(long, conflicts_with = "command")]
    endpoint: Option<String>,

    /// Run this command once per message, with the message body on
    /// standard input and its ID in $SQS_MESSAGE_ID. The message is
    /// deleted when the command exits with status 0. Every argument after
    /// this flag belongs to the command, so put it last.
    #[arg(long, num_args = 1.., allow_hyphen_values = true)]
    command: Option<Vec<String>>,

    /// Sleep after the first empty poll, in seconds.
    #[arg(long, default_value_t = 1.0)]
    min_interval_secs: f64,

    /// Longest sleep between polls, in seconds.
    #[arg(long, default_value_t = 300.0)]
    max_interval_secs: f64,

    /// Backoff growth factor per empty poll.
    #[arg(long, default_value_t = 2.0)]
    multiplier: f64,

    /// WaitTimeSeconds of each receive (long polling).
    #[arg(long, default_value_t = 20)]
    wait_time_seconds: i32,

    /// MaxNumberOfMessages of each receive.
    #[arg(long, default_value_t = 10)]
    max_messages: i32,

    /// Override the queue's visibility timeout for each batch (0–43200 seconds).
    #[arg(long)]
    visibility_timeout_seconds: Option<i32>,

    /// Disable jitter on the backoff sleeps.
    #[arg(long)]
    no_jitter: bool,

    /// AWS region override.
    #[arg(long)]
    region: Option<String>,

    /// AWS profile override.
    #[arg(long)]
    profile: Option<String>,
}

/// Writes a diagnostic line to standard error. Unlike `eprintln!`, it does not
/// panic when standard error is closed.
macro_rules! report {
    ($($arg:tt)*) => {{
        let _ = writeln!(std::io::stderr(), $($arg)*);
    }};
}

fn json_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            ch if ch.is_control() => out.push_str(&format!("\\u{:04x}", ch as u32)),
            ch => out.push(ch),
        }
    }
    out
}

fn format_message(message: &Message) -> String {
    let mut line = String::from("{");
    line.push_str(&format!(
        "\"messageId\":\"{}\"",
        json_escape(message.message_id.as_deref().unwrap_or_default())
    ));
    line.push_str(&format!(
        ",\"body\":\"{}\"",
        json_escape(message.body.as_deref().unwrap_or_default())
    ));
    line.push_str(",\"attributes\":{");
    let mut first = true;
    if let Some(attributes) = &message.attributes {
        for (key, value) in attributes {
            if !first {
                line.push(',');
            }
            first = false;
            line.push_str(&format!(
                "\"{}\":\"{}\"",
                json_escape(key.as_str()),
                json_escape(value)
            ));
        }
    }
    line.push_str("}}");
    line
}

fn print_message(message: &Message) -> HandlerResult {
    let line = format_message(message);
    let stdout = std::io::stdout();
    let mut lock = stdout.lock();
    writeln!(lock, "{line}")?;
    lock.flush()?;
    Ok(())
}

fn is_broken_pipe(result: &HandlerResult) -> bool {
    result
        .as_ref()
        .err()
        .and_then(|error| error.downcast_ref::<std::io::Error>())
        .is_some_and(|error| error.kind() == std::io::ErrorKind::BrokenPipe)
}

/// Joins an error with its causes. SDK and HTTP client errors name only the
/// failing stage and keep the reason in their sources.
fn describe_error(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(cause) = source {
        let detail = cause.to_string();
        if !text.contains(&detail) {
            text.push_str(": ");
            text.push_str(&detail);
        }
        source = cause.source();
    }
    text
}

async fn run_command(command: &[String], message: &Message) -> HandlerResult {
    use tokio::io::AsyncWriteExt as _;
    let mut process = tokio::process::Command::new(&command[0]);
    // A terminal sends Ctrl-C to its whole foreground process group. A
    // separate group lets the active command finish its message.
    #[cfg(unix)]
    process.process_group(0);
    let mut child = process
        .args(&command[1..])
        .env(
            "SQS_MESSAGE_ID",
            message.message_id.as_deref().unwrap_or_default(),
        )
        .stdin(std::process::Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    if let Some(mut stdin) = child.stdin.take() {
        if let Err(err) = stdin
            .write_all(message.body.as_deref().unwrap_or_default().as_bytes())
            .await
        {
            if err.kind() != std::io::ErrorKind::BrokenPipe {
                return Err(err.into());
            }
        }
    }
    let status = child.wait().await?;
    if status.success() {
        Ok(())
    } else {
        Err(std::io::Error::other(format!("command exited with {status}")).into())
    }
}

#[cfg(feature = "http")]
async fn post_message(
    http: &reqwest::Client,
    endpoint: &reqwest::Url,
    message: &Message,
) -> HandlerResult {
    let response = http
        .post(endpoint.clone())
        .header(
            "x-sqs-message-id",
            message.message_id.as_deref().unwrap_or_default(),
        )
        .body(message.body.clone().unwrap_or_default())
        .send()
        .await?;
    if response.status().is_success() {
        Ok(())
    } else {
        Err(std::io::Error::other(format!("endpoint answered with {}", response.status())).into())
    }
}

fn parse_backoff_args(
    min_interval_secs: f64,
    max_interval_secs: f64,
    multiplier: f64,
) -> Option<(Duration, Duration, f64)> {
    if !min_interval_secs.is_finite()
        || !max_interval_secs.is_finite()
        || !multiplier.is_finite()
        || min_interval_secs <= 0.0
        || max_interval_secs < min_interval_secs
        || multiplier < 1.0
    {
        return None;
    }
    let min_interval = Duration::try_from_secs_f64(min_interval_secs).ok()?;
    let max_interval = Duration::try_from_secs_f64(max_interval_secs).ok()?;
    if min_interval.is_zero() || max_interval < min_interval {
        return None;
    }
    Some((min_interval, max_interval, multiplier))
}

enum Sink {
    Stdout,
    Command(Vec<String>),
    #[cfg(feature = "http")]
    Http(reqwest::Client, reqwest::Url),
}

impl Sink {
    fn from_args(args: &Args) -> Result<Self, String> {
        if let Some(endpoint) = &args.endpoint {
            #[cfg(feature = "http")]
            {
                let url = reqwest::Url::parse(endpoint)
                    .ok()
                    .filter(|url| matches!(url.scheme(), "http" | "https") && url.has_host())
                    .ok_or("endpoint must be an absolute HTTP or HTTPS URL")?;
                let http = reqwest::Client::builder()
                    .redirect(reqwest::redirect::Policy::none())
                    .build()
                    .map_err(|error| format!("could not initialize HTTP sink: {error}"))?;
                return Ok(Self::Http(http, url));
            }
            #[cfg(not(feature = "http"))]
            {
                let _ = endpoint;
                return Err("--endpoint needs the http feature, which this build lacks".into());
            }
        }
        Ok(match &args.command {
            Some(command) if command.first().is_some_and(String::is_empty) => {
                return Err("command must not be empty".into());
            }
            Some(command) => Self::Command(command.clone()),
            None => Self::Stdout,
        })
    }

    async fn deliver(&self, message: &Message) -> HandlerResult {
        match self {
            Self::Stdout => print_message(message),
            Self::Command(command) => run_command(command, message).await,
            #[cfg(feature = "http")]
            Self::Http(http, endpoint) => post_message(http, endpoint, message).await,
        }
    }
}

fn install_shutdown_signal(shutdown: CancellationToken) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut interrupt = signal(SignalKind::interrupt())?;
        let mut terminate = signal(SignalKind::terminate())?;
        tokio::spawn(async move {
            tokio::select! {
                _ = interrupt.recv() => {},
                _ = terminate.recv() => {},
            }
            shutdown.cancel();
        });
    }
    #[cfg(not(unix))]
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            shutdown.cancel();
        }
    });
    Ok(())
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    let Some((min_interval, max_interval, multiplier)) = parse_backoff_args(
        args.min_interval_secs,
        args.max_interval_secs,
        args.multiplier,
    ) else {
        report!("error: need 0 < min-interval-secs <= max-interval-secs and multiplier >= 1.0");
        return ExitCode::from(2);
    };

    let mut config = Config::new(&args.queue_url);
    config.min_interval = min_interval;
    config.max_interval = max_interval;
    config.multiplier = multiplier;
    config.wait_time_seconds = args.wait_time_seconds;
    config.max_messages = args.max_messages;
    config.jitter = !args.no_jitter;
    config.on_error = Some(Arc::new(|error| {
        report!("sqs-poller: {}", describe_error(&error))
    }));

    let options = match args.visibility_timeout_seconds {
        Some(seconds) => RunOptions::new().with_visibility_timeout_seconds(seconds),
        None => RunOptions::new(),
    };
    if let Err(error) = config.validate().and_then(|()| options.validate()) {
        report!("error: {error}");
        return ExitCode::from(2);
    }
    let sink = match Sink::from_args(&args) {
        Ok(sink) => Arc::new(sink),
        Err(error) => {
            report!("error: {error}");
            return ExitCode::from(2);
        }
    };

    let shutdown = CancellationToken::new();
    if let Err(error) = install_shutdown_signal(shutdown.clone()) {
        report!("error: could not listen for shutdown signals: {error}");
        return ExitCode::FAILURE;
    }
    let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest());
    if let Some(region) = &args.region {
        loader = loader.region(aws_sdk_sqs::config::Region::new(region.clone()));
    }
    if let Some(profile) = &args.profile {
        loader = loader.profile_name(profile);
    }
    let aws = tokio::select! {
        biased;
        _ = shutdown.cancelled() => return ExitCode::SUCCESS,
        aws = loader.load() => aws,
    };
    let client = aws_sdk_sqs::Client::new(&aws);
    let output_closed = CancellationToken::new();
    let on_output_closed = (output_closed.clone(), shutdown.clone());

    let stats = match run_with_options(
        config,
        options,
        client,
        move |message| {
            let sink = Arc::clone(&sink);
            let (output_closed, shutdown) = on_output_closed.clone();
            async move {
                let result = sink.deliver(&message).await;
                // No later message can be printed either. Stop instead of
                // spending the receive count of everything in the queue.
                if matches!(*sink, Sink::Stdout) && is_broken_pipe(&result) {
                    output_closed.cancel();
                    shutdown.cancel();
                }
                result
            }
        },
        shutdown,
    )
    .await
    {
        Ok(stats) => stats,
        Err(error) => {
            report!("error: {error}");
            return ExitCode::from(2);
        }
    };

    report!(
        "sqs-poller: stopped. received {}, deleted {}, failed {}, empty polls {}, receive errors {}",
        stats.received, stats.deleted, stats.failed, stats.empty_polls, stats.receive_errors
    );
    if output_closed.is_cancelled() {
        report!("error: standard output is closed");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_escape_controls() {
        assert_eq!(json_escape(r#"a"b\c"#), r#"a\"b\\c"#);
        assert_eq!(json_escape("a\nb\rc\td"), r"a\nb\rc\td");
        assert_eq!(json_escape("\x00\x08\x1f"), r"\u0000\u0008\u001f");
        assert_eq!(json_escape("日本語 café"), "日本語 café");
    }

    #[test]
    fn format_message_escapes_fields() {
        let msg = Message::builder()
            .message_id("id-1")
            .body("line1\n\"line2\"")
            .build();
        assert_eq!(
            format_message(&msg),
            r#"{"messageId":"id-1","body":"line1\n\"line2\"","attributes":{}}"#
        );
    }

    #[test]
    fn parse_backoff_args_rejects_non_finite_and_invalid() {
        assert!(parse_backoff_args(f64::NAN, 300.0, 2.0).is_none());
        assert!(parse_backoff_args(1.0, f64::NAN, 2.0).is_none());
        assert!(parse_backoff_args(1.0, 300.0, f64::NAN).is_none());
        assert!(parse_backoff_args(f64::INFINITY, 300.0, 2.0).is_none());
        assert!(parse_backoff_args(1.0, f64::INFINITY, 2.0).is_none());
        assert!(parse_backoff_args(1.0, 300.0, f64::INFINITY).is_none());
        assert!(parse_backoff_args(0.0, 300.0, 2.0).is_none());
        assert!(parse_backoff_args(-1.0, 300.0, 2.0).is_none());
        assert!(parse_backoff_args(10.0, 5.0, 2.0).is_none());
        assert!(parse_backoff_args(1.0, 300.0, 0.5).is_none());
        assert!(parse_backoff_args(1.0, 1e20, 2.0).is_none());
        assert!(parse_backoff_args(1e-20, 300.0, 2.0).is_none());

        assert_eq!(
            parse_backoff_args(1.0, 300.0, 1e20),
            Some((Duration::from_secs(1), Duration::from_secs(300), 1e20))
        );
    }

    #[tokio::test]
    async fn run_command_ignores_unread_stdin() {
        let msg = Message::builder()
            .message_id("m-1")
            .body("x".repeat(1024 * 1024))
            .build();
        let res = run_command(&["true".into()], &msg).await;
        assert!(res.is_ok(), "expected Ok(()), got {res:?}");
    }

    #[tokio::test]
    async fn run_command_nonzero_exit_is_error() {
        let msg = Message::builder().message_id("m-2").body("payload").build();
        let res = run_command(&["false".into()], &msg).await;
        assert!(res.is_err(), "expected Err, got {res:?}");
    }

    #[tokio::test]
    async fn run_command_passes_body_and_message_id() {
        let msg = Message::builder()
            .message_id("m-42")
            .body("hello body")
            .build();
        let res = run_command(
            &[
                "sh".into(),
                "-c".into(),
                r#"test "$SQS_MESSAGE_ID" = "m-42" && test "$(cat)" = "hello body""#.into(),
            ],
            &msg,
        )
        .await;
        assert!(res.is_ok(), "expected Ok(()), got {res:?}");
    }
}
