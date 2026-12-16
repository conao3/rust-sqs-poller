//! An SQS poller that backs off exponentially while the queue is empty.
//!
//! Long polling alone does not fix the cost of watching an idle queue: a
//! 20 second long poll still adds up to about 4,320 empty receives a day,
//! per queue, per consumer. This crate sleeps between polls instead. The
//! sleep starts short, grows exponentially while the queue stays empty,
//! and resets to the minimum the moment a message arrives, so a busy
//! queue is drained at full speed and an idle queue costs one receive
//! per `max_interval` (plus the long poll wait itself).
//!
//! ```no_run
//! use sqs_poller::{run, Config};
//! use tokio_util::sync::CancellationToken;
//!
//! #[tokio::main]
//! async fn main() {
//!     let aws = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
//!     let client = aws_sdk_sqs::Client::new(&aws);
//!     let config = Config::new("https://example.invalid/queue");
//!     let shutdown = CancellationToken::new();
//!     let stats = run(config, client, |message| async move {
//!         println!("{}", message.body.as_deref().unwrap_or_default());
//!         Ok(())
//!     }, shutdown).await;
//!     println!("received {}, deleted {}", stats.received, stats.deleted);
//! }
//! ```

mod backoff;

use std::error::Error as StdError;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use aws_sdk_sqs::Client;
use tokio_util::sync::CancellationToken;

pub use aws_sdk_sqs::types::Message;
pub use backoff::Backoff;

/// The result a handler returns. `Ok(())` deletes the message. `Err`
/// leaves it in the queue, where the visibility timeout makes it
/// available again and the queue's redrive policy eventually sends it
/// to the dead-letter queue.
pub type HandlerResult = Result<(), Box<dyn StdError + Send + Sync>>;

/// Errors the poller reports through the `on_error` callback. Polling
/// continues after every error, so these are notifications, not control
/// flow.
#[derive(Debug)]
pub enum Error {
    /// A `ReceiveMessage` call failed.
    Receive(Box<dyn StdError + Send + Sync>),
    /// A `DeleteMessage` call failed or the message had no receipt handle.
    /// The message may be delivered again.
    Delete(Box<dyn StdError + Send + Sync>),
    /// The handler returned an error for a message. The message stays in
    /// the queue.
    Handler(Box<dyn StdError + Send + Sync>),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Receive(e) => write!(f, "receive failed: {e}"),
            Error::Delete(e) => write!(f, "delete failed: {e}"),
            Error::Handler(e) => write!(f, "handler failed: {e}"),
        }
    }
}

impl StdError for Error {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Receive(error) | Self::Delete(error) | Self::Handler(error) => {
                Some(error.as_ref())
            }
        }
    }
}

/// Invalid poller configuration. Returned by [`Config::validate`],
/// [`RunOptions::validate`], and [`run_with_options`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ConfigError {
    /// The queue URL is empty or whitespace.
    EmptyQueueUrl,
    /// The minimum interval is zero.
    ZeroMinInterval,
    /// The maximum interval is shorter than the minimum.
    InvalidMaxInterval,
    /// The multiplier is not finite or is below one.
    InvalidMultiplier,
    /// The long polling wait is outside SQS's 0–20 second range.
    InvalidWaitTime,
    /// The receive batch size is outside SQS's 1–10 message range.
    InvalidMaxMessages,
    /// The visibility timeout is outside SQS's 0–43,200 second range.
    InvalidVisibilityTimeout,
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::EmptyQueueUrl => "queue URL must not be empty",
            Self::ZeroMinInterval => "min interval must be positive",
            Self::InvalidMaxInterval => "max interval must be at least min",
            Self::InvalidMultiplier => "multiplier must be finite and at least 1.0",
            Self::InvalidWaitTime => "wait-time-seconds must be between 0 and 20",
            Self::InvalidMaxMessages => "max-messages must be between 1 and 10",
            Self::InvalidVisibilityTimeout => {
                "visibility-timeout-seconds must be between 0 and 43200"
            }
        })
    }
}

impl StdError for ConfigError {}

/// Optional receive settings for [`run_with_options`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct RunOptions {
    visibility_timeout_seconds: Option<i32>,
}

impl RunOptions {
    /// Uses the queue's visibility timeout, without overriding it.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets a per-receive visibility timeout in seconds (0 through 43,200).
    ///
    /// It starts when the messages are received, not when each handler
    /// starts. Allow enough time for the whole batch and delete requests.
    /// Zero makes messages immediately visible again.
    pub fn with_visibility_timeout_seconds(mut self, seconds: i32) -> Self {
        self.visibility_timeout_seconds = Some(seconds);
        self
    }

    /// Validates the receive options without making an AWS request.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self
            .visibility_timeout_seconds
            .is_some_and(|seconds| !(0..=43_200).contains(&seconds))
        {
            return Err(ConfigError::InvalidVisibilityTimeout);
        }
        Ok(())
    }
}

/// Poller configuration.
#[derive(Clone)]
pub struct Config {
    /// The queue to poll.
    pub queue_url: String,
    /// Sleep after the first empty poll, and the value the backoff
    /// resets to when a message arrives. Default 1 s.
    pub min_interval: Duration,
    /// Longest sleep between polls. Default 300 s.
    pub max_interval: Duration,
    /// Growth factor per empty poll. Default 2.0.
    pub multiplier: f64,
    /// `WaitTimeSeconds` of each receive (long polling). Default 20.
    pub wait_time_seconds: i32,
    /// `MaxNumberOfMessages` of each receive. Default 10.
    pub max_messages: i32,
    /// Applies equal jitter to each sleep (the second half of the delay
    /// is randomized), so many pollers on the same queue do not wake up
    /// in lockstep. Default true.
    pub jitter: bool,
    /// Called with every receive, delete, and handler error. Polling
    /// continues regardless. Default: errors are dropped silently.
    pub on_error: Option<Arc<dyn Fn(Error) + Send + Sync>>,
}

impl Config {
    /// Creates a configuration with the documented defaults.
    pub fn new(queue_url: impl Into<String>) -> Self {
        Self {
            queue_url: queue_url.into(),
            min_interval: Duration::from_secs(1),
            max_interval: Duration::from_secs(300),
            multiplier: 2.0,
            wait_time_seconds: 20,
            max_messages: 10,
            jitter: true,
            on_error: None,
        }
    }

    /// Validates the backoff and SQS request bounds without contacting AWS.
    ///
    /// This checks that a queue URL was supplied, not whether it exists or
    /// is permitted by AWS.
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.queue_url.trim().is_empty() {
            return Err(ConfigError::EmptyQueueUrl);
        }
        Backoff::validate(self.min_interval, self.max_interval, self.multiplier)?;
        if !(0..=20).contains(&self.wait_time_seconds) {
            return Err(ConfigError::InvalidWaitTime);
        }
        if !(1..=10).contains(&self.max_messages) {
            return Err(ConfigError::InvalidMaxMessages);
        }
        Ok(())
    }

    fn report(&self, error: Error) {
        if let Some(on_error) = &self.on_error {
            on_error(error);
        }
    }
}

/// Counters accumulated over one [`run`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Stats {
    /// Messages handed to the handler.
    pub received: u64,
    /// Messages deleted after the handler returned `Ok`.
    pub deleted: u64,
    /// Messages the handler rejected, plus messages that could not be
    /// deleted. They may be delivered again.
    pub failed: u64,
    /// Receives that returned no message.
    pub empty_polls: u64,
    /// `ReceiveMessage` calls that failed.
    pub receive_errors: u64,
}

fn jittered(delay: Duration, jitter: bool) -> Duration {
    if !jitter {
        return delay;
    }
    let nanos = delay.as_nanos();
    let jittered_nanos = fastrand::u128(nanos.div_ceil(2)..=nanos);
    // The sampled value is at most delay, so the components fit Duration.
    Duration::new(
        (jittered_nanos / 1_000_000_000) as u64,
        (jittered_nanos % 1_000_000_000) as u32,
    )
}

/// Sleeps for `delay`, returning `false` if shutdown fired first.
async fn sleep_or_shutdown(delay: Duration, shutdown: &CancellationToken) -> bool {
    tokio::select! {
        biased;
        _ = shutdown.cancelled() => false,
        _ = tokio::time::sleep(delay) => true,
    }
}

/// Polls the queue until `shutdown` is cancelled, handing each message
/// to `handler`.
///
/// The first poll runs immediately. While receives come back empty, the
/// sleep between polls grows exponentially (see [`Backoff`]); a receive
/// with at least one message resets it. Messages are processed one at a
/// time, in receive order. Consecutive receive errors have an independent
/// backoff with the same settings, reset by any successful receive.
///
/// Cancellation interrupts in-flight receives and sleeps. An active handler
/// and its delete, if accepted, finish before returning. Other messages from
/// that batch are not started or deleted and become visible according to SQS
/// visibility rules.
///
/// For checked configuration and optional receive settings, use
/// [`run_with_options`].
///
/// # Panics
///
/// Panics if the intervals and multiplier do not satisfy the
/// [`Backoff::new`] requirements.
pub async fn run<F, Fut>(
    config: Config,
    client: Client,
    handler: F,
    shutdown: CancellationToken,
) -> Stats
where
    F: Fn(Message) -> Fut + Send + Sync,
    Fut: Future<Output = HandlerResult> + Send,
{
    poll(config, RunOptions::default(), client, handler, shutdown).await
}

/// Validates the configuration and receive options, then polls as in [`run`].
///
/// Returns invalid settings before sending any requests or invoking the handler.
pub async fn run_with_options<F, Fut>(
    config: Config,
    options: RunOptions,
    client: Client,
    handler: F,
    shutdown: CancellationToken,
) -> Result<Stats, ConfigError>
where
    F: Fn(Message) -> Fut + Send + Sync,
    Fut: Future<Output = HandlerResult> + Send,
{
    config.validate()?;
    options.validate()?;
    Ok(poll(config, options, client, handler, shutdown).await)
}

async fn poll<F, Fut>(
    config: Config,
    options: RunOptions,
    client: Client,
    handler: F,
    shutdown: CancellationToken,
) -> Stats
where
    F: Fn(Message) -> Fut + Send + Sync,
    Fut: Future<Output = HandlerResult> + Send,
{
    let mut idle_backoff =
        Backoff::new(config.min_interval, config.max_interval, config.multiplier);
    let mut error_backoff = idle_backoff;
    let mut stats = Stats::default();
    loop {
        let output = tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            out = client
                .receive_message()
                .queue_url(&config.queue_url)
                .wait_time_seconds(config.wait_time_seconds)
                .max_number_of_messages(config.max_messages)
                .set_visibility_timeout(options.visibility_timeout_seconds)
                .send() => out,
        };
        match output {
            Ok(out) => {
                error_backoff.reset();
                let messages = out.messages.unwrap_or_default();
                if messages.is_empty() {
                    stats.empty_polls += 1;
                    let delay = jittered(idle_backoff.on_empty(), config.jitter);
                    if !sleep_or_shutdown(delay, &shutdown).await {
                        break;
                    }
                } else {
                    idle_backoff.on_message();
                    for message in messages {
                        if shutdown.is_cancelled() {
                            break;
                        }
                        stats.received += 1;
                        let receipt_handle =
                            message.receipt_handle.clone().filter(|h| !h.is_empty());
                        match handler(message).await {
                            Ok(()) => match receipt_handle {
                                Some(handle) => {
                                    match client
                                        .delete_message()
                                        .queue_url(&config.queue_url)
                                        .receipt_handle(handle)
                                        .send()
                                        .await
                                    {
                                        Ok(_) => stats.deleted += 1,
                                        Err(e) => {
                                            stats.failed += 1;
                                            config.report(Error::Delete(Box::new(e)));
                                        }
                                    }
                                }
                                None => {
                                    stats.failed += 1;
                                    config.report(Error::Delete(Box::new(std::io::Error::new(
                                        std::io::ErrorKind::InvalidData,
                                        "message had no receipt handle",
                                    ))));
                                }
                            },
                            Err(e) => {
                                stats.failed += 1;
                                config.report(Error::Handler(e));
                            }
                        }
                    }
                }
            }
            Err(e) => {
                stats.receive_errors += 1;
                config.report(Error::Receive(Box::new(e)));
                let delay = jittered(error_backoff.on_empty(), config.jitter);
                if !sleep_or_shutdown(delay, &shutdown).await {
                    break;
                }
            }
        }
    }
    stats
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn config_defaults() {
        let config = Config::new("https://example.com/queue");
        assert_eq!(config.min_interval, Duration::from_secs(1));
        assert_eq!(config.max_interval, Duration::from_secs(300));
        assert_eq!(config.multiplier, 2.0);
        assert_eq!(config.wait_time_seconds, 20);
        assert_eq!(config.max_messages, 10);
        assert!(config.jitter);
    }

    #[test]
    fn jitter_stays_within_half_to_full() {
        for delay in [
            Duration::from_nanos(1),
            Duration::from_nanos(3),
            Duration::from_secs(100),
            Duration::MAX,
        ] {
            for _ in 0..100 {
                let got = jittered(delay, true);
                assert!(got.as_nanos() >= delay.as_nanos().div_ceil(2));
                assert!(got <= delay);
            }
            assert_eq!(jittered(delay, false), delay);
        }
    }

    #[tokio::test]
    async fn run_deletes_only_accepted_messages() {
        use std::sync::Mutex;

        use aws_sdk_sqs::operation::delete_message::DeleteMessageOutput;
        use aws_sdk_sqs::operation::receive_message::ReceiveMessageOutput;
        use aws_smithy_mocks::{mock, mock_client, RuleMode};

        let receive_messages = mock!(Client::receive_message).then_output(|| {
            ReceiveMessageOutput::builder()
                .messages(
                    Message::builder()
                        .message_id("m-1")
                        .receipt_handle("r-1")
                        .body("accept")
                        .build(),
                )
                .messages(
                    Message::builder()
                        .message_id("m-2")
                        .receipt_handle("r-2")
                        .body("reject")
                        .build(),
                )
                .build()
        });
        let delete_r1 = mock!(Client::delete_message)
            .match_requests(|req| req.receipt_handle() == Some("r-1"))
            .then_output(|| DeleteMessageOutput::builder().build());

        let client = mock_client!(
            aws_sdk_sqs,
            RuleMode::Sequential,
            &[&receive_messages, &delete_r1]
        );

        let shutdown = CancellationToken::new();
        let errors = Arc::new(Mutex::new(Vec::new()));
        let errors_ref = Arc::clone(&errors);

        let mut config = Config::new("https://example.com/queue");
        config.min_interval = Duration::from_millis(1);
        config.max_interval = Duration::from_millis(10);
        config.jitter = false;
        config.on_error = Some(Arc::new(move |err| {
            errors_ref.lock().unwrap().push(err.to_string());
        }));

        let cancel = shutdown.clone();
        let stats = run(
            config,
            client,
            move |msg| {
                let cancel = cancel.clone();
                async move {
                    if msg.body.as_deref() == Some("accept") {
                        Ok(())
                    } else {
                        cancel.cancel();
                        Err(std::io::Error::other("rejected").into())
                    }
                }
            },
            shutdown,
        )
        .await;

        assert_eq!(delete_r1.num_calls(), 1);
        assert_eq!(
            stats,
            Stats {
                received: 2,
                deleted: 1,
                failed: 1,
                empty_polls: 0,
                receive_errors: 0,
            }
        );
        let reported = errors.lock().unwrap();
        assert_eq!(reported.len(), 1);
        assert!(
            reported[0].starts_with("handler failed:"),
            "{}",
            reported[0]
        );
    }

    #[tokio::test]
    async fn run_counts_receive_errors() {
        use std::sync::Mutex;

        use aws_sdk_sqs::operation::receive_message::ReceiveMessageError;
        use aws_sdk_sqs::types::error::QueueDoesNotExist;
        use aws_smithy_mocks::{mock, mock_client, RuleMode};

        let receive_err = mock!(Client::receive_message).then_error(|| {
            ReceiveMessageError::QueueDoesNotExist(QueueDoesNotExist::builder().build())
        });

        let client = mock_client!(aws_sdk_sqs, RuleMode::Sequential, &[&receive_err]);

        let shutdown = CancellationToken::new();
        let errors = Arc::new(Mutex::new(Vec::new()));
        let errors_ref = Arc::clone(&errors);
        let cancel = shutdown.clone();

        let mut config = Config::new("https://example.com/queue");
        config.min_interval = Duration::from_secs(60);
        config.max_interval = Duration::from_secs(300);
        config.jitter = false;
        config.on_error = Some(Arc::new(move |err| {
            errors_ref.lock().unwrap().push(err.to_string());
            cancel.cancel();
        }));

        let stats = run(config, client, |_| async { Ok(()) }, shutdown).await;

        assert_eq!(receive_err.num_calls(), 1);
        assert_eq!(
            stats,
            Stats {
                received: 0,
                deleted: 0,
                failed: 0,
                empty_polls: 0,
                receive_errors: 1,
            }
        );
        let reported = errors.lock().unwrap();
        assert_eq!(reported.len(), 1);
        assert!(
            reported[0].starts_with("receive failed:"),
            "{}",
            reported[0]
        );
    }

    #[tokio::test]
    async fn run_counts_empty_polls_and_missing_receipt_handle() {
        use std::sync::Mutex;

        use aws_sdk_sqs::operation::receive_message::ReceiveMessageOutput;
        use aws_smithy_mocks::{mock, mock_client, RuleMode};

        let empty_receive =
            mock!(Client::receive_message).then_output(|| ReceiveMessageOutput::builder().build());
        let missing_handle = mock!(Client::receive_message).then_output(|| {
            ReceiveMessageOutput::builder()
                .messages(
                    Message::builder()
                        .message_id("m-no-handle")
                        .body("hi")
                        .build(),
                )
                .build()
        });

        let client = mock_client!(
            aws_sdk_sqs,
            RuleMode::Sequential,
            &[&empty_receive, &missing_handle]
        );

        let shutdown = CancellationToken::new();
        let errors = Arc::new(Mutex::new(Vec::new()));
        let errors_ref = Arc::clone(&errors);
        let cancel = shutdown.clone();

        let mut config = Config::new("https://example.com/queue");
        config.min_interval = Duration::from_millis(1);
        config.max_interval = Duration::from_millis(10);
        config.jitter = false;
        config.on_error = Some(Arc::new(move |err| {
            errors_ref.lock().unwrap().push(err.to_string());
            cancel.cancel();
        }));

        let stats = run(config, client, |_| async { Ok(()) }, shutdown).await;

        assert_eq!(
            stats,
            Stats {
                received: 1,
                deleted: 0,
                failed: 1,
                empty_polls: 1,
                receive_errors: 0,
            }
        );
        let reported = errors.lock().unwrap();
        assert_eq!(reported.len(), 1);
        assert!(reported[0].contains("no receipt handle"), "{}", reported[0]);
    }
}
