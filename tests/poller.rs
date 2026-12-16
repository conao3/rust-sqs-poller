use std::sync::{Arc, Mutex};
use std::time::Duration;

use aws_sdk_sqs::operation::delete_message::{DeleteMessageError, DeleteMessageOutput};
use aws_sdk_sqs::operation::receive_message::{ReceiveMessageError, ReceiveMessageOutput};
use aws_sdk_sqs::types::error::{QueueDoesNotExist, ReceiptHandleIsInvalid};
use aws_sdk_sqs::Client;
use aws_smithy_mocks::{mock, mock_client, RuleMode};
use sqs_poller::{run, run_with_options, Config, ConfigError, Error, Message, RunOptions, Stats};
use tokio::time::{timeout, Instant};
use tokio_util::sync::CancellationToken;

const QUEUE: &str = "https://example.invalid/queue";

fn message(id: &str) -> Message {
    Message::builder().message_id(id).receipt_handle(id).build()
}

#[test]
fn validation_rejects_invalid_values_and_accepts_service_bounds() {
    assert_eq!(Config::new(" ").validate(), Err(ConfigError::EmptyQueueUrl));
    let mut config = Config::new(QUEUE);
    config.min_interval = Duration::ZERO;
    assert_eq!(config.validate(), Err(ConfigError::ZeroMinInterval));
    config.min_interval = Duration::from_secs(2);
    config.max_interval = Duration::from_secs(1);
    assert_eq!(config.validate(), Err(ConfigError::InvalidMaxInterval));
    config.max_interval = config.min_interval;
    for invalid in [0.5, f64::NAN, f64::INFINITY] {
        config.multiplier = invalid;
        assert_eq!(config.validate(), Err(ConfigError::InvalidMultiplier));
    }
    config.multiplier = 1.0;
    for invalid in [-1, 21] {
        config.wait_time_seconds = invalid;
        assert_eq!(config.validate(), Err(ConfigError::InvalidWaitTime));
    }
    config.wait_time_seconds = 0;
    for invalid in [0, 11] {
        config.max_messages = invalid;
        assert_eq!(config.validate(), Err(ConfigError::InvalidMaxMessages));
    }
    config.max_messages = 1;
    assert_eq!(config.validate(), Ok(()));
    config.max_messages = 10;
    config.wait_time_seconds = 20;
    assert_eq!(config.validate(), Ok(()));
    for seconds in [0, 43_200] {
        assert_eq!(
            RunOptions::new()
                .with_visibility_timeout_seconds(seconds)
                .validate(),
            Ok(())
        );
    }
    for seconds in [-1, 43_201] {
        assert_eq!(
            RunOptions::new()
                .with_visibility_timeout_seconds(seconds)
                .validate(),
            Err(ConfigError::InvalidVisibilityTimeout),
        );
    }
}

#[tokio::test(start_paused = true)]
async fn invalid_options_and_precancelled_polls_do_not_send_requests() {
    let receive =
        mock!(Client::receive_message).then_output(|| panic!("the poller must not receive"));
    let client = mock_client!(aws_sdk_sqs, &[&receive]);
    let shutdown = CancellationToken::new();

    let mut config = Config::new(QUEUE);
    config.max_messages = 11;
    assert_eq!(
        run_with_options(
            config,
            RunOptions::new(),
            client.clone(),
            |_| async { Ok(()) },
            shutdown.clone()
        )
        .await,
        Err(ConfigError::InvalidMaxMessages),
    );
    let config = Config::new(QUEUE);
    let options = RunOptions::new().with_visibility_timeout_seconds(-1);
    assert_eq!(
        run_with_options(
            config.clone(),
            options,
            client.clone(),
            |_| async { Ok(()) },
            shutdown.clone()
        )
        .await,
        Err(ConfigError::InvalidVisibilityTimeout),
    );
    shutdown.cancel();
    assert_eq!(
        run(config, client, |_| async { Ok(()) }, shutdown).await,
        Stats::default()
    );
    assert_eq!(receive.num_calls(), 0);
}

#[tokio::test(start_paused = true)]
async fn cancellation_finishes_active_handler_and_delete_but_not_the_rest_of_batch() {
    let receive = mock!(Client::receive_message)
        .match_requests(|request| {
            request.queue_url() == Some(QUEUE)
                && request.visibility_timeout() == Some(90)
                && request.wait_time_seconds() == Some(20)
                && request.max_number_of_messages() == Some(10)
        })
        .then_output(|| {
            ReceiveMessageOutput::builder()
                .messages(message("first"))
                .messages(message("second"))
                .build()
        });
    let delete = mock!(Client::delete_message)
        .match_requests(|request| {
            request.queue_url() == Some(QUEUE) && request.receipt_handle() == Some("first")
        })
        .then_output(|| DeleteMessageOutput::builder().build());
    let client = mock_client!(aws_sdk_sqs, &[&receive, &delete]);
    let shutdown = CancellationToken::new();
    let trigger = shutdown.clone();
    let stats = timeout(
        Duration::from_secs(10),
        run_with_options(
            Config::new(QUEUE),
            RunOptions::new().with_visibility_timeout_seconds(90),
            client,
            move |msg| {
                assert_eq!(msg.message_id(), Some("first"));
                let trigger = trigger.clone();
                async move {
                    trigger.cancel();
                    tokio::task::yield_now().await;
                    Ok(())
                }
            },
            shutdown,
        ),
    )
    .await
    .unwrap()
    .unwrap();

    assert_eq!(
        stats,
        Stats {
            received: 1,
            deleted: 1,
            ..Stats::default()
        }
    );
    assert_eq!(receive.num_calls(), 1);
    assert_eq!(delete.num_calls(), 1);
}

#[tokio::test(start_paused = true)]
async fn delete_error_is_reported_and_does_not_retry_the_handler() {
    let receive = mock!(Client::receive_message).then_output(|| {
        ReceiveMessageOutput::builder()
            .messages(message("receipt"))
            .build()
    });
    let delete = mock!(Client::delete_message)
        .match_requests(|request| request.receipt_handle() == Some("receipt"))
        .then_error(|| {
            DeleteMessageError::ReceiptHandleIsInvalid(ReceiptHandleIsInvalid::builder().build())
        });
    let client = mock_client!(aws_sdk_sqs, &[&receive, &delete]);
    let shutdown = CancellationToken::new();
    let trigger = shutdown.clone();
    let mut config = Config::new(QUEUE);
    config.on_error = Some(Arc::new(move |error| {
        assert!(matches!(error, Error::Delete(_)));
        assert!(std::error::Error::source(&error).is_some());
        trigger.cancel();
    }));
    let stats = timeout(
        Duration::from_secs(10),
        run(config, client, |_| async { Ok(()) }, shutdown),
    )
    .await
    .unwrap();
    assert_eq!(
        stats,
        Stats {
            received: 1,
            failed: 1,
            ..Stats::default()
        }
    );
    assert_eq!(receive.num_calls(), 1);
    assert_eq!(delete.num_calls(), 1);
}

#[tokio::test(start_paused = true)]
async fn empty_and_error_backoffs_grow_and_reset_independently() {
    let start = Instant::now();
    let times = Arc::new(Mutex::new(Vec::new()));
    let record = {
        let times = Arc::clone(&times);
        move || times.lock().unwrap().push(start.elapsed().as_secs())
    };
    let empty = || {
        let record = record.clone();
        mock!(Client::receive_message)
            .match_requests(|request| request.visibility_timeout().is_none())
            .then_output(move || {
                record();
                ReceiveMessageOutput::builder().build()
            })
    };
    let error = || {
        let record = record.clone();
        mock!(Client::receive_message).then_error(move || {
            record();
            ReceiveMessageError::QueueDoesNotExist(QueueDoesNotExist::builder().build())
        })
    };
    let record_message = record.clone();
    let active = mock!(Client::receive_message).then_output(move || {
        record_message();
        ReceiveMessageOutput::builder()
            .messages(message("receipt"))
            .build()
    });
    let delete =
        mock!(Client::delete_message).then_output(|| DeleteMessageOutput::builder().build());
    let shutdown = CancellationToken::new();
    let trigger = shutdown.clone();
    tokio::spawn(async move {
        tokio::time::sleep_until(start + Duration::from_secs(13)).await;
        trigger.cancel();
    });
    let client = mock_client!(
        aws_sdk_sqs,
        RuleMode::Sequential,
        &[
            &empty(),
            &empty(),
            &error(),
            &error(),
            &empty(),
            &error(),
            &active,
            &delete,
            &empty(),
            &empty()
        ]
    );
    let mut config = Config::new(QUEUE);
    config.jitter = false;
    let stats = timeout(
        Duration::from_secs(30),
        run(config, client, |_| async { Ok(()) }, shutdown),
    )
    .await
    .unwrap();

    assert_eq!(*times.lock().unwrap(), [0, 1, 3, 4, 6, 10, 11, 11, 12]);
    assert_eq!(
        stats,
        Stats {
            received: 1,
            deleted: 1,
            empty_polls: 5,
            receive_errors: 3,
            ..Stats::default()
        }
    );
}

#[tokio::test(start_paused = true)]
async fn cancellation_interrupts_an_idle_backoff_sleep() {
    let receive =
        mock!(Client::receive_message).then_output(|| ReceiveMessageOutput::builder().build());
    let client = mock_client!(aws_sdk_sqs, &[&receive]);
    let shutdown = CancellationToken::new();
    let trigger = shutdown.clone();
    let mut config = Config::new(QUEUE);
    config.min_interval = Duration::from_secs(60);
    config.jitter = false;
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(1)).await;
        trigger.cancel();
    });
    let start = Instant::now();
    let stats = run(config, client, |_| async { Ok(()) }, shutdown).await;
    assert_eq!(start.elapsed(), Duration::from_secs(1));
    assert_eq!(
        stats,
        Stats {
            empty_polls: 1,
            ..Stats::default()
        }
    );
    assert_eq!(receive.num_calls(), 1);
}
