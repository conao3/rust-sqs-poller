<p align="center">
  <img src="docs/assets/banner.png" alt="sqs-poller: an SQS poller that backs off exponentially while the queue is empty, and resets the moment a message arrives" width="880">
</p>

<p align="center"><strong>Exponential backoff for idle SQS queues</strong></p>

<p align="center">
  <a href="https://crates.io/crates/sqs-poller"><img src="https://img.shields.io/crates/v/sqs-poller" alt="Latest release on crates.io"></a>
  <a href="https://github.com/conao3/rust-sqs-poller/actions/workflows/ci.yml"><img src="https://github.com/conao3/rust-sqs-poller/actions/workflows/ci.yml/badge.svg?branch=master" alt="CI"></a>
  <a href="LICENSE"><img src="https://img.shields.io/github/license/conao3/rust-sqs-poller" alt="License: Apache-2.0"></a>
  <a href="Cargo.toml"><img src="https://img.shields.io/badge/rust-1.94.1%2B-orange" alt="Rust 1.94.1+"></a>
  <a href="https://github.com/conao3/rust-sqs-poller/stargazers"><img src="https://img.shields.io/github/stars/conao3/rust-sqs-poller?style=flat" alt="GitHub stars"></a>
</p>

<p align="center">
  <a href="#why">Why</a> |
  <a href="#cli">CLI</a> |
  <a href="#tuning">Tuning</a> |
  <a href="#library">Library</a> |
  <a href="#cost-notes">Cost notes</a> |
  <a href="https://crates.io/crates/sqs-poller">crates.io</a> |
  <a href="https://docs.rs/sqs-poller">docs.rs</a>
</p>

# sqs-poller

An SQS poller that backs off exponentially while the queue is empty, and resets the moment a message arrives.

## Why

Long polling does not make an idle queue cheap. A 20 second long poll still adds up to about 4,320 empty receives a day for one queue and one consumer, and the count grows with each consumer you run. Most SQS consumers either long poll in a tight loop like that, wait a fixed interval, or back off only on errors.

sqs-poller sleeps between polls instead:

1. Poll the queue (long poll, 20 s by default).
2. Got messages: hand them over one at a time, delete each one the handler accepts, and poll again right away.
3. Got nothing: sleep, then double the sleep (1 s, 2 s, 4 s, ...) up to a cap of 300 s, and keep it there while the queue stays empty.
4. A message arrives: the sleep resets to 1 s.

An idle queue costs about 350 receives a day at the defaults instead of 4,320: each cycle is the 20 second long poll plus a jittered sleep of 150 to 300 seconds. With `--no-jitter` it is about 270. A busy queue skips the backoff: a non-empty receive resets it, and the next poll runs at once.

## CLI

```console
$ cargo install sqs-poller
$ sqs-poller --queue-url "$SQS_QUEUE_URL"
```

Each message goes to one sink. A message is deleted only when its sink accepts it:

- **Standard output (default).** Prints one JSON line per message with `messageId`, `body`, and `attributes`. The poller does not request message attributes, so `attributes` is an empty object. Handy for pipes and for draining a queue into a file. If the reading end of the pipe is closed, the poller stops at the next message with exit status 1, and that message stays in the queue.
- **HTTP endpoint.** `sqs-poller --queue-url <url> --endpoint http://127.0.0.1:8080/work` POSTs each message body, with an `x-sqs-message-id` header. A 2xx answer deletes the message; redirects and other responses leave it for redelivery. This is the sqsd shape, without the daemon having to run on Elastic Beanstalk.
- **Command.** `sqs-poller --queue-url <url> --command ./handle.sh` runs the command once per message, with the body on stdin and the message ID in `$SQS_MESSAGE_ID`. Exit status 0 deletes the message. Every argument after `--command` belongs to the command, so put the poller flags before it. On Unix the command runs in its own process group, so Ctrl-C in a terminal stops the poller without interrupting the command.

A message a sink rejects is not deleted. It becomes eligible for redelivery when its visibility timeout expires, subject to the queue's redrive policy. SQS can deliver duplicates, including when the outcome of a delete request is unknown; make handlers safe to run more than once.

AWS credentials and region come from the standard SDK chain (environment, shared config, IAM role, and so on). `--region` and `--profile` override them. Ctrl-C and, on Unix, SIGTERM interrupt any receive or sleep in progress. If a sink is already handling a message, the poller lets it finish and deletes the message if accepted. It does not start other messages from the batch; they become visible again according to the queue's visibility rules. Errors go to stderr with their causes, such as the AWS error code. The poller prints its counters to stderr when the run stops. Shutdown waits for an active sink to return.

### Tuning

| Flag | Default | What it does |
| --- | --- | --- |
| `--min-interval-secs` | 1 | Sleep after the first empty poll, and the reset value |
| `--max-interval-secs` | 300 | Longest sleep between polls |
| `--multiplier` | 2.0 | Growth factor per empty poll |
| `--wait-time-seconds` | 20 | `WaitTimeSeconds` of each receive (0–20 seconds) |
| `--max-messages` | 10 | `MaxNumberOfMessages` of each receive (1–10) |
| `--visibility-timeout-seconds` | queue default | Visibility timeout for each receive (0–43,200 seconds) |
| `--no-jitter` | off | Sleeps are jittered by default (equal jitter), so pollers sharing a queue do not wake up in lockstep |

The queue URL can also come from the `SQS_POLLER_QUEUE_URL` environment variable. The visibility countdown starts for the whole batch at receive time, not separately for each message. For slow handlers, allow time for all sequential handlers and deletes, or use `--max-messages 1`. A visibility timeout of zero allows immediate redelivery. The poller does not extend visibility automatically.

## Library

```rust
use sqs_poller::{run_with_options, Config, RunOptions};
use tokio_util::sync::CancellationToken;

let aws = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
let client = aws_sdk_sqs::Client::new(&aws);
let config = Config::new(queue_url);
let options = RunOptions::new().with_visibility_timeout_seconds(120);
let stats = run_with_options(config, options, client, |message| async move {
    // Return Ok(()) to delete the message, Err to leave it for redelivery.
    process(message.body.as_deref().unwrap_or_default()).await
}, CancellationToken::new()).await?;
```

The handler runs one message at a time, in receive order. Wire the cancellation token to your application's shutdown signal. `run_with_options` validates settings before polling and returns a typed `ConfigError` on invalid bounds; you can also call `Config::validate` without an AWS client. The existing `run` function uses the queue's visibility timeout and returns `Stats` directly.

When the run stops, the counters report messages handed to the handler, deletes, failed messages, empty polls and receive errors. Receive, delete and handler errors go to the optional `Config::on_error` callback. Consecutive receive errors back off using their own sequence with the same settings. Any successful receive resets the error sequence, while only a non-empty receive resets the idle sequence. An error after a long idle period therefore starts with the initial delay rather than the idle cap.

The backoff itself is a small pure type, [`Backoff`](https://docs.rs/sqs-poller/latest/sqs_poller/struct.Backoff.html), if you want the sleep math inside your own receive loop.

## Cost notes

SQS charges per request, and a receive call costs the same whether it returns 0 messages or 10. The backoff cuts the idle cost by about 92% at the defaults, and by about 94% with `--no-jitter`. It does not change what a busy queue costs, and it should not: when messages flow, you want them drained fast.

One trade-off to know about: a message that lands in an idle queue while the poller sleeps waits for the sleep to end before it is picked up. A message that lands during a long poll comes back at once. At the 300 s cap that is up to 5 minutes of pickup latency. Lower `--max-interval-secs` if your queue is latency sensitive and sits idle most of the time.

## Release

```bash
gh workflow run release.yml --ref master -f version_bump=patch
```

The `Release` workflow bumps the version, verifies the crate, pushes the version commit and the `v<version>` tag, publishes the crate to crates.io with trusted publishing, and creates the GitHub Release. Choose `minor` or `major` for a larger bump.

## License

Apache-2.0. See [LICENSE](LICENSE).
