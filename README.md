<p align="center"><img src="docs/assets/banner.png" alt="sqs-poller: an SQS poller that backs off exponentially while the queue is empty, and resets the moment a message arrives" width="880"></p>
<p align="center"><strong>Exponential backoff for idle SQS queues</strong></p>
<p align="center"><a href="https://crates.io/crates/sqs-poller"><img src="https://img.shields.io/crates/v/sqs-poller" alt="Latest release on crates.io"></a> <a href="https://github.com/conao3/rust-sqs-poller/actions/workflows/ci.yml"><img src="https://github.com/conao3/rust-sqs-poller/actions/workflows/ci.yml/badge.svg?branch=master" alt="CI"></a> <a href="LICENSE"><img src="https://img.shields.io/github/license/conao3/rust-sqs-poller" alt="License: Apache-2.0"></a> <a href="https://github.com/conao3/rust-sqs-poller/stargazers"><img src="https://img.shields.io/github/stars/conao3/rust-sqs-poller?style=flat" alt="GitHub stars"></a></p>
<p align="center"><a href="#quick-start">Quick start</a> | <a href="#before-and-after">Before and after</a> | <a href="#options">Options</a> | <a href="#license">License</a></p>
<h1>sqs-poller</h1>

Continuous Amazon SQS long polling makes roughly 4,320 empty `ReceiveMessage` calls per day for every idle consumer. `sqs-poller` backs off exponentially while the queue is empty, cutting idle requests to roughly 350 receives per day at default settings (about 92% fewer empty calls), and resets immediately when a message arrives. Each message is dispatched to an HTTP endpoint or a local command and deleted only after successful handling.

## Quick start

`sqs-poller` 0.2.0 is available on crates.io (requires Rust 1.94.1+).

```bash
cargo install sqs-poller
```

### Forward messages to an HTTP endpoint

```bash
sqs-poller \
  --queue-url https://sqs.ap-northeast-1.amazonaws.com/123456789012/jobs \
  --endpoint http://127.0.0.1:8080/webhook
```

`sqs-poller` sends the message body as an HTTP `POST` with the `x-sqs-message-id` header and deletes the message from SQS on any `2xx` status code.

### Forward messages to a shell command

```bash
sqs-poller \
  --queue-url https://sqs.ap-northeast-1.amazonaws.com/123456789012/jobs \
  --command ./handle-job.sh
```

`sqs-poller` writes the message body to `stdin`, sets `$SQS_MESSAGE_ID` in the process environment, and deletes the message from SQS when the command exits with status `0`.

## Before and after

| Metric (single idle consumer) | Standard 20s SQS long polling | `sqs-poller` (defaults) |
| --- | --- | --- |
| Empty `ReceiveMessage` calls / day | ~4,320 | ~350 (~92% fewer) |
| Behavior while queue is empty | Constant 20s polling loop | Exponential backoff up to `--max-interval` |
| Behavior when a message arrives | Next poll cycle | Resets immediately to `--min-interval` |

## Options

| Flag | Environment variable | Description |
| --- | --- | --- |
| `--queue-url <URL>` | `SQS_POLLER_QUEUE_URL` | Target Amazon SQS queue URL. |
| `--endpoint <URL>` | - | HTTP endpoint receiving message bodies via `POST` with `x-sqs-message-id`; deletes on `2xx`. |
| `--command <cmd...>` | - | Command receiving the message body on `stdin` with `$SQS_MESSAGE_ID`; deletes on exit `0`. |
| `--min-interval` | - | Starting poll interval used after a message arrives. |
| `--max-interval` | - | Maximum poll interval reached during extended idle periods. |

## License

Licensed under the Apache License 2.0. See [LICENSE](LICENSE) for full terms.
