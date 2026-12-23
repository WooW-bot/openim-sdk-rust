# openim-sdk-rust

[中文](./README.zh-CN.md)

Rust SDK for OpenIM: WebSocket (`pb` default / `js`), HTTP API, SQLite cache, and Flutter FFI.

| Crate | Purpose |
| :--- | :--- |
| `openim-protocol` | Compiles `../protocol` into Rust Protobuf types |
| `openim-core` | WS client, HTTP client, SQLite (`user_version = 1`), message elements |
| `openim-ffi` | `flutter_rust_bridge` bindings (`dev-auth` disabled by default) |

## Quick Start (`openim-core`)

```rust
let db = Arc::new(LocalDb::open("openim.db")?);
let http = OpenimHttpClient::new("http://127.0.0.1:10002", Some(token.clone()))?;
let client = ws::connect_with_http("ws://127.0.0.1:10001", "u1", &token, Platform::Ios, db, Some(http)).await?;
let mut events = client.subscribe();
```

## Commands

```bash
cargo test --lib --workspace
cargo check --tests --features dev-auth -p openim-core
cargo clippy --lib --workspace
```

## Key IDs

| Field | Scope | Format |
| :--- | :--- | :--- |
| `client_msg_id` | Message deduplication / idempotency | 32-char MD5 hex (`now_ms + send_id + seq + 16B rand`) |
| `operationID` | Request tracing | `{prefix}_{unix_ms}_{seq}_{rand16}` |
| `msgIncr` | Single WS request-response pairing | `rust_{unix_ms}_{seq}` |

## Hard Rules

- **HTTP `*wrapperspb.*` fields**: server uses Go `json.Unmarshal`; always use `http::pb_wrapper(v)` (`{"value": v}`).
- **Go `nil` slices**: deserialize array fields with `Option<Vec<T>>` or `http::null_vec`, not bare `#[serde(default)]`.
- **WS constants**: add `reqIdentifier` / error codes in `ws/constants.rs`.
- **Logging**: use `log::*`, never `println!` / `eprintln!`.
- **Generated code**: edit `../protocol/*.proto`; never hand-edit `frb_generated.rs` or generated proto Rust files.
- **Proxy**: follow system environment; do not call `.no_proxy()`.
