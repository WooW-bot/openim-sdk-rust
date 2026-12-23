# openim-sdk-rust

[English](./README.md)

OpenIM 的 Rust SDK：WS（`pb` 默认 / `js`）+ HTTP + SQLite + Flutter FFI。

| Crate | 职责 |
| :--- | :--- |
| `openim-protocol` | 编译 `../protocol` 生成 Protobuf 类型 |
| `openim-core` | WS 长连接、HTTP 客户端、SQLite（`user_version = 1`）、消息元素 |
| `openim-ffi` | `flutter_rust_bridge` 绑定层（`dev-auth` 默认关闭） |

## 最小示例（`openim-core`）

```rust
let db = Arc::new(LocalDb::open("openim.db")?);
let http = OpenimHttpClient::new("http://127.0.0.1:10002", Some(token.clone()))?;
let client = ws::connect_with_http("ws://127.0.0.1:10001", "u1", &token, Platform::Ios, db, Some(http)).await?;
let mut events = client.subscribe();
```

## 常用命令

```bash
cargo test --lib --workspace
cargo check --tests --features dev-auth -p openim-core
cargo clippy --lib --workspace
```

## 关键 ID

| 字段 | 作用域 | 格式 |
| :--- | :--- | :--- |
| `client_msg_id` | 消息去重 / 幂等 | 32 位 MD5 hex（`now_ms + send_id + seq + 16B rand`） |
| `operationID` | 链路追踪 | `{prefix}_{unix_ms}_{seq}_{rand16}` |
| `msgIncr` | 单条 WS 请求-回包配对 | `rust_{unix_ms}_{seq}` |

## 硬约束

- **HTTP `*wrapperspb.*` 字段**：服务端用 Go `json.Unmarshal`，必须用 `http::pb_wrapper(v)` 发 `{"value": v}`。
- **Go `nil` 切片**：反序列化数组字段用 `Option<Vec<T>>` 或 `http::null_vec`，别只写 `#[serde(default)]`。
- **WS 常量**：新增 `reqIdentifier` / 错误码统一放 `ws/constants.rs`。
- **日志**：统一 `log::*`，禁用 `println!` / `eprintln!`。
- **生成代码**：改 `../protocol/*.proto`，不要手改 `frb_generated.rs` 或生成的 proto Rust 文件。
- **代理**：跟随系统环境，不调用 `.no_proxy()`。
