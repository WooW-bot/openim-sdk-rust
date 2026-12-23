# openim-sdk-rust

OpenIM 的 Rust 核心 SDK，支持 WebSocket `pb`（默认）/ `js` 双协议外层信封、本地 SQLite 缓存与 Flutter（`flutter_rust_bridge`）集成。

> **API 请求与响应数据结构完整参考**：
> - Swagger 风格交互式文档（推荐，直接用浏览器打开）：[docs/api.html](./docs/api.html)
> - Markdown 版：[docs/protocol.md](./docs/protocol.md)

## 目录结构

- `crates/openim-protocol`：基于 `../protocol` 的 `.proto` 生成的 Rust Protobuf 定义（含 `WsReq` / `WsResp`）。
- `crates/openim-core`：核心 SDK
  - `src/ws/`：WebSocket 长连接与业务收发
    - `mod.rs`：公开类型（`SdkEvent`、`OfflinePushParam`、`WsClient`）、`connect*` 入口、控制/在线状态/历史同步方法
    - `connection.rs`：连接/重连/心跳循环、优雅关闭、`build_ws_url`
    - `send.rs`：`next_client_msg_id` 与全部消息发送方法
    - `dispatch.rs`：下行帧解包、错误码/踢线拦截与按 `reqIdentifier` 分发
    - `constants.rs`：`reqIdentifier` 与 Token 错误码常量
    - `envelope.rs`：`SdkType::Pb` / `SdkType::Js` 外层信封编解码
    - `notification.rs`：通知消息处理与事件派发
    - `sync.rs`：全量/增量缓存同步与会话更新
  - `src/http.rs`：`OpenimHttpClient`、`ApiResp<T>`、`next_operation_id` 与全部 HTTP API
  - `src/db/`：本地 SQLite 持久化
  - `src/message/`：消息元素结构体与 `content_type` 常量
  - `src/types.rs`：`Platform`、`LoginStatus` 等跨模块基础类型
  - `src/auth.rs`：仅用于本地开发/测试的鉴权辅助（受 `dev-auth` feature 控制）
- `crates/openim-ffi`：供 `open-im-sdk-flutter` 调用的 FFI 封装层。

## 协议与 ID 速查

| 字段 | 作用域 | 格式 |
| :--- | :--- | :--- |
| `client_msg_id` | 消息业务唯一键（入库/去重/幂等） | 32 位小写 MD5 hex（`now_ms + send_id + seq + 16B CSPRNG`） |
| `operationID` | 跨服务链路追踪（Trace ID） | `{prefix}_{unix_ms}_{seq}_{rand16}`（8B CSPRNG） |
| `msgIncr` | 单条 WS 连接内请求-回包配对 | `rust_{unix_ms}_{seq}`（进程内 `AtomicU64`） |

完整的 WebSocket 握手参数、双协议外层信封、`reqIdentifier` 映射表、HTTP 通用请求头/`ApiResp<T>` 响应体及全部 HTTP 接口清单见 [docs/protocol.md](./docs/protocol.md)。

## 构建与测试

```bash
# 单元测试（workspace）
cargo test --lib --workspace

# 编译含 dev-auth 的集成测试
cargo check --tests --features dev-auth -p openim-core

# 静态检查
cargo clippy --lib -p openim-core
```

### Feature Flags

- `dev-auth`：仅在本地开发或集成测试时启用 `openim_core::auth`（`get_user_token`）；生产构建默认不启用。

## 规范约定

- 新增日志统一使用 `log::*`，不要使用 `println!` / `eprintln!`。
- 协议结构体变更请修改 `../protocol` 的 `.proto` 后重新生成，不要手改生成代码。
- 新增 WS 请求/响应指令码请统一定义在 `crates/openim-core/src/ws/constants.rs`。
- 代理设置默认跟随系统环境，不调用 `.no_proxy()`。

