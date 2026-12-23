# OpenIM Rust SDK — API 请求与响应数据结构参考

> 基于 `openim-sdk-rust`（`openim-core`）当前代码整理，覆盖全部 WebSocket 与 HTTP 的请求头、请求体、响应头、响应体结构及接口清单。

---

## 一、通用 ID 生成规则

| 字段 | 作用域 | 当前格式 | 实现位置 |
| :--- | :--- | :--- | :--- |
| `client_msg_id` | 业务唯一键（入库/去重/幂等） | 32 位小写 MD5 hex（`now_ms + send_id + seq + 16B CSPRNG`） | `crates/openim-core/src/ws/send.rs::next_client_msg_id` |
| `operationID` | 跨服务链路追踪（Trace ID） | `{prefix}_{unix_ms}_{seq}_{rand16}`（8B CSPRNG） | `crates/openim-core/src/http.rs::next_operation_id` |
| `msgIncr` | 单条 WS 连接内请求-回包配对 | `rust_{unix_ms}_{seq}`（进程内 `AtomicU64`） | `crates/openim-core/src/ws/mod.rs::send_ws_request` |

---

## 二、WebSocket 协议

### 2.1 握手阶段（HTTP Upgrade）

- **请求方法**：`GET`（`tokio_tungstenite::connect_async`）
- **URL 格式**：`ws://<host>:<port>/?v=<URL_SAFE_NO_PAD Base64(JSON)>`
  - 代码保证端口与 `?v=` 之间包含根路径 `/`，避免 HTTP 400。
- **握手参数 `WsConnArgs`（编码进 `?v=`）**：

```json
{
  "userID": "string",
  "token": "string",
  "platformID": 1,
  "operationID": "ws_init_<userID>_<ms>_<seq>_<rand16>",
  "sdkType": "pb" // 或 "js"
}
```

- **请求头**：无自定义业务头，仅标准 WebSocket Upgrade 握手头（由 `tokio-tungstenite` 自动生成）。
- **响应头 / 状态**：标准 `101 Switching Protocols`，代码打印 `resp.status()` 与握手耗时 `cost={}ms`；不读取自定义响应头。
- **超时**：`WS_CONNECT_TIMEOUT = 10s`。

---

### 2.2 控制帧（心跳与关闭）

| 方向 | Opcode | 载荷 | 说明 |
| :--- | :--- | :--- | :--- |
| 客户端 → 服务端 | `Ping` | 空 | 每 `WS_PING_INTERVAL = 20s` 发送一次 |
| 服务端 → 客户端 | `Pong` | 空 | 刷新 `last_recv`；超过 `WS_PONG_TIMEOUT = 45s` 无任何收包判定假死并断开重连 |
| 双向 | `Close` | 可选 CloseFrame | 主动关闭调用 `close_ws_gracefully`（`WS_CLOSE_TIMEOUT = 2s`）；收到 `Close` 直接返回 `Disconnected("server closed")` |

---

### 2.3 业务帧外层信封（双协议）

所有业务帧均使用 WebSocket **Binary** opcode，**没有额外帧头**。

#### 模式 A：`SdkType::Pb`（默认，`sdkType = "pb"`）

定义来源：`../protocol/sdkws/sdkws.proto`

**请求体 `WsReq`（Protobuf 二进制）**

```protobuf
message WsReq {
  int32  reqIdentifier = 1;
  string token         = 2;
  string sendID        = 3;
  string operationID   = 4;
  string msgIncr       = 5;
  bytes  data          = 6; // 内层 Protobuf 原始字节（无 Base64）
}
```

**响应体 `WsResp`（Protobuf 二进制）**

```protobuf
message WsResp {
  int32  reqIdentifier = 1;
  string msgIncr       = 2;
  string operationID   = 3;
  int32  errCode       = 4;
  string errMsg        = 5;
  bytes  data          = 6; // 内层 Protobuf 原始字节（无 Base64）
}
```

#### 模式 B：`SdkType::Js`（兼容，`sdkType = "js"`）

定义来源：`crates/openim-core/src/ws/envelope.rs`

**请求体 `GeneralWsReq`（JSON UTF-8 字节）**

```json
{
  "reqIdentifier": 1003,
  "token": "string",
  "sendID": "string",
  "operationID": "ws_<userID>_<ms>_<seq>_<rand16>",
  "msgIncr": "rust_<ms>_<seq>",
  "data": "<Standard Base64(内层 Protobuf 字节)>"
}
```

**响应体 `GeneralWsResp`（JSON UTF-8 字节）**

> 字符串字段均使用 `null_to_empty_string` 兼容服务端返回 `null`。

```json
{
  "reqIdentifier": 1003,
  "errCode": 0,
  "errMsg": "",
  "msgIncr": "rust_<ms>_<seq>",
  "operationID": "string",
  "data": "<Standard Base64(内层 Protobuf 字节)>"
}
```

---

### 2.4 内层 `reqIdentifier` 与 Protobuf 载荷对照表

定义来源：`crates/openim-core/src/ws/constants.rs`、`ws/dispatch.rs`、`ws/mod.rs`、`ws/send.rs`

| 常量名 | 值 | 方向 | 请求 `data`（Protobuf） | 响应/推送 `data`（Protobuf） |
| :--- | :---: | :---: | :--- | :--- |
| `REQ_GET_NEWEST_SEQ` | `1001` | C → S → C | `GetMaxSeqReq` | `GetMaxSeqResp` |
| `REQ_PULL_MSG_BY_SEQ_LIST` | `1002` | C → S → C | `PullMessageBySeqsReq` | `PullMessageBySeqsResp` |
| `REQ_SEND_MSG` | `1003` | C → S → C | `MsgData` | `UserSendMsgResp` |
| `REQ_PUSH_MSG` | `2001` | S → C | — | `PushMessages` |
| `REQ_KICK_ONLINE_MSG` | `2002` | S → C | — | 可为空（提前拦截，触发 `SdkEvent::KickedOffline` 并停循环） |
| `REQ_SET_BACKGROUND_STATUS` | `2004` | C → S → C | `SetAppBackgroundStatusReq` | 忽略载荷 |
| `REQ_SUB_USER_ONLINE_STATUS` | `2005` | C ↔ S | `SubUserOnlineStatus` | `SubUserOnlineStatusTips`（推送） |

### 2.5 下行分发顺序与错误码

1. 外层解包 `decode_ws_resp`（失败仅记 warning，不断开连接）。
2. 先匹配 `pending[resp.msg_incr]`，命中则原样交还给请求方（含 `err_code != 0` 的回包）。
3. 若 `err_code != 0`：落在 `ERR_CODE_TOKEN_EXPIRED_RANGE`（`1501..=1506`）时发送 `SdkEvent::UserTokenExpired` 并终止后台循环。
4. 若 `req_identifier == 2002`（`REQ_KICK_ONLINE_MSG`）：发送 `SdkEvent::KickedOffline` 并终止后台循环。
5. 若 `data` 为空则直接返回。
6. 按 `req_identifier` 解码并分发（`1003` / `2001` / `2005`）。

---

## 三、HTTP 协议

### 3.1 通用请求头与响应头

**普通业务 API（`OpenimHttpClient::post` / `post_empty`）**

- **请求方法**：`POST`
- **请求头**：
  - `Content-Type: application/json`（由 `reqwest::RequestBuilder::json(...)` 自动设置）
  - `operationID: http_<unix_ms>_<seq>_<rand16>`（`auth.rs` 中为 `auth_admin_*` / `auth_user_*`）
  - `token: <userToken>`（`OpenimHttpClient` 持有 token 时携带；`/auth/get_admin_token` 不带，`get_user_token` 带 `admin_token`）
- **响应头**：代码不依赖自定义响应头，直接按 JSON 反序列化响应体。

**对象存储直传（`OpenimHttpClient::upload_file` 中的 `PUT`）**

- **请求方法**：`PUT`
- **URL & Query**：预签名接口返回的 `sign.url` / `part.url`，以及 `sign.query` + `part.query` 透传。
- **请求头**：透传预签名接口返回的 `sign.header` + `part.header`。
- **请求体**：文件原始二进制字节。
- **响应**：仅检查 HTTP 状态码 `put_resp.status().is_success()`，不解析响应体。

---

### 3.2 通用响应体 `ApiResp<T>`

定义来源：`crates/openim-core/src/http.rs`

```json
{
  "errCode": 0,
  "errMsg": "",
  "errDlt": "",
  "data": { /* 具体业务结构 T，可为 null */ }
}
```

- `ensure_ok(context)` 校验 `errCode == 0`；否则将 `code`、`msg`、`dlt`（非空时）一并拼入错误消息返回。
- `post<Req, Resp>` 要求 `data` 非空，否则报错 `missing data field`。
- `post_empty<Req>` 仅校验 `errCode == 0`，忽略 `data`。

---

### 3.3 全量 HTTP 接口清单

#### Auth（仅 `#[cfg(any(test, feature = "dev-auth"))]`，`crates/openim-core/src/auth.rs`）

| 路径 | Method | Token 头 | 请求体关键字段 | 响应 `data` |
| :--- | :---: | :---: | :--- | :--- |
| `/auth/get_admin_token` | `POST` | 无 | `secret`, `userID` | `{ token }` |
| `/auth/get_user_token` | `POST` | `admin_token` | `userID`, `platformID` | `{ token }` |

#### Object（`crates/openim-core/src/http.rs`）

| 路径 | Method | 响应处理 | 用途 |
| :--- | :---: | :---: | :--- |
| `/object/initiate_multipart_upload` | `POST` | `InitResp`（命中秒传时直接含 `url`） | 初始化分片上传并获取预签名 |
| `<presigned url>` | `PUT` | 仅检查 2xx 状态码 | 直传对象二进制字节 |
| `/object/complete_multipart_upload` | `POST` | `CompleteResp`（含最终 `url`） | 完成分片上传 |

#### User

| 路径 | Method | 响应处理 | 用途 |
| :--- | :---: | :---: | :--- |
| `/user/get_users_info` | `POST` | `Vec<UserProfile>` | 批量查询用户信息 |
| `/user/update_user_info_ex` | `POST` | `post_empty` | 更新个人信息 |
| `/user/get_user_client_config` | `POST` | 客户端配置 JSON | 获取用户客户端配置 |

#### Conversation

| 路径 | Method | 响应处理 | 用途 |
| :--- | :---: | :---: | :--- |
| `/conversation/get_all_conversations` | `POST` | 会话列表 | 获取全部会话 |
| `/conversation/set_conversations` | `POST` | `post_empty` | 置顶 / 免打扰 / 阅后即焚等设置 |

#### Message

| 路径 | Method | 响应处理 | 用途 |
| :--- | :---: | :---: | :--- |
| `/msg/revoke_msg` | `POST` | `post_empty` | 撤回消息 |
| `/msg/delete_msgs` | `POST` | `post_empty` | 删除消息 |
| `/msg/mark_conversation_as_read` | `POST` | `post_empty` | 标记会话已读 |
| `/msg/clear_conversation_msg` | `POST` | `post_empty` | 清空会话消息 |

#### Friend

| 路径 | Method | 响应处理 | 用途 |
| :--- | :---: | :---: | :--- |
| `/friend/get_friend_list` | `POST` | `Vec<FriendProfile>` | 获取好友列表 |
| `/friend/get_designated_friends` | `POST` | 好友信息列表 | 查询指定好友 |
| `/friend/get_incremental_friends` | `POST` | 增量好友数据 | 增量同步好友 |
| `/friend/add_friend` | `POST` | `post_empty` | 发起好友申请 |
| `/friend/delete_friend` | `POST` | `post_empty` | 删除好友 |
| `/friend/add_friend_response` | `POST` | `post_empty` | 同意/拒绝好友申请 |
| `/friend/get_friend_apply_list` | `POST` | 申请列表 | 收到的好友申请 |
| `/friend/get_self_friend_apply_list` | `POST` | 申请列表 | 发出的好友申请 |
| `/friend/update_friends` | `POST` | `post_empty` | 设置好友备注 / 星标置顶 |
| `/friend/add_black` | `POST` | `post_empty` | 加入黑名单 |
| `/friend/remove_black` | `POST` | `post_empty` | 移出黑名单 |
| `/friend/get_black_list` | `POST` | `Vec<BlackProfile>` | 获取黑名单 |

#### Group

| 路径 | Method | 响应处理 | 用途 |
| :--- | :---: | :---: | :--- |
| `/group/get_groups_info` | `POST` | `Vec<GroupProfile>` | 查询群信息 |
| `/group/get_joined_group_list` | `POST` | `Vec<GroupProfile>` | 获取已加入群列表 |
| `/group/get_incremental_join_groups` | `POST` | 增量群数据 | 增量同步群 |
| `/group/get_incremental_group_members_batch` | `POST` | 批量增量群成员 | 增量同步群成员 |
| `/group/create_group` | `POST` | `GroupProfile` | 创建群 |
| `/group/join_group` | `POST` | `post_empty` | 申请入群 |
| `/group/quit_group` | `POST` | `post_empty` | 退群 |
| `/group/dismiss_group` | `POST` | `post_empty` | 解散群 |
| `/group/set_group_info_ex` | `POST` | `post_empty` | 更新群资料 / 群规则 |
| `/group/invite_user_to_group` | `POST` | `post_empty` | 邀请入群 |
| `/group/kick_group` | `POST` | `post_empty` | 踢出群成员 |
| `/group/transfer_group` | `POST` | `post_empty` | 转让群主 |
| `/group/get_group_member_list` | `POST` | 群成员列表 | 分页获取群成员 |
| `/group/get_group_members_info` | `POST` | 群成员列表 | 查询指定群成员 |
| `/group/set_group_member_info` | `POST` | `post_empty` | 修改群成员资料 |
| `/group/mute_group_member` | `POST` | `post_empty` | 禁言群成员 |
| `/group/cancel_mute_group_member` | `POST` | `post_empty` | 取消禁言群成员 |
| `/group/mute_group` | `POST` | `post_empty` | 全员禁言 |
| `/group/cancel_mute_group` | `POST` | `post_empty` | 取消全员禁言 |
| `/group/get_recv_group_applicationList` | `POST` | 申请列表 | 收到的入群申请（注意服务端大小写） |
| `/group/get_user_req_group_applicationList` | `POST` | 申请列表 | 发出的入群申请（注意服务端大小写） |
| `/group/group_application_response` | `POST` | `post_empty` | 处理入群申请 |
| `/group/get_group_application_unhandled_count` | `POST` | 未处理数量 | 未处理入群申请数 |

#### Third

| 路径 | Method | 响应处理 | 用途 |
| :--- | :---: | :---: | :--- |
| `/third/fcm_update_token` | `POST` | `post_empty` | 上报 FCM 推送 Token |

---

## 四、检查提示

- **WS 与 HTTP 错误格式差异**：HTTP `ApiResp<T>` 含 `errDlt` 字段；WS `WsResp` / `GeneralWsResp` 无 `errDlt`，只有 `errCode` 与 `errMsg`。
- **代理行为**：`http.rs` 与 `auth.rs` 均未调用 `.no_proxy()`，遵循系统代理设置。
- **注意大小写**：`/group/get_recv_group_applicationList` 与 `/group/get_user_req_group_applicationList` 中 `List` 为大写，与 `open-im-server` 路由保持一致。
