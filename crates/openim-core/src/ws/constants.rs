//! OpenIM WebSocket 协议请求标识（reqIdentifier）与鉴权错误码常量

/// 获取当前用户在服务端所有会话的最新 seq（WSGetNewestSeq）
pub const REQ_GET_NEWEST_SEQ: i32 = 1001;
/// 按 seq 范围批量拉取历史/离线消息（WSPullMsgBySeqList）
pub const REQ_PULL_MSG_BY_SEQ_LIST: i32 = 1002;
/// 发送消息（WSSendMsg）
pub const REQ_SEND_MSG: i32 = 1003;

/// 服务端推送消息（WSPushMsg）
pub const REQ_PUSH_MSG: i32 = 2001;
/// 服务端踢下线通知（WSKickOnlineMsg）
pub const REQ_KICK_ONLINE_MSG: i32 = 2002;
/// 设置前后台状态（WsSetBackgroundStatus）
pub const REQ_SET_BACKGROUND_STATUS: i32 = 2004;
/// 订阅/取消订阅用户在线状态及状态变更推送（WsSubUserOnlineStatus）
pub const REQ_SUB_USER_ONLINE_STATUS: i32 = 2005;

/// Token 失效/过期/被踢等需要强制终止长连接的错误码范围（含 1507 tokenNotExist）
pub const ERR_CODE_TOKEN_EXPIRED_RANGE: std::ops::RangeInclusive<i32> = 1501..=1507;
/// 被踢下线导致 Token 失效的错误码（ThekickedOutTokenIsInvalid）
pub const ERR_CODE_KICKED_TOKEN: i32 = 1506;

/// 会话类型：单聊（SingleChatType）
pub const SESSION_TYPE_SINGLE: i32 = 1;
/// 会话类型：读扩散群聊（ReadGroupChatType）
pub const SESSION_TYPE_READ_GROUP: i32 = 3;

/// 消息来源：普通用户发送（UserMsgType）
pub const MSG_FROM_USER: i32 = 100;

/// 内部合成通知事件码：会话关联的昵称/头像/群信息已变更，提示上层刷新会话列表
pub const NOTIFY_CONVERSATION_REFRESH: i32 = 1;

/// 好友通知 content_type 范围（1201..=1210）
pub const FRIEND_NOTIFICATION_RANGE: std::ops::RangeInclusive<i32> = 1201..=1210;
/// 好友申请类通知（1201..=1203）
pub const FRIEND_REQUEST_NOTIFICATION_RANGE: std::ops::RangeInclusive<i32> = 1201..=1203;
/// 好友/黑名单关系与资料变更通知（1204..=1210）
pub const FRIEND_RELATION_NOTIFICATION_RANGE: std::ops::RangeInclusive<i32> = 1204..=1210;

/// 通知类消息 content_type 起始阈值（>= 1000 视为通知消息）
pub const CONTENT_TYPE_NOTIFICATION_MIN: i32 = 1000;
/// 消息状态：发送成功/已落库（SendSuccess）
pub const MSG_STATUS_SUCCEEDED: i32 = 2;

/// 单次 WebSocket RPC 请求等待回包超时
pub const WS_REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
