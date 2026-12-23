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

/// Token 失效/过期/被踢等需要强制终止长连接的错误码范围
pub const ERR_CODE_TOKEN_EXPIRED_RANGE: std::ops::RangeInclusive<i32> = 1501..=1506;
