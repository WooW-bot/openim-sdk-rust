mod connection;
mod constants;
mod dispatch;
pub mod envelope;
pub mod notification;
pub mod sync;

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::Result;
use openim_protocol::openim::sdkws::{
    GetMaxSeqReq, GetMaxSeqResp, MsgData, OfflinePushInfo, PullMessageBySeqsReq,
    PullMessageBySeqsResp, SeqRange, SetAppBackgroundStatusReq, SubUserOnlineStatus,
    UserSendMsgResp,
};
use prost::Message as ProstMessage; // 起别名，避免和 WsMessage 重名
use serde::Serialize;
use tokio::sync::{Notify, broadcast, mpsc, oneshot, watch};

use crate::db::{LocalDb, StoredMessage};
use crate::http::{OpenimHttpClient, next_operation_id};
use crate::message::{
    AdvancedTextElem, AtTextElem, CardElem, CustomElem, FileElem, LocationElem, MergeElem,
    PictureBaseInfo, PictureElem, QuoteElem, SoundElem, TextElem, TypingElem, VideoElem,
    content_type,
};
pub use crate::types::{LoginStatus, Platform};

use connection::{WS_BACKOFF_INITIAL, WsLoopCtx, build_ws_url, dial_ws};
use constants::{
    REQ_GET_NEWEST_SEQ, REQ_PULL_MSG_BY_SEQ_LIST, REQ_SEND_MSG, REQ_SET_BACKGROUND_STATUS,
    REQ_SUB_USER_ONLINE_STATUS,
};
#[cfg(test)]
use dispatch::handle_binary_msg;
use envelope::{DecodedWsResp, encode_ws_req};
pub use envelope::{GeneralWsReq, GeneralWsResp, SdkType};
#[cfg(test)]
use notification::handle_notification_msg;
use notification::handle_revoke_notification;
use sync::update_conv_from_msgs;
pub use sync::{
    sync_all_caches, sync_conversations_cache, sync_friends_and_blacks, sync_group_members_cache,
    sync_groups_cache, sync_requests_cache,
};

static REQ_SEQ: AtomicU64 = AtomicU64::new(1);

type PendingMap = Arc<Mutex<HashMap<String, oneshot::Sender<DecodedWsResp>>>>;
type OnlineStatusMap = Arc<Mutex<HashMap<String, Vec<i32>>>>;

/// SDK 对外推送的连接与消息事件
#[derive(Debug, Clone)]
pub enum SdkEvent {
    Connected,
    Disconnected(String),
    KickedOffline,
    UserTokenExpired,
    NewMessage(StoredMessage),
    MsgRevoked {
        conversation_id: String,
        seq: i64,
    },
    FriendChanged {
        content_type: i32,
        detail: String,
    },
    GroupChanged {
        content_type: i32,
        detail: String,
    },
    Notification {
        content_type: i32,
        detail: String,
    },
    UserOnlineStatusChanged {
        user_id: String,
        platform_ids: Vec<i32>,
    },
    StreamMsg {
        conversation_id: String,
        client_msg_id: String,
        start_index: i64,
        packets: Vec<String>,
        end: bool,
    },
}

/// 离线推送配置参数
#[derive(Debug, Clone, Default)]
pub struct OfflinePushParam {
    pub title: String,
    pub desc: String,
    pub ex: String,
    pub ios_push_sound: String,
    pub ios_badge_count: bool,
    pub signal_info: String,
}

/// OpenIM WebSocket 长连接客户端，通过内部 mpsc 通道向后台写任务发送消息
pub struct WsClient {
    user_id: String,
    token: String,
    platform: Platform,
    sdk_type: SdkType,
    tx: mpsc::Sender<Vec<u8>>,
    pending: PendingMap,
    db: Arc<LocalDb>,
    event_tx: broadcast::Sender<SdkEvent>,
    shutdown_tx: watch::Sender<bool>,
    reconnect_notify: Arc<Notify>,
    online_statuses: Arc<Mutex<HashMap<String, Vec<i32>>>>,
}

/// 建立 WebSocket 连接（不绑定 HTTP 同步客户端）
pub async fn connect(
    ws_addr: &str,
    user_id: &str,
    token: &str,
    platform: Platform,
    db: Arc<LocalDb>,
) -> Result<WsClient> {
    connect_with_http(ws_addr, user_id, token, platform, db, None).await
}

/// 建立 WebSocket 连接并绑定 HTTP 客户端以支持事件驱动本地缓存同步
pub async fn connect_with_http(
    ws_addr: &str,
    user_id: &str,
    token: &str,
    platform: Platform,
    db: Arc<LocalDb>,
    http: Option<OpenimHttpClient>,
) -> Result<WsClient> {
    connect_with_sdk_type(
        ws_addr,
        user_id,
        token,
        platform,
        db,
        http,
        SdkType::default(),
    )
    .await
}

/// 建立 WebSocket 连接并指定外层信封协议（`SdkType::Js` 或 `SdkType::Pb`）
pub async fn connect_with_sdk_type(
    ws_addr: &str,
    user_id: &str,
    token: &str,
    platform: Platform,
    db: Arc<LocalDb>,
    http: Option<OpenimHttpClient>,
    sdk_type: SdkType,
) -> Result<WsClient> {
    let url = build_ws_url(ws_addr, user_id, token, platform, sdk_type)?;
    log::info!("Connecting to: {ws_addr} (sdkType={})", sdk_type.as_str());

    let initial_stream = dial_ws(&url, "Connected", sdk_type).await?;

    let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
    let (tx, rx) = mpsc::channel::<Vec<u8>>(32);
    let (event_tx, _) = broadcast::channel::<SdkEvent>(128);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let reconnect_notify = Arc::new(Notify::new());
    let online_statuses: OnlineStatusMap = Arc::new(Mutex::new(HashMap::new()));

    let ctx = WsLoopCtx {
        ws_addr: ws_addr.to_string(),
        user_id: user_id.to_string(),
        token: token.to_string(),
        platform,
        sdk_type,
        http,
        pending: Arc::clone(&pending),
        db: Arc::clone(&db),
        event_tx: event_tx.clone(),
        online_statuses: Arc::clone(&online_statuses),
        rx,
        shutdown_rx,
        reconnect_notify: Arc::clone(&reconnect_notify),
        backoff: WS_BACKOFF_INITIAL,
    };

    tokio::spawn(ctx.run(Some(initial_stream)));

    Ok(WsClient {
        user_id: user_id.to_string(),
        token: token.to_string(),
        platform,
        sdk_type,
        tx,
        pending,
        db,
        event_tx,
        shutdown_tx,
        reconnect_notify,
        online_statuses,
    })
}

impl WsClient {
    /// 获取当前长连接使用的外层信封协议类型
    pub fn sdk_type(&self) -> SdkType {
        self.sdk_type
    }

    /// 主动关闭长连接并停止后台重连任务（用于 logout）
    pub fn close(&self) {
        let _ = self.shutdown_tx.send(true);
    }

    /// 网络变化时立即触发重连
    pub fn reconnect_now(&self) {
        self.reconnect_notify.notify_one();
    }

    /// 设置前后台状态（WsSetBackgroundStatus）
    pub async fn set_app_background_status(&self, is_background: bool) -> Result<()> {
        let req = SetAppBackgroundStatusReq {
            user_id: self.user_id.clone(),
            is_background,
        };
        let _ = self
            .send_ws_request(REQ_SET_BACKGROUND_STATUS, req.encode_to_vec())
            .await?;
        Ok(())
    }

    /// 获取已订阅用户的当前在线状态缓存
    pub fn get_subscribe_users_status(&self) -> Vec<(String, Vec<i32>)> {
        self.online_statuses
            .lock()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect()
    }

    pub fn user_id(&self) -> &str {
        &self.user_id
    }

    /// 订阅 SDK 事件流（每次调用都会返回一个独立的接收端）
    pub fn subscribe(&self) -> broadcast::Receiver<SdkEvent> {
        self.event_tx.subscribe()
    }

    /// 通用 WebSocket RPC 请求：按 `sdk_type` 打包外层信封 -> oneshot 等待回包 -> 返回内层 Protobuf 字节
    async fn send_ws_request(&self, req_identifier: i32, pb_bytes: Vec<u8>) -> Result<Vec<u8>> {
        let now_ms = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64;
        let seq = REQ_SEQ.fetch_add(1, Ordering::Relaxed);
        let msg_incr = format!("rust_{now_ms}_{seq}");
        let operation_id = next_operation_id(&format!("ws_{}", self.user_id));

        let payload = encode_ws_req(
            self.sdk_type,
            req_identifier,
            &self.token,
            &self.user_id,
            &operation_id,
            &msg_incr,
            pb_bytes,
        )?;

        // 1. 先在 pending 表登记一次性通道（必须在发送前登记）
        let (resp_tx, resp_rx) = oneshot::channel();
        self.pending
            .lock()
            .unwrap()
            .insert(msg_incr.clone(), resp_tx);

        // 2. 发送请求；发送失败时清理残留条目
        if let Err(e) = self.tx.send(payload).await {
            self.pending.lock().unwrap().remove(&msg_incr);
            return Err(e.into());
        }

        // 3. 等待回包（最多等 10 秒）
        let resp = match tokio::time::timeout(Duration::from_secs(10), resp_rx).await {
            Ok(Ok(r)) => r,
            Ok(Err(_)) => {
                self.pending.lock().unwrap().remove(&msg_incr);
                anyhow::bail!("ws response channel closed");
            }
            Err(_) => {
                self.pending.lock().unwrap().remove(&msg_incr);
                anyhow::bail!("wait ws response timeout");
            }
        };

        if resp.err_code != 0 {
            anyhow::bail!("server error: code={}, msg={}", resp.err_code, resp.err_msg);
        }
        Ok(resp.data)
    }

    /// 使用自定义 client_msg_id 与可选离线推送配置发送消息（用于两段式 Create + Send）
    #[allow(clippy::too_many_arguments)]
    pub async fn send_raw_msg(
        &self,
        session_type: i32,
        target_id: &str,
        client_msg_id: &str,
        ct: i32,
        content: Vec<u8>,
        offline_push: Option<OfflinePushParam>,
        is_online_only: bool,
    ) -> Result<UserSendMsgResp> {
        let now_ms = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64;
        let mut options = std::collections::HashMap::new();
        if is_online_only || ct == content_type::TYPING {
            options.insert("history".to_string(), false);
            options.insert("persistent".to_string(), false);
            options.insert("conversationUpdate".to_string(), false);
            options.insert("unreadCount".to_string(), false);
            options.insert("senderSync".to_string(), false);
            if ct == content_type::TYPING {
                options.insert("offlinePush".to_string(), false);
            }
        }
        let msg = MsgData {
            send_id: self.user_id.clone(),
            recv_id: if session_type == 1 {
                target_id.to_string()
            } else {
                String::new()
            },
            group_id: if session_type != 1 {
                target_id.to_string()
            } else {
                String::new()
            },
            client_msg_id: client_msg_id.to_string(),
            sender_platform_id: self.platform as i32,
            session_type,
            msg_from: 100,
            content_type: ct,
            content,
            send_time: now_ms,
            create_time: now_ms,
            options,
            offline_push_info: offline_push.map(|p| OfflinePushInfo {
                title: p.title,
                desc: p.desc,
                ex: p.ex,
                i_os_push_sound: p.ios_push_sound,
                i_os_badge_count: p.ios_badge_count,
                signal_info: p.signal_info,
            }),
            ..Default::default()
        };
        let pb_bytes = self
            .send_ws_request(REQ_SEND_MSG, msg.encode_to_vec())
            .await?;
        Ok(UserSendMsgResp::decode(pb_bytes.as_slice())?)
    }

    /// 构造并发送任意类型的 MsgData（WSSendMsg）
    async fn send_msg_data<T: Serialize>(
        &self,
        session_type: i32,
        target_id: &str,
        ct: i32,
        elem: &T,
    ) -> Result<UserSendMsgResp> {
        let now_ms = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64;
        let client_msg_id = format!("rust_{now_ms}");

        let mut options = std::collections::HashMap::new();
        if ct == content_type::TYPING {
            options.insert("history".to_string(), false);
            options.insert("persistent".to_string(), false);
            options.insert("conversationUpdate".to_string(), false);
            options.insert("unreadCount".to_string(), false);
            options.insert("offlinePush".to_string(), false);
            options.insert("senderSync".to_string(), false);
        }

        let msg = MsgData {
            send_id: self.user_id.clone(),
            recv_id: if session_type == 1 {
                target_id.to_string()
            } else {
                String::new()
            },
            group_id: if session_type != 1 {
                target_id.to_string()
            } else {
                String::new()
            },
            client_msg_id,
            sender_platform_id: self.platform as i32,
            session_type,
            msg_from: 100, // 100 = 用户消息
            content_type: ct,
            content: serde_json::to_vec(elem)?,
            send_time: now_ms,
            create_time: now_ms,
            options,
            ..Default::default()
        };

        let pb_bytes = self
            .send_ws_request(REQ_SEND_MSG, msg.encode_to_vec())
            .await?;
        Ok(UserSendMsgResp::decode(pb_bytes.as_slice())?)
    }

    /// 发送单聊文本消息（WSSendMsg）
    pub async fn send_text_message(&self, recv_id: &str, text: &str) -> Result<UserSendMsgResp> {
        let elem = TextElem {
            content: text.to_string(),
        };
        self.send_msg_data(1, recv_id, content_type::TEXT, &elem)
            .await
    }

    /// 发送群聊文本消息（content_type = 101）
    pub async fn send_group_text_message(
        &self,
        group_id: &str,
        text: &str,
    ) -> Result<UserSendMsgResp> {
        let elem = TextElem {
            content: text.to_string(),
        };
        self.send_msg_data(3, group_id, content_type::TEXT, &elem)
            .await
    }

    /// 发送图片消息（content_type = 102，支持单聊和群聊）
    #[allow(clippy::too_many_arguments)]
    pub async fn send_picture_message(
        &self,
        session_type: i32,
        target_id: &str,
        url: &str,
        size: i64,
        mime: &str,
        width: i32,
        height: i32,
    ) -> Result<UserSendMsgResp> {
        let pic_info = PictureBaseInfo {
            url: url.to_string(),
            size,
            img_type: mime.to_string(),
            width,
            height,
            ..Default::default()
        };
        let elem = PictureElem {
            source_picture: Some(pic_info.clone()),
            big_picture: Some(pic_info.clone()),
            snapshot_picture: Some(pic_info),
            ..Default::default()
        };
        self.send_msg_data(session_type, target_id, content_type::PICTURE, &elem)
            .await
    }

    /// 发送语音消息（content_type = 103）
    pub async fn send_sound_message(
        &self,
        session_type: i32,
        target_id: &str,
        elem: &SoundElem,
    ) -> Result<UserSendMsgResp> {
        self.send_msg_data(session_type, target_id, content_type::SOUND, elem)
            .await
    }

    /// 发送视频消息（content_type = 104）
    pub async fn send_video_message(
        &self,
        session_type: i32,
        target_id: &str,
        elem: &VideoElem,
    ) -> Result<UserSendMsgResp> {
        self.send_msg_data(session_type, target_id, content_type::VIDEO, elem)
            .await
    }

    /// 发送文件消息（content_type = 105）
    pub async fn send_file_message(
        &self,
        session_type: i32,
        target_id: &str,
        elem: &FileElem,
    ) -> Result<UserSendMsgResp> {
        self.send_msg_data(session_type, target_id, content_type::FILE, elem)
            .await
    }

    /// 发送群聊 @ 文本消息（content_type = 106）
    pub async fn send_at_text_message(
        &self,
        group_id: &str,
        elem: &AtTextElem,
    ) -> Result<UserSendMsgResp> {
        self.send_msg_data(3, group_id, content_type::AT_TEXT, elem)
            .await
    }

    /// 发送名片消息（content_type = 108）
    pub async fn send_card_message(
        &self,
        session_type: i32,
        target_id: &str,
        elem: &CardElem,
    ) -> Result<UserSendMsgResp> {
        self.send_msg_data(session_type, target_id, content_type::CARD, elem)
            .await
    }

    /// 发送位置消息（content_type = 109）
    pub async fn send_location_message(
        &self,
        session_type: i32,
        target_id: &str,
        elem: &LocationElem,
    ) -> Result<UserSendMsgResp> {
        self.send_msg_data(session_type, target_id, content_type::LOCATION, elem)
            .await
    }

    /// 发送自定义消息（content_type = 110）
    pub async fn send_custom_message(
        &self,
        session_type: i32,
        target_id: &str,
        elem: &CustomElem,
    ) -> Result<UserSendMsgResp> {
        self.send_msg_data(session_type, target_id, content_type::CUSTOM, elem)
            .await
    }

    /// 发送正在输入提示（content_type = 113，单聊）
    pub async fn send_typing_message(
        &self,
        recv_id: &str,
        msg_tips: &str,
    ) -> Result<UserSendMsgResp> {
        let elem = TypingElem {
            msg_tips: msg_tips.to_string(),
        };
        self.send_msg_data(1, recv_id, content_type::TYPING, &elem)
            .await
    }

    /// 发送引用回复消息（content_type = 114）
    pub async fn send_quote_message(
        &self,
        session_type: i32,
        target_id: &str,
        elem: &QuoteElem,
    ) -> Result<UserSendMsgResp> {
        self.send_msg_data(session_type, target_id, content_type::QUOTE, elem)
            .await
    }

    /// 发送合并转发消息（content_type = 107）
    pub async fn send_merge_message(
        &self,
        session_type: i32,
        target_id: &str,
        elem: &MergeElem,
    ) -> Result<UserSendMsgResp> {
        self.send_msg_data(session_type, target_id, content_type::MERGER, elem)
            .await
    }

    /// 发送高级富文本消息（content_type = 117）
    pub async fn send_advanced_text_message(
        &self,
        session_type: i32,
        target_id: &str,
        elem: &AdvancedTextElem,
    ) -> Result<UserSendMsgResp> {
        self.send_msg_data(session_type, target_id, content_type::ADVANCED_TEXT, elem)
            .await
    }

    /// 发送 Markdown 消息（content_type = 118）
    pub async fn send_markdown_message(
        &self,
        session_type: i32,
        target_id: &str,
        content: &str,
    ) -> Result<UserSendMsgResp> {
        let elem = TextElem {
            content: content.to_string(),
        };
        self.send_msg_data(session_type, target_id, content_type::MARKDOWN_TEXT, &elem)
            .await
    }

    /// 分页查询历史消息：本地不足 count 条时自动向服务端补拉更早消息并写入本地库
    pub async fn get_history_messages_with_pull(
        &self,
        conversation_id: &str,
        start_seq: i64,
        count: i64,
    ) -> Result<Vec<StoredMessage>> {
        if start_seq <= 0 {
            let _ = self.sync_messages().await;
        }
        let local = self
            .db
            .list_messages_before(conversation_id, start_seq, count)?;
        if local.len() >= count as usize || start_seq == 1 {
            return Ok(local);
        }

        let end = if start_seq <= 0 {
            let newest = self.get_newest_seq().await?;
            newest.max_seqs.get(conversation_id).copied().unwrap_or(0)
        } else {
            start_seq - 1
        };

        if end >= 1 {
            let begin = (end - count + 1).max(1);
            let resp = self
                .pull_msg_by_seq_list(vec![SeqRange {
                    conversation_id: conversation_id.to_string(),
                    begin,
                    end,
                    num: end - begin + 1,
                }])
                .await?;
            for (conv_id, pull) in resp.msgs {
                if !pull.msgs.is_empty() {
                    self.db.save_messages(&conv_id, &pull.msgs)?;
                }
            }
        }

        self.db
            .list_messages_before(conversation_id, start_seq, count)
    }

    /// 订阅指定用户的在线状态（WsSubUserOnlineStatus）
    pub async fn subscribe_users_status(&self, user_ids: Vec<String>) -> Result<()> {
        if user_ids.is_empty() {
            return Ok(());
        }
        let req = SubUserOnlineStatus {
            subscribe_user_id: user_ids,
            unsubscribe_user_id: Vec::new(),
        };
        let _ = self
            .send_ws_request(REQ_SUB_USER_ONLINE_STATUS, req.encode_to_vec())
            .await?;
        Ok(())
    }

    /// 取消订阅指定用户的在线状态（WsSubUserOnlineStatus）
    pub async fn unsubscribe_users_status(&self, user_ids: Vec<String>) -> Result<()> {
        if user_ids.is_empty() {
            return Ok(());
        }
        {
            let mut map = self.online_statuses.lock().unwrap();
            for uid in &user_ids {
                map.remove(uid);
            }
        }
        let req = SubUserOnlineStatus {
            subscribe_user_id: Vec::new(),
            unsubscribe_user_id: user_ids,
        };
        let _ = self
            .send_ws_request(REQ_SUB_USER_ONLINE_STATUS, req.encode_to_vec())
            .await?;
        Ok(())
    }

    /// 查询当前用户在服务端所有会话的最新 seq（WSGetNewestSeq）
    pub async fn get_newest_seq(&self) -> Result<GetMaxSeqResp> {
        let req = GetMaxSeqReq {
            user_id: self.user_id.clone(),
        };
        let pb_bytes = self
            .send_ws_request(REQ_GET_NEWEST_SEQ, req.encode_to_vec())
            .await?;
        Ok(GetMaxSeqResp::decode(pb_bytes.as_slice())?)
    }

    /// 按 seq 范围批量拉取历史/离线消息（WSPullMsgBySeqList）
    pub async fn pull_msg_by_seq_list(
        &self,
        seq_ranges: Vec<SeqRange>,
    ) -> Result<PullMessageBySeqsResp> {
        let req = PullMessageBySeqsReq {
            user_id: self.user_id.clone(),
            seq_ranges,
            order: 0,
        };
        let pb_bytes = self
            .send_ws_request(REQ_PULL_MSG_BY_SEQ_LIST, req.encode_to_vec())
            .await?;
        Ok(PullMessageBySeqsResp::decode(pb_bytes.as_slice())?)
    }

    /// 增量同步所有会话的离线/缺失消息到本地 SQLite，返回本次同步到的消息数
    pub async fn sync_messages(&self) -> Result<usize> {
        let seq_resp = self.get_newest_seq().await?;
        let mut ranges = Vec::new();

        for (conv_id, &server_max) in &seq_resp.max_seqs {
            let local_seq = self.db.get_conv_seq(conv_id)?;
            if server_max > local_seq {
                let server_min = seq_resp.min_seqs.get(conv_id).copied().unwrap_or(1);
                let begin = (local_seq + 1).max(server_min);
                if begin <= server_max {
                    ranges.push(SeqRange {
                        conversation_id: conv_id.clone(),
                        begin,
                        end: server_max,
                        num: server_max - begin + 1,
                    });
                }
            }
        }

        if ranges.is_empty() {
            return Ok(0);
        }

        let pulled = self.pull_msg_by_seq_list(ranges).await?;
        let mut total = 0;
        for (conv_id, pull) in &pulled.msgs {
            if pull.msgs.is_empty() {
                continue;
            }
            self.db.save_messages(conv_id, &pull.msgs)?;
            if let Some(max_seq) = pull.msgs.iter().map(|m| m.seq).max() {
                let cur = self.db.get_conv_seq(conv_id)?;
                if max_seq > cur {
                    self.db.upsert_conv_seq(conv_id, max_seq)?;
                }
                update_conv_from_msgs(&self.db, &self.user_id, conv_id, &pull.msgs);
                for m in &pull.msgs {
                    if m.content_type == content_type::REVOKE_NOTIFICATION {
                        handle_revoke_notification(&self.db, m, None);
                    }
                }
            }
            total += pull.msgs.len();
        }
        Ok(total)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine as _;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use openim_protocol::openim::sdkws::PushMessages;

    #[test]
    fn notification_dispatch_handles_revoke_clear_friend_group_stream() {
        let db = Arc::new(LocalDb::open(":memory:").unwrap());
        let (tx, mut rx) = broadcast::channel::<SdkEvent>(16);

        // 1. 准备一条本地消息并触发 2101 撤回通知
        db.save_messages(
            "si_u1_u2",
            &[MsgData {
                send_id: "u1".into(),
                seq: 10,
                content_type: 101,
                content: br#"{"content":"hi"}"#.to_vec(),
                ..Default::default()
            }],
        )
        .unwrap();
        let revoke_msg = MsgData {
            content_type: content_type::REVOKE_NOTIFICATION,
            content: br#"{"detail":"{\"conversationID\":\"si_u1_u2\",\"seq\":10,\"revokerUserID\":\"u1\"}"}"#.to_vec(),
            ..Default::default()
        };
        handle_notification_msg(&db, &revoke_msg, &tx, "u1", None);
        assert_eq!(
            db.get_message_by_seq("si_u1_u2", 10)
                .unwrap()
                .unwrap()
                .content_type,
            2101
        );
        assert!(matches!(
            rx.try_recv().unwrap(),
            SdkEvent::MsgRevoked { seq: 10, .. }
        ));

        // 2. 触发 1703 清空会话通知
        let clear_msg = MsgData {
            content_type: content_type::CLEAR_CONVERSATION,
            content: br#"{"detail":"{\"conversationID\":\"si_u1_u2\"}"}"#.to_vec(),
            ..Default::default()
        };
        handle_notification_msg(&db, &clear_msg, &tx, "u1", None);
        assert!(db.list_messages("si_u1_u2", 10).unwrap().is_empty());
        assert!(matches!(
            rx.try_recv().unwrap(),
            SdkEvent::Notification {
                content_type: 1703,
                ..
            }
        ));

        // 3. 触发 1204 好友变更与 1501 群变更
        let friend_msg = MsgData {
            content_type: content_type::FRIEND_ADDED,
            content: br#"{"detail":"{\"fromUserID\":\"u2\"}"}"#.to_vec(),
            ..Default::default()
        };
        handle_notification_msg(&db, &friend_msg, &tx, "u1", None);
        assert!(matches!(
            rx.try_recv().unwrap(),
            SdkEvent::FriendChanged {
                content_type: 1204,
                ..
            }
        ));

        let group_msg = MsgData {
            content_type: content_type::GROUP_CREATED,
            content: br#"{"detail":"{\"groupID\":\"g1\"}"}"#.to_vec(),
            ..Default::default()
        };
        handle_notification_msg(&db, &group_msg, &tx, "u1", None);
        assert!(matches!(
            rx.try_recv().unwrap(),
            SdkEvent::GroupChanged {
                content_type: 1501,
                ..
            }
        ));

        // 4. 触发 2500 流式消息推送
        let stream_msg = MsgData {
            content_type: content_type::STREAM_MSG_NOTIFICATION,
            content: br#"{"detail":"{\"conversationID\":\"si_u1_u2\",\"clientMsgID\":\"cm1\",\"startIndex\":0,\"packets\":[\"hello \",\"world\"],\"end\":true}"}"#.to_vec(),
            ..Default::default()
        };
        handle_notification_msg(&db, &stream_msg, &tx, "u1", None);
        match rx.try_recv().unwrap() {
            SdkEvent::StreamMsg {
                conversation_id,
                client_msg_id,
                packets,
                end,
                ..
            } => {
                assert_eq!(conversation_id, "si_u1_u2");
                assert_eq!(client_msg_id, "cm1");
                assert_eq!(packets, vec!["hello ", "world"]);
                assert!(end);
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }

    #[test]
    fn token_expired_error_stops_loop() {
        let db = Arc::new(LocalDb::open(":memory:").unwrap());
        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let (tx, mut rx) = broadcast::channel::<SdkEvent>(8);

        let err_frame = br#"{"reqIdentifier":2001,"errCode":1501,"errMsg":"token expired","msgIncr":"m1","operationID":"op1","data":""}"#;
        let should_stop =
            handle_binary_msg(err_frame, SdkType::Js, &pending, &db, &tx, "u1", None, None);
        assert!(should_stop);
        assert!(matches!(rx.try_recv().unwrap(), SdkEvent::UserTokenExpired));
    }

    #[test]
    fn push_notification_msgs_handles_revoke() {
        use base64::engine::general_purpose::STANDARD;
        use openim_protocol::openim::sdkws::PullMsgs;

        let db = Arc::new(LocalDb::open(":memory:").unwrap());
        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let (tx, mut rx) = broadcast::channel::<SdkEvent>(8);

        db.save_messages(
            "sg_1602698498",
            &[MsgData {
                send_id: "1680356923".into(),
                seq: 8,
                content_type: 101,
                content: br#"{"content":"456"}"#.to_vec(),
                ..Default::default()
            }],
        )
        .unwrap();

        let mut push = PushMessages::default();
        push.notification_msgs.insert(
            "n_8214060752".into(),
            PullMsgs {
                msgs: vec![MsgData {
                    content_type: content_type::REVOKE_NOTIFICATION,
                    seq: 1,
                    content: br#"{"detail":"{\"conversationID\":\"sg_1602698498\",\"seq\":8,\"revokerUserID\":\"1680356923\"}"}"#.to_vec(),
                    ..Default::default()
                }],
                is_end: true,
                end_seq: 1,
            },
        );
        let frame = serde_json::json!({
            "reqIdentifier": 2001,
            "errCode": 0,
            "errMsg": "",
            "msgIncr": "push1",
            "operationID": "op1",
            "data": STANDARD.encode(push.encode_to_vec()),
        });
        let should_stop = handle_binary_msg(
            frame.to_string().as_bytes(),
            SdkType::Js,
            &pending,
            &db,
            &tx,
            "8214060752",
            None,
            None,
        );
        assert!(!should_stop);
        assert_eq!(
            db.get_message_by_seq("sg_1602698498", 8)
                .unwrap()
                .unwrap()
                .content_type,
            2101
        );
        assert!(matches!(
            rx.try_recv().unwrap(),
            SdkEvent::MsgRevoked { seq: 8, .. }
        ));
    }

    #[test]
    fn handle_binary_msg_pb_revoke_notification_updates_db_and_emits_event() {
        use openim_protocol::openim::sdkws::{PullMsgs, PushMessages};

        let db = Arc::new(LocalDb::open(":memory:").unwrap());
        db.save_messages(
            "sg_1602698498",
            &[MsgData {
                send_id: "1680356923".into(),
                seq: 8,
                content_type: 101,
                content: br#"{"content":"456"}"#.to_vec(),
                ..Default::default()
            }],
        )
        .unwrap();

        let mut push = PushMessages::default();
        push.notification_msgs.insert(
            "n_8214060752".into(),
            PullMsgs {
                msgs: vec![MsgData {
                    content_type: content_type::REVOKE_NOTIFICATION,
                    seq: 1,
                    content: br#"{"detail":"{\"conversationID\":\"sg_1602698498\",\"seq\":8,\"revokerUserID\":\"1680356923\"}"}"#.to_vec(),
                    ..Default::default()
                }],
                is_end: true,
                end_seq: 1,
            },
        );
        let frame = openim_protocol::openim::sdkws::WsResp {
            req_identifier: 2001,
            msg_incr: "push-pb-1".into(),
            operation_id: "op-pb-1".into(),
            err_code: 0,
            err_msg: String::new(),
            data: push.encode_to_vec(),
        };
        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let (tx, mut rx) = broadcast::channel(8);
        let should_stop = handle_binary_msg(
            &frame.encode_to_vec(),
            SdkType::Pb,
            &pending,
            &db,
            &tx,
            "8214060752",
            None,
            None,
        );
        assert!(!should_stop);
        assert_eq!(
            db.get_message_by_seq("sg_1602698498", 8)
                .unwrap()
                .unwrap()
                .content_type,
            2101
        );
        assert!(matches!(
            rx.try_recv().unwrap(),
            SdkEvent::MsgRevoked { seq: 8, .. }
        ));
    }

    #[test]
    fn build_ws_url_includes_selected_sdk_type() {
        let url_js = build_ws_url(
            "ws://127.0.0.1:10001",
            "u1",
            "t1",
            Platform::Ios,
            SdkType::Js,
        )
        .unwrap();
        let url_pb = build_ws_url(
            "ws://127.0.0.1:10001",
            "u1",
            "t1",
            Platform::Ios,
            SdkType::Pb,
        )
        .unwrap();
        let decode_v = |url: &str| -> String {
            let v = url.split("?v=").nth(1).unwrap();
            let raw = URL_SAFE_NO_PAD.decode(v).unwrap();
            String::from_utf8(raw).unwrap()
        };
        assert!(decode_v(&url_js).contains(r#""sdkType":"js""#));
        assert!(decode_v(&url_pb).contains(r#""sdkType":"pb""#));
    }
}
