use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::message::{
    AdvancedTextElem, AtTextElem, CardElem, CustomElem, FileElem, LocationElem, MergeElem,
    PictureBaseInfo, PictureElem, QuoteElem, SoundElem, TextElem, TypingElem, VideoElem,
    content_type, group_at_type,
};
use anyhow::Result;
use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use futures_util::{SinkExt, StreamExt};
use openim_protocol::openim::sdkws::{
    GetMaxSeqReq, GetMaxSeqResp, MsgData, OfflinePushInfo, PullMessageBySeqsReq,
    PullMessageBySeqsResp, PushMessages, SeqRange, SetAppBackgroundStatusReq, SubUserOnlineStatus,
    SubUserOnlineStatusTips, UserSendMsgResp,
};
use prost::Message as ProstMessage; // 起别名，避免和 WsMessage 重名
use serde::{Deserialize, Serialize};
use tokio::sync::{Notify, broadcast, mpsc, oneshot, watch};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use crate::db::{
    LocalDb, StoredBlack, StoredConversation, StoredFriend, StoredFriendRequest, StoredGroup,
    StoredGroupMember, StoredGroupRequest, StoredMessage,
};
use crate::http::OpenimHttpClient;

static REQ_SEQ: AtomicU64 = AtomicU64::new(1);

type PendingMap = Arc<Mutex<HashMap<String, oneshot::Sender<GeneralWsResp>>>>;

/// OpenIM 支持的客户端平台类型（对应 protocol/constant/platform_id_to_name.go）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum Platform {
    Ios = 1,
    Android = 2,
    Windows = 3,
    Osx = 4,
    Web = 5,
    MiniWeb = 6,
    Linux = 7,
    AndroidPad = 8,
    IPad = 9,
    Admin = 10,
    HarmonyOs = 11,
    Bot = 12,
}

/// 登录状态（与 openim-sdk-core 对齐：1=未登录/已登出, 2=登录中, 3=已登录）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum LoginStatus {
    Logout = 1,
    Logging = 2,
    Logged = 3,
}

/// SDK 对外推送的连接与消息事件
#[derive(Debug, Clone)]
pub enum SdkEvent {
    Connected,
    Disconnected(String),
    KickedOffline,
    UserTokenExpired,
    NewMessage(StoredMessage),
    MsgRevoked { conversation_id: String, seq: i64 },
    FriendChanged { content_type: i32, detail: String },
    GroupChanged { content_type: i32, detail: String },
    Notification { content_type: i32, detail: String },
    UserOnlineStatusChanged { user_id: String, platform_ids: Vec<i32> },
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

/// 通用 WebSocket 请求信封（JSON 模式）
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GeneralWsReq {
    pub req_identifier: i32,
    pub token: String,
    #[serde(rename = "sendID")]
    pub send_id: String,
    #[serde(rename = "operationID")]
    pub operation_id: String,
    pub msg_incr: String,
    pub data: String, // Base64 编码后的 Protobuf 字节
}

fn null_to_empty_string<'de, D>(deserializer: D) -> std::result::Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Option::<String>::deserialize(deserializer)?.unwrap_or_default())
}

/// 通用 WebSocket 响应信封（JSON 模式）
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GeneralWsResp {
    #[serde(default)]
    pub req_identifier: i32,
    #[serde(default)]
    pub err_code: i32,
    #[serde(default, deserialize_with = "null_to_empty_string")]
    pub err_msg: String,
    #[serde(default, deserialize_with = "null_to_empty_string")]
    pub msg_incr: String,
    #[serde(
        rename = "operationID",
        default,
        deserialize_with = "null_to_empty_string"
    )]
    pub operation_id: String,
    #[serde(default, deserialize_with = "null_to_empty_string")]
    pub data: String,
}

/// OpenIM WebSocket 长连接客户端，通过内部 mpsc 通道向后台写任务发送消息
pub struct WsClient {
    user_id: String,
    token: String,
    platform: Platform,
    tx: mpsc::Sender<String>,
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
    let url = build_ws_url(ws_addr, user_id, token, platform)?;
    println!("Connecting to: {url}");

    let (ws_stream, resp) = connect_async(&url).await?;
    println!("Connected! HTTP status: {}", resp.status());

    // 拆分为写端(Sink)和读端(Stream)
    let (write, read) = ws_stream.split();
    let mut initial_stream = Some((write, read));
    let url_for_reconn = url.clone();

    let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
    let pending_for_read = Arc::clone(&pending);
    let (tx, mut rx) = mpsc::channel::<String>(32);
    let db_for_read = Arc::clone(&db);
    let (event_tx, _) = broadcast::channel::<SdkEvent>(128);
    let event_tx_for_read = event_tx.clone();
    let user_id_for_read = user_id.to_string();
    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let reconnect_notify = Arc::new(Notify::new());
    let reconnect_for_loop = Arc::clone(&reconnect_notify);
    let online_statuses: Arc<Mutex<HashMap<String, Vec<i32>>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let online_for_read = Arc::clone(&online_statuses);

    tokio::spawn(async move {
        let mut backoff = Duration::from_secs(1);

        'outer: loop {
            if *shutdown_rx.borrow() {
                break 'outer;
            }
            // 1. 优先使用首次连接好的流；如果是断线重连，则重新拨号
            let (mut write, mut read) = match initial_stream.take() {
                Some(pair) => pair,
                None => {
                    println!("Reconnecting in {:?}...", backoff);
                    tokio::time::sleep(backoff).await;
                    match connect_async(&url_for_reconn).await {
                        Ok((stream, _)) => {
                            println!("Reconnected!");
                            backoff = Duration::from_secs(1);
                            stream.split()
                        }
                        Err(e) => {
                            eprintln!("Reconnect failed: {e}");
                            backoff = (backoff * 2).min(Duration::from_secs(30));
                            continue 'outer;
                        }
                    }
                }
            };
            let _ = event_tx_for_read.send(SdkEvent::Connected);

            let mut ping_interval = tokio::time::interval(Duration::from_secs(20));
            // 消耗掉第 0 秒的首次 tick，避免刚连上就发 Ping
            ping_interval.tick().await;

            let mut kicked = false;
            // 2. 内层单连接事件循环
            loop {
                tokio::select! {
                    // 分支 1：接收服务端推送或回包
                    msg = read.next() => {
                        match msg {
                            Some(Ok(WsMessage::Binary(bytes))) => {
                                if handle_binary_msg(&bytes, &pending_for_read, &db_for_read, &event_tx_for_read, &user_id_for_read, http.as_ref(), Some(&online_for_read)) {
                                    kicked = true;
                                    break;
                                }
                            }
                            Some(Ok(WsMessage::Pong(_))) => {
                                println!("Recv Pong");
                            }
                            Some(Ok(m)) => println!("Received: {m:?}"),
                            Some(Err(e)) => {
                                eprintln!("WebSocket read error: {e}");
                                break;
                            }
                            None => {
                                println!("WebSocket closed by server");
                                break;
                            }
                        }
                    }
                    // 分支 2：接收业务层要发送的 JSON
                    text = rx.recv() => {
                        match text {
                            Some(t) => {
                                if let Err(e) = write.send(WsMessage::Binary(t.into_bytes())).await {
                                    eprintln!("WebSocket write error: {e}");
                                    break;
                                }
                            }
                            None => {
                                println!("WsClient dropped, exiting loop");
                                break 'outer;
                            }
                        }
                    }
                    // 分支 3：每 20 秒发一次 Ping 心跳
                    _ = ping_interval.tick() => {
                        println!("Sending Ping...");
                        if let Err(e) = write.send(WsMessage::Ping(Default::default())).await {
                            eprintln!("WebSocket ping error: {e}");
                            break;
                        }
                    }
                    // 分支 4：主动登出信号
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            let _ = write.close().await;
                            break 'outer;
                        }
                    }
                    // 分支 5：网络切换强制重连信号
                    _ = reconnect_for_loop.notified() => {
                        let _ = write.close().await;
                        backoff = Duration::from_millis(200);
                        break;
                    }
                }
            }

            // 3. 连接已断开：清理未完成的 pending
            pending_for_read.lock().unwrap().clear();
            if kicked || *shutdown_rx.borrow() {
                break 'outer;
            }
            let _ = event_tx_for_read.send(SdkEvent::Disconnected("Connection lost".into()));
        }
    });

    Ok(WsClient {
        user_id: user_id.to_string(),
        token: token.to_string(),
        platform,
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
    /// 主动关闭长连接并停止后台重连任务（用于 logout）
    pub fn close(&self) {
        let _ = self.shutdown_tx.send(true);
    }

    /// 网络变化时立即触发重连
    pub fn reconnect_now(&self) {
        self.reconnect_notify.notify_one();
    }

    /// 设置前后台状态（SetBackgroundStatus = 2004）
    pub async fn set_app_background_status(&self, is_background: bool) -> Result<()> {
        let req = SetAppBackgroundStatusReq {
            user_id: self.user_id.clone(),
            is_background,
        };
        let _ = self.send_ws_request(2004, req.encode_to_vec()).await?;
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

    /// 通用 WebSocket RPC 请求：打包 GeneralWsReq -> oneshot 等待回包 -> Base64 解码出 Protobuf 字节
    async fn send_ws_request(&self, req_identifier: i32, pb_bytes: Vec<u8>) -> Result<Vec<u8>> {
        let now_ms = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64;
        let seq = REQ_SEQ.fetch_add(1, Ordering::Relaxed);
        let msg_incr = format!("rust_{now_ms}_{seq}");

        let req = GeneralWsReq {
            req_identifier,
            token: self.token.clone(),
            send_id: self.user_id.clone(),
            operation_id: format!("op_{now_ms}_{seq}"),
            msg_incr: msg_incr.clone(),
            data: STANDARD.encode(pb_bytes),
        };

        let json = serde_json::to_string(&req)?;

        // 1. 先在 pending 表登记一次性通道（必须在发送前登记）
        let (resp_tx, resp_rx) = oneshot::channel();
        self.pending
            .lock()
            .unwrap()
            .insert(msg_incr.clone(), resp_tx);

        // 2. 发送请求；发送失败时清理残留条目
        if let Err(e) = self.tx.send(json).await {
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
        if resp.data.is_empty() {
            return Ok(Vec::new());
        }

        Ok(STANDARD.decode(&resp.data)?)
    }

    /// 使用自定义 client_msg_id 与可选离线推送配置发送消息（用于两段式 Create + Send）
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
        let pb_bytes = self.send_ws_request(1003, msg.encode_to_vec()).await?;
        Ok(UserSendMsgResp::decode(pb_bytes.as_slice())?)
    }

    /// 构造并发送任意类型的 MsgData（WSSendMsg = 1003）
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

        let pb_bytes = self.send_ws_request(1003, msg.encode_to_vec()).await?;
        Ok(UserSendMsgResp::decode(pb_bytes.as_slice())?)
    }

    /// 发送单聊文本消息（WSSendMsg = 1003）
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

    /// 订阅指定用户的在线状态（WsSubUserOnlineStatus = 2005）
    pub async fn subscribe_users_status(&self, user_ids: Vec<String>) -> Result<()> {
        if user_ids.is_empty() {
            return Ok(());
        }
        let req = SubUserOnlineStatus {
            subscribe_user_id: user_ids,
            unsubscribe_user_id: Vec::new(),
        };
        let _ = self.send_ws_request(2005, req.encode_to_vec()).await?;
        Ok(())
    }

    /// 取消订阅指定用户的在线状态（WsSubUserOnlineStatus = 2005）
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
        let _ = self.send_ws_request(2005, req.encode_to_vec()).await?;
        Ok(())
    }

    /// 查询当前用户在服务端所有会话的最新 seq（WSGetNewestSeq = 1001）
    pub async fn get_newest_seq(&self) -> Result<GetMaxSeqResp> {
        let req = GetMaxSeqReq {
            user_id: self.user_id.clone(),
        };
        let pb_bytes = self.send_ws_request(1001, req.encode_to_vec()).await?;
        Ok(GetMaxSeqResp::decode(pb_bytes.as_slice())?)
    }

    /// 按 seq 范围批量拉取历史/离线消息（WSPullMsgBySeqList = 1002）
    pub async fn pull_msg_by_seq_list(
        &self,
        seq_ranges: Vec<SeqRange>,
    ) -> Result<PullMessageBySeqsResp> {
        let req = PullMessageBySeqsReq {
            user_id: self.user_id.clone(),
            seq_ranges,
            order: 0,
        };
        let pb_bytes = self.send_ws_request(1002, req.encode_to_vec()).await?;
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

/// 握手参数（对应服务端 UserConnContextInfo）
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct WsConnArgs<'a> {
    #[serde(rename = "userID")]
    user_id: &'a str,
    token: &'a str,
    #[serde(rename = "platformID")]
    platform_id: i32,
    #[serde(rename = "operationID")]
    operation_id: &'a str,
    sdk_type: &'a str,
}

/// 构造握手 URL: ws://127.0.0.1:10001/?v=<base64>
fn build_ws_url(ws_addr: &str, user_id: &str, token: &str, platform: Platform) -> Result<String> {
    let args = WsConnArgs {
        user_id,
        token,
        platform_id: platform as i32,
        operation_id: "rust_sdk_init",
        sdk_type: "js", // 关键：告诉网关使用 JsonEncoder
    };
    let json_bytes = serde_json::to_vec(&args)?;
    let encoded = URL_SAFE_NO_PAD.encode(json_bytes);
    // 确保端口与 ?v= 之间包含根路径 /，避免 HTTP 握手请求行缺少路径返回 400
    let base = ws_addr.trim_end_matches('/');
    Ok(format!("{base}/?v={encoded}"))
}

/// 解析网关发来的 Binary JSON 帧并按 req_identifier 分发处理
fn handle_binary_msg(
    bytes: &[u8],
    pending: &PendingMap,
    db: &Arc<LocalDb>,
    event_tx: &broadcast::Sender<SdkEvent>,
    self_user_id: &str,
    http: Option<&OpenimHttpClient>,
    online_statuses: Option<&Arc<Mutex<HashMap<String, Vec<i32>>>>>,
) -> bool {
    // 1. 解外层 JSON 信封
    let resp: GeneralWsResp = match serde_json::from_slice(bytes) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("parse GeneralWsResp failed: {e}");
            return false;
        }
    };

    // 如果有正在等待该 msg_incr 的请求，直接把回包交还给它
    if let Some(tx) = pending.lock().unwrap().remove(&resp.msg_incr) {
        let _ = tx.send(resp);
        return false;
    }

    // 2. 检查服务端业务错误码（1501..=1506 为 Token 失效/过期/被踢错误）
    if resp.err_code != 0 {
        eprintln!("server error: code={}, msg={}", resp.err_code, resp.err_msg);
        if (1501..=1506).contains(&resp.err_code) {
            let _ = event_tx.send(SdkEvent::UserTokenExpired);
            return true;
        }
        return false;
    }

    if resp.req_identifier == 2002 {
        let _ = event_tx.send(SdkEvent::KickedOffline);
        return true;
    }

    if resp.data.is_empty() {
        return false;
    }

    // 3. Base64 解码出内层 Protobuf 字节
    let pb_bytes = match STANDARD.decode(&resp.data) {
        Ok(b) => b,
        Err(e) => {
            eprintln!("base64 decode failed: {e}");
            return false;
        }
    };

    // 4. 按 req_identifier 解码对应的 Protobuf 结构体
    match resp.req_identifier {
        1003 => match UserSendMsgResp::decode(pb_bytes.as_slice()) {
            Ok(r) => println!(
                "SendMsg OK -> server_msg_id={}, client_msg_id={}",
                r.server_msg_id, r.client_msg_id
            ),
            Err(e) => eprintln!("decode UserSendMsgResp failed: {e}"),
        },
        2001 => match PushMessages::decode(pb_bytes.as_slice()) {
            Ok(push) => {
                for (conv_id, pull) in &push.msgs {
                    let persist_msgs: Vec<MsgData> =
                        pull.msgs.iter().filter(|m| m.seq > 0).cloned().collect();
                    if !persist_msgs.is_empty() {
                        if let Err(e) = db.save_messages(conv_id, &persist_msgs) {
                            eprintln!("save push msgs failed: {e}");
                        }
                        if let Some(max_seq) = persist_msgs.iter().map(|m| m.seq).max() {
                            let cur = db.get_conv_seq(conv_id).unwrap_or(0);
                            if max_seq > cur {
                                let _ = db.upsert_conv_seq(conv_id, max_seq);
                            }
                            update_conv_from_msgs(db, self_user_id, conv_id, &persist_msgs);
                        }
                    }
                    for m in &pull.msgs {
                        if m.content_type >= 1000 {
                            handle_notification_msg(db, m, event_tx, self_user_id, http);
                        }
                        let _ = event_tx.send(SdkEvent::NewMessage(StoredMessage {
                            conversation_id: conv_id.clone(),
                            seq: m.seq,
                            server_msg_id: m.server_msg_id.clone(),
                            client_msg_id: m.client_msg_id.clone(),
                            send_id: m.send_id.clone(),
                            content_type: m.content_type,
                            content: String::from_utf8_lossy(&m.content).into_owned(),
                            send_time: m.send_time,
                            status: 2,
                            local_ex: String::new(),
                        }));
                        println!(
                            "PushMsg [conv={conv_id} seq={}] from={} content={}",
                            m.seq,
                            m.send_id,
                            String::from_utf8_lossy(&m.content)
                        );
                    }
                }
                for (conv_id, pull) in &push.notification_msgs {
                    if let Some(max_seq) = pull.msgs.iter().map(|m| m.seq).max() {
                        let cur = db.get_conv_seq(conv_id).unwrap_or(0);
                        if max_seq > cur {
                            let _ = db.upsert_conv_seq(conv_id, max_seq);
                        }
                    }
                    for m in &pull.msgs {
                        println!(
                            "PushNotify [conv={conv_id} seq={} ct={}] from={} content={}",
                            m.seq,
                            m.content_type,
                            m.send_id,
                            String::from_utf8_lossy(&m.content)
                        );
                        handle_notification_msg(db, m, event_tx, self_user_id, http);
                    }
                }
            }
            Err(e) => eprintln!("decode PushMessages failed: {e}"),
        },
        2002 => {
            let _ = event_tx.send(SdkEvent::KickedOffline);
            return true;
        }
        2005 => match SubUserOnlineStatusTips::decode(pb_bytes.as_slice()) {
            Ok(tips) => {
                for s in tips.subscribers {
                    if let Some(map) = online_statuses {
                        map.lock()
                            .unwrap()
                            .insert(s.user_id.clone(), s.online_platform_i_ds.clone());
                    }
                    let _ = event_tx.send(SdkEvent::UserOnlineStatusChanged {
                        user_id: s.user_id,
                        platform_ids: s.online_platform_i_ds,
                    });
                }
            }
            Err(e) => eprintln!("decode SubUserOnlineStatusTips failed: {e}"),
        },
        other => println!("Unhandled req_identifier={other}"),
    }
    false
}

/// 根据一批消息更新本地会话摘要与未读数
fn update_conv_from_msgs(db: &LocalDb, self_user_id: &str, conv_id: &str, msgs: &[MsgData]) {
    // 系统通知会话（n_ 开头）不放进聊天会话列表
    if conv_id.starts_with("n_") {
        return;
    }
    // 过滤掉“正在输入”提示（content_type == TYPING），取最后一条真实消息
    let Some(last) = msgs.iter().rev().find(|m| m.content_type != content_type::TYPING) else {
        return;
    };

    let peer_id = if last.session_type == 1 {
        if last.send_id == self_user_id {
            last.recv_id.clone()
        } else {
            last.send_id.clone()
        }
    } else {
        last.group_id.clone()
    };

    let unread_delta = msgs
        .iter()
        .filter(|m| m.send_id != self_user_id && m.content_type != content_type::TYPING)
        .count() as i64;

    let mut has_at_me = false;
    let mut has_at_all = false;
    for m in msgs {
        if m.send_id != self_user_id && m.content_type == content_type::AT_TEXT
            && let Ok(v) = serde_json::from_slice::<serde_json::Value>(&m.content)
                && let Some(arr) = v.get("atUserList").and_then(|a| a.as_array()) {
                    for uid in arr.iter().filter_map(|x| x.as_str()) {
                        if uid == self_user_id {
                            has_at_me = true;
                        } else if uid.eq_ignore_ascii_case(group_at_type::AT_ALL_TAG) {
                            has_at_all = true;
                        }
                    }
                }
    }
    let group_at_type = match (has_at_me, has_at_all) {
        (true, true) => group_at_type::AT_ALL_AT_ME,
        (true, false) => group_at_type::AT_ME,
        (false, true) => group_at_type::AT_ALL,
        (false, false) => group_at_type::AT_NORMAL,
    };

    let conv = StoredConversation {
        conversation_id: conv_id.to_string(),
        conversation_type: last.session_type,
        peer_id,
        latest_msg: String::from_utf8_lossy(&last.content).into_owned(),
        latest_msg_content_type: last.content_type,
        latest_msg_send_time: last.send_time,
        unread_count: 0,
        group_at_type,
        ..Default::default()
    };
    if let Err(e) = db.upsert_conversation(&conv, unread_delta) {
        eprintln!("upsert conversation failed: {e}");
    }
}

fn handle_revoke_notification(
    db: &LocalDb,
    m: &MsgData,
    event_tx: Option<&broadcast::Sender<SdkEvent>>,
) {
    #[derive(Deserialize)]
    struct NotifyWrapper {
        detail: String,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct RevokeTips {
        #[serde(rename = "conversationID")]
        conversation_id: String,
        seq: i64,
        #[serde(rename = "revokerUserID", default)]
        revoker_user_id: String,
    }

    match serde_json::from_slice::<NotifyWrapper>(&m.content) {
        Ok(wrapper) => match serde_json::from_str::<RevokeTips>(&wrapper.detail) {
            Ok(tips) => {
                let _ = db.mark_message_revoked(
                    &tips.conversation_id,
                    tips.seq,
                    &tips.revoker_user_id,
                );
                if let Some(tx) = event_tx {
                    let _ = tx.send(SdkEvent::MsgRevoked {
                        conversation_id: tips.conversation_id,
                        seq: tips.seq,
                    });
                }
            }
            Err(e) => eprintln!("parse RevokeTips failed: {e}, detail={}", wrapper.detail),
        },
        Err(e) => eprintln!(
            "parse Revoke NotifyWrapper failed: {e}, content={}",
            String::from_utf8_lossy(&m.content)
        ),
    }
}

/// 同步好友与黑名单到本地 SQLite（优先走版本号增量同步，full 时自动全量覆盖）
pub async fn sync_friends_and_blacks(
    http: &OpenimHttpClient,
    db: &LocalDb,
    user_id: &str,
) -> Result<()> {
    let ver = db.get_version_sync("friends", user_id)?;
    let inc = http
        .get_incremental_friends(user_id, &ver.version_id, ver.version)
        .await;
    match inc {
        Ok(resp) if !resp.full => {
            if !resp.delete.is_empty() {
                db.delete_friends(&resp.delete)?;
            }
            let upserts: Vec<StoredFriend> = resp
                .insert
                .into_iter()
                .chain(resp.update)
                .map(|f| StoredFriend {
                    user_id: f.friend_user.user_id,
                    nickname: f.friend_user.nickname,
                    face_url: f.friend_user.face_url,
                    remark: f.remark,
                })
                .collect();
            db.upsert_friends(&upserts)?;
            if !resp.version_id.is_empty() {
                db.upsert_version_sync("friends", user_id, &resp.version_id, resp.version)?;
            }
        }
        Ok(resp) => {
            let friends = http.get_friend_list(user_id).await?;
            let stored_friends: Vec<StoredFriend> = friends
                .into_iter()
                .map(|f| StoredFriend {
                    user_id: f.friend_user.user_id,
                    nickname: f.friend_user.nickname,
                    face_url: f.friend_user.face_url,
                    remark: f.remark,
                })
                .collect();
            db.replace_friends(&stored_friends)?;
            if !resp.version_id.is_empty() {
                db.upsert_version_sync("friends", user_id, &resp.version_id, resp.version)?;
            }
        }
        Err(_) => {
            let friends = http.get_friend_list(user_id).await?;
            let stored_friends: Vec<StoredFriend> = friends
                .into_iter()
                .map(|f| StoredFriend {
                    user_id: f.friend_user.user_id,
                    nickname: f.friend_user.nickname,
                    face_url: f.friend_user.face_url,
                    remark: f.remark,
                })
                .collect();
            db.replace_friends(&stored_friends)?;
        }
    }

    let blacks = http.get_black_list(user_id).await?;
    let stored_blacks: Vec<StoredBlack> = blacks
        .into_iter()
        .map(|b| StoredBlack {
            user_id: b.black_user_info.user_id,
            nickname: b.black_user_info.nickname,
            face_url: b.black_user_info.face_url,
            create_time: b.create_time,
        })
        .collect();
    db.replace_blacks(&stored_blacks)?;
    Ok(())
}

/// 同步已加入群组到本地 SQLite（优先走版本号增量同步）
pub async fn sync_groups_cache(
    http: &OpenimHttpClient,
    db: &LocalDb,
    user_id: &str,
) -> Result<()> {
    let ver = db.get_version_sync("groups", user_id)?;
    let inc = http
        .get_incremental_join_groups(user_id, &ver.version_id, ver.version)
        .await;
    match inc {
        Ok(resp) if !resp.full => {
            if !resp.delete.is_empty() {
                db.delete_groups(&resp.delete)?;
            }
            let upserts: Vec<StoredGroup> = resp
                .insert
                .into_iter()
                .chain(resp.update)
                .map(|g| StoredGroup {
                    group_id: g.group_id,
                    group_name: g.group_name,
                    face_url: g.face_url,
                    member_count: g.member_count,
                    owner_user_id: g.owner_user_id,
                    notification: g.notification,
                })
                .collect();
            db.upsert_groups(&upserts)?;
            if !resp.version_id.is_empty() {
                db.upsert_version_sync("groups", user_id, &resp.version_id, resp.version)?;
            }
        }
        Ok(resp) => {
            let groups = http.get_joined_group_list(user_id).await?;
            let stored_groups: Vec<StoredGroup> = groups
                .into_iter()
                .map(|g| StoredGroup {
                    group_id: g.group_id,
                    group_name: g.group_name,
                    face_url: g.face_url,
                    member_count: g.member_count,
                    owner_user_id: g.owner_user_id,
                    notification: g.notification,
                })
                .collect();
            db.replace_groups(&stored_groups)?;
            if !resp.version_id.is_empty() {
                db.upsert_version_sync("groups", user_id, &resp.version_id, resp.version)?;
            }
        }
        Err(_) => {
            let groups = http.get_joined_group_list(user_id).await?;
            let stored_groups: Vec<StoredGroup> = groups
                .into_iter()
                .map(|g| StoredGroup {
                    group_id: g.group_id,
                    group_name: g.group_name,
                    face_url: g.face_url,
                    member_count: g.member_count,
                    owner_user_id: g.owner_user_id,
                    notification: g.notification,
                })
                .collect();
            db.replace_groups(&stored_groups)?;
        }
    }
    Ok(())
}

/// 增量同步指定群组的群成员到本地 SQLite
pub async fn sync_group_members_cache(
    http: &OpenimHttpClient,
    db: &LocalDb,
    group_id: &str,
) -> Result<()> {
    let ver = db.get_version_sync("group_members", group_id)?;
    let inc = http
        .get_incremental_group_members_batch(group_id, &ver.version_id, ver.version)
        .await;
    match inc {
        Ok(resp) if !resp.full => {
            if !resp.delete.is_empty() {
                db.delete_group_members(group_id, &resp.delete)?;
            }
            let upserts: Vec<StoredGroupMember> = resp
                .insert
                .into_iter()
                .chain(resp.update)
                .map(|m| StoredGroupMember {
                    group_id: m.group_id,
                    user_id: m.user_id,
                    role_level: m.role_level,
                    join_time: m.join_time,
                    nickname: m.nickname,
                    face_url: m.face_url,
                    mute_end_time: m.mute_end_time,
                })
                .collect();
            db.upsert_group_members(&upserts)?;
            if !resp.version_id.is_empty() {
                db.upsert_version_sync("group_members", group_id, &resp.version_id, resp.version)?;
            }
        }
        Ok(resp) => {
            let members = http.get_group_member_list(group_id, 0, 1, 200).await?;
            let stored: Vec<StoredGroupMember> = members
                .into_iter()
                .map(|m| StoredGroupMember {
                    group_id: m.group_id,
                    user_id: m.user_id,
                    role_level: m.role_level,
                    join_time: m.join_time,
                    nickname: m.nickname,
                    face_url: m.face_url,
                    mute_end_time: m.mute_end_time,
                })
                .collect();
            db.replace_group_members(group_id, &stored)?;
            if !resp.version_id.is_empty() {
                db.upsert_version_sync("group_members", group_id, &resp.version_id, resp.version)?;
            }
        }
        Err(_) => {
            let members = http.get_group_member_list(group_id, 0, 1, 200).await?;
            let stored: Vec<StoredGroupMember> = members
                .into_iter()
                .map(|m| StoredGroupMember {
                    group_id: m.group_id,
                    user_id: m.user_id,
                    role_level: m.role_level,
                    join_time: m.join_time,
                    nickname: m.nickname,
                    face_url: m.face_url,
                    mute_end_time: m.mute_end_time,
                })
                .collect();
            db.replace_group_members(group_id, &stored)?;
        }
    }
    Ok(())
}

/// 同步收到的好友申请与进群申请到本地 SQLite
pub async fn sync_requests_cache(
    http: &OpenimHttpClient,
    db: &LocalDb,
    user_id: &str,
) -> Result<()> {
    if let Ok(f_reqs) = http.get_recv_friend_application_list(user_id).await {
        let stored: Vec<StoredFriendRequest> = f_reqs
            .into_iter()
            .map(|r| StoredFriendRequest {
                from_user_id: r.from_user_id,
                from_nickname: r.from_nickname,
                from_face_url: r.from_face_url,
                to_user_id: r.to_user_id,
                to_nickname: r.to_nickname,
                to_face_url: r.to_face_url,
                handle_result: r.handle_result,
                req_msg: r.req_msg,
                create_time: r.create_time,
                handle_msg: r.handle_msg,
                handle_time: r.handle_time,
            })
            .collect();
        let _ = db.replace_friend_requests(&stored);
    }
    if let Ok(g_reqs) = http.get_recv_group_application_list(user_id).await {
        let stored: Vec<StoredGroupRequest> = g_reqs
            .into_iter()
            .map(|r| StoredGroupRequest {
                group_id: r.group_id,
                group_name: r.group_name,
                group_face_url: r.group_face_url,
                user_id: r.user_id,
                nickname: r.nickname,
                user_face_url: r.user_face_url,
                handle_result: r.handle_result,
                req_msg: r.req_msg,
                handle_msg: r.handle_msg,
                req_time: r.req_time,
                handle_time: r.handle_time,
            })
            .collect();
        let _ = db.replace_group_requests(&stored);
    }
    Ok(())
}

/// 同步服务端会话配置（置顶/免打扰/阅后即焚）到本地 SQLite
pub async fn sync_conversations_cache(
    http: &OpenimHttpClient,
    db: &LocalDb,
    user_id: &str,
) -> Result<()> {
    let convs = http.get_all_conversations(user_id).await?;
    for c in convs {
        let peer_id = if c.conversation_type == 1 {
            c.user_id
        } else {
            c.group_id
        };
        let _ = db.sync_conversation_settings(
            &c.conversation_id,
            c.conversation_type,
            &peer_id,
            c.is_pinned,
            c.recv_msg_opt,
            c.is_private_chat,
            c.burn_duration,
        );
    }
    Ok(())
}

/// 全量刷新好友、黑名单、群组、会话配置与申请记录本地缓存
pub async fn sync_all_caches(http: &OpenimHttpClient, db: &LocalDb, user_id: &str) -> Result<()> {
    let _ = sync_friends_and_blacks(http, db, user_id).await;
    let _ = sync_groups_cache(http, db, user_id).await;
    let _ = sync_requests_cache(http, db, user_id).await;
    let _ = sync_conversations_cache(http, db, user_id).await;
    Ok(())
}

fn handle_notification_msg(
    db: &Arc<LocalDb>,
    m: &MsgData,
    event_tx: &broadcast::Sender<SdkEvent>,
    self_user_id: &str,
    http: Option<&OpenimHttpClient>,
) {
    #[derive(Deserialize)]
    struct NotifyWrapper {
        #[serde(default)]
        detail: String,
    }
    #[derive(Deserialize)]
    struct ConvIdTips {
        #[serde(rename = "conversationID", default)]
        conversation_id: String,
    }

    let ct = m.content_type;
    if ct == content_type::REVOKE_NOTIFICATION {
        handle_revoke_notification(db, m, Some(event_tx));
        return;
    }

    let detail = serde_json::from_slice::<NotifyWrapper>(&m.content)
        .map(|w| w.detail)
        .unwrap_or_else(|_| String::from_utf8_lossy(&m.content).into_owned());

    if ct == content_type::HAS_READ_RECEIPT || ct == content_type::SIGNAL_HAS_READ_RECEIPT {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct MarkAsReadTips {
            #[serde(rename = "markAsReadUserID", default)]
            mark_as_read_user_id: String,
            #[serde(rename = "conversationID", default)]
            conversation_id: String,
            #[serde(default)]
            seqs: Vec<i64>,
            #[serde(default)]
            has_read_seq: i64,
        }
        if let Ok(tips) = serde_json::from_str::<MarkAsReadTips>(&detail)
            && !tips.conversation_id.is_empty()
                && tips.conversation_id.starts_with("si_")
                && tips.mark_as_read_user_id != self_user_id
            {
                let msg_ids = db
                    .mark_messages_read_local(
                        &tips.conversation_id,
                        Some(self_user_id),
                        tips.has_read_seq,
                        &tips.seqs,
                    )
                    .unwrap_or_default();
                let enriched = serde_json::json!({
                    "markAsReadUserID": tips.mark_as_read_user_id,
                    "conversationID": tips.conversation_id,
                    "seqs": tips.seqs,
                    "hasReadSeq": tips.has_read_seq,
                    "msgIDList": msg_ids,
                })
                .to_string();
                let _ = event_tx.send(SdkEvent::Notification {
                    content_type: ct,
                    detail: enriched,
                });
            }
        return;
    }

    if ct == content_type::CONVERSATION_CHANGE {
        if let Some(client) = http.cloned() {
            let db_clone = Arc::clone(db);
            let uid = self_user_id.to_string();
            let tx = event_tx.clone();
            tokio::spawn(async move {
                if let Err(e) = sync_conversations_cache(&client, &db_clone, &uid).await {
                    eprintln!("sync_conversations_cache on notification(1300) failed: {e}");
                }
                let _ = tx.send(SdkEvent::Notification {
                    content_type: ct,
                    detail,
                });
            });
        } else {
            let _ = event_tx.send(SdkEvent::Notification {
                content_type: ct,
                detail,
            });
        }
        return;
    }

    if ct == content_type::CLEAR_CONVERSATION {
        if let Ok(tips) = serde_json::from_str::<ConvIdTips>(&detail)
            && !tips.conversation_id.is_empty() {
                let _ = db.clear_conversation_messages(&tips.conversation_id);
            }
        let _ = event_tx.send(SdkEvent::Notification {
            content_type: ct,
            detail,
        });
        return;
    }

    if (1201..=1210).contains(&ct) {
        if let Some(client) = http.cloned() {
            let db_clone = Arc::clone(db);
            let uid = self_user_id.to_string();
            let tx = event_tx.clone();
            tokio::spawn(async move {
                if let Err(e) = sync_friends_and_blacks(&client, &db_clone, &uid).await {
                    eprintln!("sync_friends_and_blacks on notification({ct}) failed: {e}");
                }
                let mut emitted_details: Vec<String> = Vec::new();
                if (1201..=1203).contains(&ct) {
                    if let Ok(v) = serde_json::from_str::<serde_json::Value>(&detail)
                        && let Some(req) = v.get("request").filter(|r| r.is_object()) {
                            emitted_details.push(req.to_string());
                        }
                } else if (1204..=1210).contains(&ct)
                    && let Ok(v) = serde_json::from_str::<serde_json::Value>(&detail) {
                        let target_uids: Vec<String> = if ct == content_type::FRIEND_INFO_UPDATED {
                            v.get("userID")
                                .and_then(|s| s.as_str())
                                .map(|s| vec![s.to_string()])
                                .unwrap_or_default()
                        } else if ct == content_type::FRIENDS_INFO_UPDATE {
                            v.get("friendIDs")
                                .and_then(|arr| arr.as_array())
                                .map(|arr| {
                                    arr.iter()
                                        .filter_map(|item| item.as_str().map(str::to_string))
                                        .collect()
                                })
                                .unwrap_or_default()
                        } else {
                            let from_uid = v
                                .get("fromToUserID")
                                .and_then(|ft| ft.get("fromUserID"))
                                .and_then(|s| s.as_str())
                                .unwrap_or_default();
                            let to_uid = v
                                .get("fromToUserID")
                                .and_then(|ft| ft.get("toUserID"))
                                .and_then(|s| s.as_str())
                                .unwrap_or_default();
                            let peer = if !to_uid.is_empty() && to_uid != uid {
                                to_uid
                            } else {
                                from_uid
                            };
                            if peer.is_empty() {
                                Vec::new()
                            } else {
                                vec![peer.to_string()]
                            }
                        };
                        let friends = db_clone.list_friends().unwrap_or_default();
                        let blacks = if ct == content_type::BLACK_ADDED {
                            db_clone.list_blacks().unwrap_or_default()
                        } else {
                            Vec::new()
                        };
                        for target in target_uids
                            .into_iter()
                            .filter(|s| !s.is_empty() && s != &uid)
                        {
                            if ct == content_type::BLACK_ADDED {
                                if let Some(b) = blacks.iter().find(|b| b.user_id == target) {
                                    emitted_details.push(
                                        serde_json::json!({
                                            "userID": b.user_id,
                                            "nickname": b.nickname,
                                            "faceURL": b.face_url,
                                            "createTime": b.create_time,
                                        })
                                        .to_string(),
                                    );
                                } else {
                                    emitted_details.push(
                                        serde_json::json!({ "userID": target }).to_string(),
                                    );
                                }
                            } else if ct == content_type::FRIEND_DELETED
                                || ct == content_type::BLACK_DELETED
                            {
                                emitted_details.push(
                                    serde_json::json!({ "userID": target }).to_string(),
                                );
                            } else if let Some(f) = friends.iter().find(|f| f.user_id == target) {
                                emitted_details.push(
                                    serde_json::json!({
                                        "userID": f.user_id,
                                        "nickname": f.nickname,
                                        "faceURL": f.face_url,
                                        "remark": f.remark,
                                    })
                                    .to_string(),
                                );
                            } else {
                                emitted_details
                                    .push(serde_json::json!({ "userID": target }).to_string());
                            }

                            if ct != content_type::BLACK_ADDED && ct != content_type::BLACK_DELETED
                            {
                                let conv_id = if uid <= target {
                                    format!("si_{uid}_{target}")
                                } else {
                                    format!("si_{target}_{uid}")
                                };
                                if let Ok(convs) = db_clone
                                    .get_multiple_conversation(std::slice::from_ref(&conv_id))
                                    && !convs.is_empty() {
                                        let _ = tx.send(SdkEvent::Notification {
                                            content_type: 1,
                                            detail: conv_id,
                                        });
                                    }
                            }
                        }
                    }
                if emitted_details.is_empty() {
                    let _ = tx.send(SdkEvent::FriendChanged {
                        content_type: ct,
                        detail,
                    });
                } else {
                    for emitted_detail in emitted_details {
                        let _ = tx.send(SdkEvent::FriendChanged {
                            content_type: ct,
                            detail: emitted_detail,
                        });
                    }
                }
            });
        } else {
            let _ = event_tx.send(SdkEvent::FriendChanged {
                content_type: ct,
                detail,
            });
        }
        return;
    }

    if (1501..=1520).contains(&ct) {
        if let Some(client) = http.cloned() {
            let db_clone = Arc::clone(db);
            let uid = self_user_id.to_string();
            let tx = event_tx.clone();
            tokio::spawn(async move {
                if let Err(e) = sync_groups_cache(&client, &db_clone, &uid).await {
                    eprintln!("sync_groups_cache on notification({ct}) failed: {e}");
                }
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(&detail)
                    && let Some(g) = v.get("group").filter(|g| g.is_object()) {
                        let gid = g
                            .get("groupID")
                            .and_then(|s| s.as_str())
                            .unwrap_or_default()
                            .to_string();
                        if !gid.is_empty() {
                            let self_left_group = ct == content_type::GROUP_DISMISSED
                                || (ct == content_type::MEMBER_QUIT
                                    && v.get("quitUser")
                                        .and_then(|u| u.get("userID"))
                                        .and_then(|s| s.as_str())
                                        == Some(uid.as_str()))
                                || (ct == content_type::MEMBER_KICKED
                                    && v.get("kickedUserList")
                                        .and_then(|arr| arr.as_array())
                                        .map(|arr| {
                                            arr.iter().any(|u| {
                                                u.get("userID").and_then(|s| s.as_str())
                                                    == Some(uid.as_str())
                                            })
                                        })
                                        .unwrap_or(false));
                            if self_left_group {
                                let _ = db_clone.delete_groups(std::slice::from_ref(&gid));
                            } else {
                                let stored = StoredGroup {
                                    group_id: gid,
                                    group_name: g
                                        .get("groupName")
                                        .and_then(|s| s.as_str())
                                        .unwrap_or_default()
                                        .to_string(),
                                    face_url: g
                                        .get("faceURL")
                                        .and_then(|s| s.as_str())
                                        .unwrap_or_default()
                                        .to_string(),
                                    member_count: g
                                        .get("memberCount")
                                        .and_then(|n| n.as_u64())
                                        .unwrap_or(0)
                                        as u32,
                                    owner_user_id: g
                                        .get("ownerUserID")
                                        .and_then(|s| s.as_str())
                                        .unwrap_or_default()
                                        .to_string(),
                                    notification: g
                                        .get("notification")
                                        .and_then(|s| s.as_str())
                                        .unwrap_or_default()
                                        .to_string(),
                                };
                                let _ = db_clone.upsert_groups(&[stored]);
                            }
                            if matches!(
                                ct,
                                content_type::MEMBER_QUIT
                                    | content_type::GROUP_OWNER_TRANSFERRED
                                    | content_type::MEMBER_KICKED
                                    | content_type::MEMBER_INVITED
                                    | content_type::MEMBER_ENTER
                            ) {
                                let _ = tx.send(SdkEvent::GroupChanged {
                                    content_type: content_type::GROUP_INFO_SET,
                                    detail: g.to_string(),
                                });
                            }
                        }
                    }
                let (emitted_details, conv_ids) =
                    normalize_group_event_details(ct, &detail, &db_clone);
                for cid in conv_ids {
                    if let Ok(convs) = db_clone.get_multiple_conversation(std::slice::from_ref(&cid))
                        && !convs.is_empty() {
                            let _ = tx.send(SdkEvent::Notification {
                                content_type: 1,
                                detail: cid,
                            });
                        }
                }
                if emitted_details.is_empty() {
                    let _ = tx.send(SdkEvent::GroupChanged {
                        content_type: ct,
                        detail,
                    });
                } else {
                    for emitted_detail in emitted_details {
                        let _ = tx.send(SdkEvent::GroupChanged {
                            content_type: ct,
                            detail: emitted_detail,
                        });
                    }
                }
            });
        } else {
            let _ = event_tx.send(SdkEvent::GroupChanged {
                content_type: ct,
                detail,
            });
        }
        return;
    }

    if ct == content_type::STREAM_MSG_NOTIFICATION {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct StreamTips {
            #[serde(rename = "conversationID", default)]
            conversation_id: String,
            #[serde(rename = "clientMsgID", default)]
            client_msg_id: String,
            #[serde(default)]
            start_index: i64,
            #[serde(default)]
            packets: Vec<String>,
            #[serde(default)]
            end: bool,
        }
        if let Ok(tips) = serde_json::from_str::<StreamTips>(&detail) {
            let _ = event_tx.send(SdkEvent::StreamMsg {
                conversation_id: tips.conversation_id,
                client_msg_id: tips.client_msg_id,
                start_index: tips.start_index,
                packets: tips.packets,
                end: tips.end,
            });
        }
        return;
    }

    let _ = event_tx.send(SdkEvent::Notification {
        content_type: ct,
        detail,
    });
}

fn normalize_group_event_details(
    ct: i32,
    detail: &str,
    db: &LocalDb,
) -> (Vec<String>, Vec<String>) {
    let Ok(v) = serde_json::from_str::<serde_json::Value>(detail) else {
        return (Vec::new(), Vec::new());
    };
    let group_obj = v.get("group").and_then(|g| g.as_object());
    let group_id = v
        .get("groupID")
        .and_then(|s| s.as_str())
        .or_else(|| group_obj.and_then(|g| g.get("groupID")?.as_str()))
        .unwrap_or_default()
        .to_string();
    let conv_ids = if group_id.is_empty() {
        Vec::new()
    } else {
        vec![format!("sg_{group_id}")]
    };

    let mut emitted = Vec::new();
    match ct {
        // GroupInfo events
        content_type::GROUP_CREATED
        | content_type::GROUP_INFO_SET
        | content_type::GROUP_DISMISSED
        | content_type::GROUP_MUTED
        | content_type::GROUP_CANCEL_MUTED
        | content_type::GROUP_INFO_SET_ANNOUNCEMENT
        | content_type::GROUP_INFO_SET_NAME => {
            if let Some(g) = v.get("group").filter(|g| g.is_object()) {
                emitted.push(g.to_string());
            } else if !group_id.is_empty()
                && let Ok(groups) = db.list_groups()
                    && let Some(g) = groups.into_iter().find(|g| g.group_id == group_id) {
                        emitted.push(
                            serde_json::json!({
                                "groupID": g.group_id,
                                "groupName": g.group_name,
                                "faceURL": g.face_url,
                                "memberCount": g.member_count,
                                "ownerUserID": g.owner_user_id,
                                "notification": g.notification,
                            })
                            .to_string(),
                        );
                    }
        }
        // GroupMembersInfo events
        content_type::MEMBER_QUIT
        | content_type::GROUP_OWNER_TRANSFERRED
        | content_type::MEMBER_KICKED
        | content_type::MEMBER_INVITED
        | content_type::MEMBER_ENTER
        | content_type::GROUP_MEMBER_MUTED
        | content_type::GROUP_MEMBER_CANCEL_MUTED
        | content_type::GROUP_MEMBER_INFO_SET
        | content_type::GROUP_MEMBER_SET_TO_ADMIN
        | content_type::GROUP_MEMBER_SET_TO_ORDINARY => {
            let mut members: Vec<serde_json::Value> = Vec::new();
            for list_key in ["kickedUserList", "invitedUserList"] {
                if let Some(arr) = v.get(list_key).and_then(|a| a.as_array()) {
                    for item in arr {
                        if item.is_object() {
                            members.push(item.clone());
                        }
                    }
                }
            }
            for obj_key in [
                "member",
                "entrantUser",
                "quitUser",
                "mutedUser",
                "changedUser",
                "newGroupOwner",
            ] {
                if let Some(obj) = v.get(obj_key).filter(|o| o.is_object()) {
                    members.push(obj.clone());
                }
            }
            for mut m in members {
                if let Some(map) = m.as_object_mut()
                    && !group_id.is_empty() && !map.contains_key("groupID") {
                        map.insert(
                            "groupID".to_string(),
                            serde_json::Value::String(group_id.clone()),
                        );
                    }
                emitted.push(m.to_string());
            }
        }
        // GroupApplicationInfo events (1503, 1505, 1506)
        content_type::JOIN_GROUP_APPLICATION
        | content_type::GROUP_APPLICATION_ACCEPTED
        | content_type::GROUP_APPLICATION_REJECTED => {
            if let Some(mut map) = v.as_object().cloned() {
                if let Some(g) = group_obj {
                    if !map.contains_key("groupID")
                        && let Some(id) = g.get("groupID") {
                            map.insert("groupID".to_string(), id.clone());
                        }
                    if !map.contains_key("groupName")
                        && let Some(name) = g.get("groupName") {
                            map.insert("groupName".to_string(), name.clone());
                        }
                    if !map.contains_key("groupFaceURL")
                        && let Some(face) = g.get("faceURL") {
                            map.insert("groupFaceURL".to_string(), face.clone());
                        }
                }
                emitted.push(serde_json::Value::Object(map).to_string());
            }
        }
        _ => {}
    }

    (emitted, conv_ids)
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let should_stop = handle_binary_msg(err_frame, &pending, &db, &tx, "u1", None, None);
        assert!(should_stop);
        assert!(matches!(rx.try_recv().unwrap(), SdkEvent::UserTokenExpired));
    }

    #[test]
    fn push_notification_msgs_handles_revoke() {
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
    fn general_ws_resp_handles_null_strings() {
        let json = br#"{"reqIdentifier":1003,"errCode":0,"errMsg":null,"msgIncr":"1","operationID":null,"data":null}"#;
        let resp: GeneralWsResp = serde_json::from_slice(json).unwrap();
        assert_eq!(resp.req_identifier, 1003);
        assert_eq!(resp.err_msg, "");
        assert_eq!(resp.operation_id, "");
        assert_eq!(resp.data, "");
    }
}
