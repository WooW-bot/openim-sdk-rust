use std::sync::{Arc, OnceLock};

use anyhow::Result;
use flutter_rust_bridge::frb;
use openim_core::auth::get_user_token;
use openim_core::db::{LocalDb, StoredConversation, StoredMessage};
use openim_core::ws::{Platform, SdkEvent, WsClient, connect};
use tokio::sync::RwLock;

use crate::frb_generated::StreamSink;

struct SdkState {
    client: Option<WsClient>,
    db: Option<Arc<LocalDb>>,
}

static STATE: OnceLock<RwLock<SdkState>> = OnceLock::new();

fn state() -> &'static RwLock<SdkState> {
    STATE.get_or_init(|| {
        RwLock::new(SdkState {
            client: None,
            db: None,
        })
    })
}

/// 暴露给 Flutter 的消息结构（纯值类型，FRB 会自动生成对应的 Dart class）
pub struct FfiMessage {
    pub conversation_id: String,
    pub seq: i64,
    pub server_msg_id: String,
    pub send_id: String,
    pub content_type: i32,
    pub content: String,
    pub send_time: i64,
}

impl From<StoredMessage> for FfiMessage {
    fn from(m: StoredMessage) -> Self {
        Self {
            conversation_id: m.conversation_id,
            seq: m.seq,
            server_msg_id: m.server_msg_id,
            send_id: m.send_id,
            content_type: m.content_type,
            content: m.content,
            send_time: m.send_time,
        }
    }
}

pub struct FfiConversation {
    pub conversation_id: String,
    pub conversation_type: i32,
    pub peer_id: String,
    pub latest_msg: String,
    pub latest_msg_send_time: i64,
    pub unread_count: i64,
}

impl From<StoredConversation> for FfiConversation {
    fn from(c: StoredConversation) -> Self {
        Self {
            conversation_id: c.conversation_id,
            conversation_type: c.conversation_type,
            peer_id: c.peer_id,
            latest_msg: c.latest_msg,
            latest_msg_send_time: c.latest_msg_send_time,
            unread_count: c.unread_count,
        }
    }
}

/// 暴露给 Flutter 的事件枚举（FRB 会自动生成 Dart sealed class）
pub enum FfiEvent {
    Connected,
    Disconnected { reason: String },
    NewMessage { msg: FfiMessage },
}

/// 初始化全局 tokio 运行时（FRB 会自动在后台调用）
#[frb(init)]
pub fn init_app() {
    flutter_rust_bridge::setup_default_user_utils();
}

/// 1. 登录并连接本地服务端
pub async fn login_and_connect(
    api_addr: String,
    ws_addr: String,
    user_id: String,
    db_path: String,
) -> Result<()> {
    let platform = Platform::Linux;
    let token = get_user_token(&api_addr, "openIM123", "imAdmin", &user_id, platform).await?;
    let db = Arc::new(LocalDb::open(&db_path)?);
    let client = connect(&ws_addr, &user_id, &token, platform, Arc::clone(&db)).await?;

    let mut guard = state().write().await;
    guard.client = Some(client);
    guard.db = Some(db);
    Ok(())
}

/// 2. 订阅事件流（在 Dart 侧直接得到一个 Stream<FfiEvent>）
pub async fn listen_events(sink: StreamSink<FfiEvent>) -> Result<()> {
    let mut rx = {
        let guard = state().read().await;
        let client = guard
            .client
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
        client.subscribe()
    };

    while let Ok(ev) = rx.recv().await {
        let ffi_ev = match ev {
            SdkEvent::Connected => FfiEvent::Connected,
            SdkEvent::Disconnected(reason) => FfiEvent::Disconnected { reason },
            SdkEvent::NewMessage(msg) => FfiEvent::NewMessage { msg: msg.into() },
        };
        if sink.add(ffi_ev).is_err() {
            break; // Flutter 页面关闭订阅时退出
        }
    }
    Ok(())
}

/// 3. 发送单聊文本消息，返回服务端生成的 server_msg_id
pub async fn send_text(recv_id: String, text: String) -> Result<String> {
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client.send_text_message(&recv_id, &text).await?;
    Ok(resp.server_msg_id)
}

pub async fn sync_and_list(conversation_id: String, limit: i64) -> Result<Vec<FfiMessage>> {
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let db = guard
        .db
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("db not initialized"))?;

    client.sync_messages().await?;
    let list = db.list_messages(&conversation_id, limit)?;
    Ok(list.into_iter().map(FfiMessage::from).collect())
}

/// 5. 同步最新消息并返回本地会话列表
pub async fn list_conversations() -> Result<Vec<FfiConversation>> {
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let db = guard
        .db
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("db not initialized"))?;

    client.sync_messages().await?;
    let list = db.list_conversations()?;
    Ok(list.into_iter().map(FfiConversation::from).collect())
}

/// 6. 清零指定会话的未读数
pub async fn mark_conversation_read(conversation_id: String) -> Result<()> {
    let guard = state().read().await;
    let db = guard
        .db
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("db not initialized"))?;
    db.clear_unread(&conversation_id)?;
    Ok(())
}
