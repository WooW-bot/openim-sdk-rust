use std::sync::{Arc, OnceLock};

use crate::frb_generated::StreamSink;
use anyhow::Result;
use flutter_rust_bridge::frb;
use openim_core::auth::get_user_token;
use openim_core::db::{LocalDb, StoredConversation, StoredMessage};
use openim_core::http::{GroupProfile, OpenimHttpClient, UserProfile};
use openim_core::ws::{Platform, SdkEvent, WsClient, connect};
use std::collections::HashMap;
use tokio::sync::RwLock;

struct SdkState {
    client: Option<WsClient>,
    db: Option<Arc<LocalDb>>,
    http: Option<OpenimHttpClient>,
    user_id: Option<String>,
}

static STATE: OnceLock<RwLock<SdkState>> = OnceLock::new();

fn state() -> &'static RwLock<SdkState> {
    STATE.get_or_init(|| {
        RwLock::new(SdkState {
            client: None,
            db: None,
            http: None,
            user_id: None,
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
    pub peer_nickname: String,
    pub peer_face_url: String,
    pub latest_msg: String,
    pub latest_msg_content_type: i32,
    pub latest_msg_send_time: i64,
    pub unread_count: i64,
}

pub struct FfiFriend {
    pub user_id: String,
    pub nickname: String,
    pub face_url: String,
    pub remark: String,
}

/// 暴露给 Flutter 的群组信息
pub struct FfiGroup {
    pub group_id: String,
    pub group_name: String,
    pub face_url: String,
    pub member_count: u32,
}

impl From<StoredConversation> for FfiConversation {
    fn from(c: StoredConversation) -> Self {
        Self {
            conversation_id: c.conversation_id,
            conversation_type: c.conversation_type,
            peer_id: c.peer_id,
            peer_nickname: String::new(),
            peer_face_url: String::new(),
            latest_msg: c.latest_msg,
            latest_msg_content_type: c.latest_msg_content_type,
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
    MsgRevoked { conversation_id: String, seq: i64 },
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
    let http = OpenimHttpClient::new(&api_addr, Some(token.clone()))?;
    let db = Arc::new(LocalDb::open(&db_path)?);
    let client = connect(&ws_addr, &user_id, &token, platform, Arc::clone(&db)).await?;

    let mut guard = state().write().await;
    guard.client = Some(client);
    guard.db = Some(db);
    guard.http = Some(http);
    guard.user_id = Some(user_id);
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
            SdkEvent::MsgRevoked {
                conversation_id,
                seq,
            } => FfiEvent::MsgRevoked {
                conversation_id,
                seq,
            },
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
    let (list, http) = {
        let guard = state().read().await;
        let client = guard
            .client
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
        let db = guard
            .db
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("db not initialized"))?;
        let http = guard.http.clone();

        client.sync_messages().await?;
        (db.list_conversations()?, http)
    };

    let mut result: Vec<FfiConversation> = list.into_iter().map(FfiConversation::from).collect();

    // 收集所有单聊的 peer_id，一次性批量查出昵称和头像
    if let Some(http) = http {
        let peer_ids: Vec<String> = result
            .iter()
            .filter(|c| c.conversation_type == 1 && !c.peer_id.is_empty())
            .map(|c| c.peer_id.clone())
            .collect();
        if !peer_ids.is_empty() {
            if let Ok(users) = http.get_users_info(&peer_ids).await {
                let map: HashMap<String, UserProfile> =
                    users.into_iter().map(|u| (u.user_id.clone(), u)).collect();
                for c in &mut result {
                    if c.conversation_type == 1 {
                        if let Some(u) = map.get(&c.peer_id) {
                            c.peer_nickname = u.nickname.clone();
                            c.peer_face_url = u.face_url.clone();
                        }
                    }
                }
            }
        }
        // 收集所有群聊的 peer_id（即 group_id），批量查出群名和群头像
        let group_ids: Vec<String> = result
            .iter()
            .filter(|c| c.conversation_type == 3 && !c.peer_id.is_empty())
            .map(|c| c.peer_id.clone())
            .collect();
        if !group_ids.is_empty() {
            if let Ok(groups) = http.get_groups_info(&group_ids).await {
                let map: HashMap<String, GroupProfile> = groups
                    .into_iter()
                    .map(|g| (g.group_id.clone(), g))
                    .collect();
                for c in &mut result {
                    if c.conversation_type == 3 {
                        if let Some(g) = map.get(&c.peer_id) {
                            c.peer_nickname = g.group_name.clone();
                            c.peer_face_url = g.face_url.clone();
                        }
                    }
                }
            }
        }
    }

    Ok(result)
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

/// 7. 获取好友列表
pub async fn get_friend_list() -> Result<Vec<FfiFriend>> {
    let (http, user_id) = {
        let guard = state().read().await;
        let http = guard
            .http
            .clone()
            .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
        let user_id = guard
            .user_id
            .clone()
            .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
        (http, user_id)
    };

    let friends = http.get_friend_list(&user_id).await?;
    Ok(friends
        .into_iter()
        .map(|f| FfiFriend {
            user_id: f.friend_user.user_id,
            nickname: f.friend_user.nickname,
            face_url: f.friend_user.face_url,
            remark: f.remark,
        })
        .collect())
}

/// 8. 发送群聊文本消息，返回服务端生成的 server_msg_id
pub async fn send_group_text(group_id: String, text: String) -> Result<String> {
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client.send_group_text_message(&group_id, &text).await?;
    Ok(resp.server_msg_id)
}

/// 9. 获取已加入的群列表
pub async fn get_joined_groups() -> Result<Vec<FfiGroup>> {
    let (http, user_id) = {
        let guard = state().read().await;
        let http = guard
            .http
            .clone()
            .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
        let user_id = guard
            .user_id
            .clone()
            .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
        (http, user_id)
    };

    let groups = http.get_joined_group_list(&user_id).await?;
    Ok(groups
        .into_iter()
        .map(|g| FfiGroup {
            group_id: g.group_id,
            group_name: g.group_name,
            face_url: g.face_url,
            member_count: g.member_count,
        })
        .collect())
}

/// 10. 撤回指定消息
pub async fn revoke_message(conversation_id: String, seq: i64) -> Result<()> {
    let (http, db, user_id) = {
        let guard = state().read().await;
        let http = guard
            .http
            .clone()
            .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
        let db = guard
            .db
            .clone()
            .ok_or_else(|| anyhow::anyhow!("db not initialized"))?;
        let user_id = guard
            .user_id
            .clone()
            .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
        (http, db, user_id)
    };

    http.revoke_msg(&user_id, &conversation_id, seq).await?;
    db.mark_message_revoked(&conversation_id, seq, &user_id)?;
    Ok(())
}

/// 11. 上传本地图片并发送图片消息（支持单聊 1 和群聊 3）
pub async fn send_picture(
    conversation_type: i32,
    target_id: String,
    file_path: String,
) -> Result<String> {
    let (http, user_id) = {
        let guard = state().read().await;
        let http = guard
            .http
            .clone()
            .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
        let user_id = guard
            .user_id
            .clone()
            .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
        // 注意：下面要 await，所以先把 client 需要的字段或整个调用安排好；
        // 这里我们持读锁时不能跨 await 把 guard 带出去，如果 WsClient 没有 Clone，
        // 可以直接在下面重新获取读锁，或者先完成 upload_file 再拿锁发消息！
        (http, user_id)
    };

    let bytes = std::fs::read(&file_path)?;
    let path_obj = std::path::Path::new(&file_path);
    let file_name = path_obj
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("image.png");
    let mime = match path_obj
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())
        .as_deref()
    {
        Some("jpg" | "jpeg") => "image/jpeg",
        Some("gif") => "image/gif",
        Some("webp") => "image/webp",
        _ => "image/png",
    };

    // 1. 先上传图片拿到 URL（不占用全局状态锁）
    let url = http.upload_file(&user_id, file_name, mime, &bytes).await?;
    // 2. 再发 WebSocket 图片消息
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client
        .send_picture_message(
            conversation_type,
            &target_id,
            &url,
            bytes.len() as i64,
            mime,
        )
        .await?;
    Ok(resp.server_msg_id)
}
