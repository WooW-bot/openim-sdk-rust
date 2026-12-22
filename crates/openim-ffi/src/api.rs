use std::sync::{Arc, OnceLock};

use crate::frb_generated::StreamSink;
use anyhow::Result;
use flutter_rust_bridge::frb;
use openim_core::auth::get_user_token;
use openim_core::db::{
    LocalDb, StoredConversation, StoredFriend, StoredGroup, StoredGroupMember, StoredMessage,
    StoredUser,
};
use openim_core::http::{
    FriendRequestInfo, GroupMemberProfile, GroupProfile, GroupRequestInfo, OpenimHttpClient,
    UserProfile,
};
use openim_core::message::{
    AdvancedTextElem, AtTextElem, CardElem, CustomElem, FaceElem, FileElem, LocationElem,
    MergeElem, PictureBaseInfo, PictureElem, QuoteElem, SoundElem, TextElem, VideoElem,
    build_quoted_msg, content_type,
};
use openim_core::ws::{
    LoginStatus, OfflinePushParam, Platform, SdkEvent, WsClient, connect_with_http,
    sync_all_caches, sync_conversations_cache, sync_group_members_cache,
};
use std::collections::HashMap;
use tokio::sync::RwLock;

struct SdkState {
    client: Option<WsClient>,
    db: Option<Arc<LocalDb>>,
    http: Option<OpenimHttpClient>,
    user_id: Option<String>,
    api_addr: Option<String>,
    ws_addr: Option<String>,
    db_path: Option<String>,
    platform_id: i32,
    login_status: LoginStatus,
}

static STATE: OnceLock<RwLock<SdkState>> = OnceLock::new();

fn state() -> &'static RwLock<SdkState> {
    STATE.get_or_init(|| {
        RwLock::new(SdkState {
            client: None,
            db: None,
            http: None,
            user_id: None,
            api_addr: None,
            ws_addr: None,
            db_path: None,
            platform_id: 7,
            login_status: LoginStatus::Logout,
        })
    })
}

/// 暴露给 Flutter 的消息结构（纯值类型，FRB 会自动生成对应的 Dart class）
pub struct FfiMessage {
    pub conversation_id: String,
    pub seq: i64,
    pub server_msg_id: String,
    pub client_msg_id: String,
    pub send_id: String,
    pub content_type: i32,
    pub content: String,
    pub send_time: i64,
    pub status: i32,
    pub local_ex: String,
}

impl From<StoredMessage> for FfiMessage {
    fn from(m: StoredMessage) -> Self {
        Self {
            conversation_id: m.conversation_id,
            seq: m.seq,
            server_msg_id: m.server_msg_id,
            client_msg_id: m.client_msg_id,
            send_id: m.send_id,
            content_type: m.content_type,
            content: m.content,
            send_time: m.send_time,
            status: m.status,
            local_ex: m.local_ex,
        }
    }
}

/// 两段式发送：Create*Message 返回的草稿消息
pub struct FfiDraftMessage {
    pub client_msg_id: String,
    pub content_type: i32,
    pub content: String,
    pub send_time: i64,
}

/// 离线推送参数
pub struct FfiOfflinePushInfo {
    pub title: String,
    pub desc: String,
    pub ex: String,
    pub ios_push_sound: String,
    pub ios_badge_count: bool,
    pub signal_info: String,
}

/// 高级历史消息查询结果
pub struct FfiAdvancedHistoryResult {
    pub message_list: Vec<FfiMessage>,
    pub last_min_seq: i64,
    pub is_end: bool,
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
    pub is_pinned: bool,
    pub recv_msg_opt: i32,
    pub draft_text: String,
    pub draft_text_time: i64,
    pub is_private_chat: bool,
    pub burn_duration: i32,
    pub group_at_type: i32,
}

/// 暴露给 Flutter 的用户在线状态
pub struct FfiUserStatus {
    pub user_id: String,
    pub status: i32, // 0=离线, 1=在线
    pub platform_ids: Vec<i32>,
}

/// 暴露给 Flutter 的会话免打扰状态项
pub struct FfiConvRecvOpt {
    pub conversation_id: String,
    pub recv_msg_opt: i32,
}

pub struct FfiFriend {
    pub user_id: String,
    pub nickname: String,
    pub face_url: String,
    pub remark: String,
}

/// 暴露给 Flutter 的用户资料
pub struct FfiUserProfile {
    pub user_id: String,
    pub nickname: String,
    pub face_url: String,
    pub ex: String,
    pub global_recv_msg_opt: i32,
}

impl From<UserProfile> for FfiUserProfile {
    fn from(u: UserProfile) -> Self {
        Self {
            user_id: u.user_id,
            nickname: u.nickname,
            face_url: u.face_url,
            ex: u.ex,
            global_recv_msg_opt: u.global_recv_msg_opt,
        }
    }
}

/// 暴露给 Flutter 的好友申请记录
pub struct FfiFriendApplication {
    pub from_user_id: String,
    pub from_nickname: String,
    pub from_face_url: String,
    pub to_user_id: String,
    pub to_nickname: String,
    pub to_face_url: String,
    pub handle_result: i32,
    pub req_msg: String,
    pub create_time: i64,
    pub handle_msg: String,
    pub handle_time: i64,
}

impl From<FriendRequestInfo> for FfiFriendApplication {
    fn from(r: FriendRequestInfo) -> Self {
        Self {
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
        }
    }
}

/// 暴露给 Flutter 的黑名单用户信息
pub struct FfiBlackInfo {
    pub user_id: String,
    pub nickname: String,
    pub face_url: String,
    pub create_time: i64,
}

/// 暴露给 Flutter 的群组信息
pub struct FfiGroup {
    pub group_id: String,
    pub group_name: String,
    pub face_url: String,
    pub member_count: u32,
    pub owner_user_id: String,
    pub notification: String,
    pub status: i32,
}

impl From<GroupProfile> for FfiGroup {
    fn from(g: GroupProfile) -> Self {
        Self {
            group_id: g.group_id,
            group_name: g.group_name,
            face_url: g.face_url,
            member_count: g.member_count,
            owner_user_id: g.owner_user_id,
            notification: g.notification,
            status: g.status,
        }
    }
}

/// 暴露给 Flutter 的群成员信息
pub struct FfiGroupMember {
    pub group_id: String,
    pub user_id: String,
    pub role_level: i32,
    pub join_time: i64,
    pub nickname: String,
    pub face_url: String,
    pub mute_end_time: i64,
    pub join_source: i32,
    pub inviter_user_id: String,
}

impl From<GroupMemberProfile> for FfiGroupMember {
    fn from(m: GroupMemberProfile) -> Self {
        Self {
            group_id: m.group_id,
            user_id: m.user_id,
            role_level: m.role_level,
            join_time: m.join_time,
            nickname: m.nickname,
            face_url: m.face_url,
            mute_end_time: m.mute_end_time,
            join_source: m.join_source,
            inviter_user_id: m.inviter_user_id,
        }
    }
}

/// 暴露给 Flutter 的进群申请记录
pub struct FfiGroupApplication {
    pub group_id: String,
    pub group_name: String,
    pub group_face_url: String,
    pub user_id: String,
    pub nickname: String,
    pub user_face_url: String,
    pub handle_result: i32,
    pub req_msg: String,
    pub handle_msg: String,
    pub req_time: i64,
    pub handle_time: i64,
}

impl From<GroupRequestInfo> for FfiGroupApplication {
    fn from(r: GroupRequestInfo) -> Self {
        Self {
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
        }
    }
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
            is_pinned: c.is_pinned,
            recv_msg_opt: c.recv_msg_opt,
            draft_text: c.draft_text,
            draft_text_time: c.draft_text_time,
            is_private_chat: c.is_private_chat,
            burn_duration: c.burn_duration,
            group_at_type: c.group_at_type,
        }
    }
}

/// 暴露给 Flutter 的事件枚举（FRB 会自动生成 Dart sealed class）
pub enum FfiEvent {
    Connected,
    Disconnected { reason: String },
    KickedOffline,
    UserTokenExpired,
    NewMessage { msg: FfiMessage },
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

/// 初始化全局 tokio 运行时（FRB 会自动在后台调用）
#[frb(init)]
pub fn init_app() {
    flutter_rust_bridge::setup_default_user_utils();
}

/// 1. 开发快捷登录（通过 admin secret 获取 token 并建连）
pub async fn login_and_connect(
    api_addr: String,
    ws_addr: String,
    user_id: String,
    db_path: String,
) -> Result<()> {
    let platform = Platform::Linux;
    {
        let mut guard = state().write().await;
        if let Some(old) = guard.client.take() {
            old.close();
        }
        guard.login_status = LoginStatus::Logging;
    }

    let token = match get_user_token(&api_addr, "openIM123", "imAdmin", &user_id, platform).await {
        Ok(t) => t,
        Err(e) => {
            state().write().await.login_status = LoginStatus::Logout;
            return Err(e);
        }
    };
    login_with_token(api_addr, ws_addr, user_id, token, platform as i32, db_path).await
}

/// 1b. 生产环境登录（使用业务服务端下发的 token 直接建连）
pub async fn login_with_token(
    api_addr: String,
    ws_addr: String,
    user_id: String,
    token: String,
    platform_id: i32,
    db_path: String,
) -> Result<()> {
    let platform = match platform_id {
        1 => Platform::Ios,
        2 => Platform::Android,
        3 => Platform::Windows,
        4 => Platform::Osx,
        5 => Platform::Web,
        7 => Platform::Linux,
        8 => Platform::AndroidPad,
        9 => Platform::IPad,
        11 => Platform::HarmonyOs,
        _ => Platform::Linux,
    };

    {
        let mut guard = state().write().await;
        if let Some(old) = guard.client.take() {
            old.close();
        }
        guard.login_status = LoginStatus::Logging;
    }

    let res: Result<(OpenimHttpClient, Arc<LocalDb>, WsClient)> = async {
        let http = OpenimHttpClient::new(&api_addr, Some(token.clone()))?;
        let db = Arc::new(LocalDb::open(&db_path)?);
        let client = connect_with_http(
            &ws_addr,
            &user_id,
            &token,
            platform,
            Arc::clone(&db),
            Some(http.clone()),
        )
        .await?;
        Ok((http, db, client))
    }
    .await;

    let mut guard = state().write().await;
    match res {
        Ok((http, db, client)) => {
            let http_warm = http.clone();
            let db_warm = Arc::clone(&db);
            let uid_warm = user_id.clone();
            tokio::spawn(async move {
                let _ = sync_all_caches(&http_warm, &db_warm, &uid_warm).await;
            });

            guard.client = Some(client);
            guard.db = Some(db);
            guard.http = Some(http);
            guard.user_id = Some(user_id);
            guard.api_addr = Some(api_addr);
            guard.ws_addr = Some(ws_addr);
            guard.db_path = Some(db_path);
            guard.platform_id = platform_id;
            guard.login_status = LoginStatus::Logged;
            Ok(())
        }
        Err(e) => {
            guard.login_status = LoginStatus::Logout;
            Err(e)
        }
    }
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
            SdkEvent::KickedOffline => {
                let mut guard = state().write().await;
                if let Some(client) = guard.client.take() {
                    client.close();
                }
                guard.login_status = LoginStatus::Logout;
                FfiEvent::KickedOffline
            }
            SdkEvent::UserTokenExpired => {
                let mut guard = state().write().await;
                if let Some(client) = guard.client.take() {
                    client.close();
                }
                guard.login_status = LoginStatus::Logout;
                FfiEvent::UserTokenExpired
            }
            SdkEvent::FriendChanged {
                content_type,
                detail,
            } => FfiEvent::FriendChanged {
                content_type,
                detail,
            },
            SdkEvent::GroupChanged {
                content_type,
                detail,
            } => FfiEvent::GroupChanged {
                content_type,
                detail,
            },
            SdkEvent::Notification {
                content_type,
                detail,
            } => FfiEvent::Notification {
                content_type,
                detail,
            },
            SdkEvent::UserOnlineStatusChanged {
                user_id,
                platform_ids,
            } => FfiEvent::UserOnlineStatusChanged {
                user_id,
                platform_ids,
            },
            SdkEvent::StreamMsg {
                conversation_id,
                client_msg_id,
                start_index,
                packets,
                end,
            } => FfiEvent::StreamMsg {
                conversation_id,
                client_msg_id,
                start_index,
                packets,
                end,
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
    enrich_conversations(&mut result, http.as_ref()).await;
    Ok(result)
}

async fn enrich_conversations(result: &mut [FfiConversation], http: Option<&OpenimHttpClient>) {
    let Some(http) = http else { return };
    // 收集所有单聊的 peer_id，一次性批量查出昵称和头像
    let peer_ids: Vec<String> = result
        .iter()
        .filter(|c| c.conversation_type == 1 && !c.peer_id.is_empty())
        .map(|c| c.peer_id.clone())
        .collect();
    if !peer_ids.is_empty() {
        let friend_map: HashMap<String, StoredFriend> = match get_db().await {
            Ok(db) => db
                .list_friends()
                .unwrap_or_default()
                .into_iter()
                .map(|f| (f.user_id.clone(), f))
                .collect(),
            Err(_) => HashMap::new(),
        };
        if let Ok(users) = http.get_users_info(&peer_ids).await {
            let map: HashMap<String, UserProfile> =
                users.into_iter().map(|u| (u.user_id.clone(), u)).collect();
            for c in result.iter_mut() {
                if c.conversation_type == 1 {
                    if let Some(u) = map.get(&c.peer_id) {
                        c.peer_nickname = u.nickname.clone();
                        c.peer_face_url = u.face_url.clone();
                    }
                    if let Some(f) = friend_map.get(&c.peer_id) {
                        if !f.remark.is_empty() {
                            c.peer_nickname = f.remark.clone();
                        }
                        if c.peer_face_url.is_empty() && !f.face_url.is_empty() {
                            c.peer_face_url = f.face_url.clone();
                        }
                    }
                }
            }
        }
    }
    // 收集所有群聊的 peer_id（即 group_id），批量查出群名和群头像
    let group_ids: Vec<String> = result
        .iter()
        .filter(|c| (c.conversation_type == 2 || c.conversation_type == 3) && !c.peer_id.is_empty())
        .map(|c| c.peer_id.clone())
        .collect();
    if !group_ids.is_empty()
        && let Ok(groups) = http.get_groups_info(&group_ids).await {
            let map: HashMap<String, GroupProfile> =
                groups.into_iter().map(|g| (g.group_id.clone(), g)).collect();
            for c in result.iter_mut() {
                if (c.conversation_type == 2 || c.conversation_type == 3)
                    && let Some(g) = map.get(&c.peer_id) {
                        c.peer_nickname = g.group_name.clone();
                        c.peer_face_url = g.face_url.clone();
                    }
            }
        }
}

/// 6. 清零指定会话的未读数
pub async fn mark_conversation_read(conversation_id: String) -> Result<()> {
    let (http, db, user_id) = {
        let guard = state().read().await;
        let db = guard
            .db
            .clone()
            .ok_or_else(|| anyhow::anyhow!("db not initialized"))?;
        (guard.http.clone(), db, guard.user_id.clone())
    };
    db.clear_unread(&conversation_id)?;
    let max_seq = db.get_conv_seq(&conversation_id).unwrap_or(0);
    if max_seq > 0 {
        let _ = db.mark_messages_read_local(&conversation_id, None, max_seq, &[]);
        if conversation_id.starts_with("si_")
            && let (Some(http), Some(user_id)) = (http, user_id) {
                let _ = http
                    .mark_conversation_as_read(&user_id, &conversation_id, max_seq, &[])
                    .await;
            }
    }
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
    Ok(groups.into_iter().map(FfiGroup::from).collect())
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

async fn get_http_and_user() -> Result<(OpenimHttpClient, String)> {
    let guard = state().read().await;
    let http = guard
        .http
        .clone()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let user_id = guard
        .user_id
        .clone()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    Ok((http, user_id))
}

fn infer_mime(ext: &str) -> &'static str {
    match ext {
        "jpg" | "jpeg" => "image/jpeg",
        "png" => "image/png",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "m4a" | "aac" => "audio/mp4",
        "mp3" => "audio/mpeg",
        "wav" => "audio/wav",
        "ogg" => "audio/ogg",
        "amr" => "audio/amr",
        "mp4" => "video/mp4",
        "mov" => "video/quicktime",
        "webm" => "video/webm",
        "pdf" => "application/pdf",
        "txt" => "text/plain",
        "zip" => "application/zip",
        _ => "application/octet-stream",
    }
}

/// 读取本地文件并上传，返回 (url, file_name, size, ext, mime)
async fn upload_local_file(
    http: &OpenimHttpClient,
    user_id: &str,
    file_path: &str,
    default_name: &str,
    override_name: Option<&str>,
) -> Result<(String, String, i64, String, String)> {
    let bytes = std::fs::read(file_path)?;
    let path_obj = std::path::Path::new(file_path);
    let file_name = override_name
        .map(str::to_string)
        .or_else(|| {
            path_obj
                .file_name()
                .and_then(|n| n.to_str())
                .map(str::to_string)
        })
        .unwrap_or_else(|| default_name.to_string());
    let ext = path_obj
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_default();
    let mime = infer_mime(&ext).to_string();
    let size = bytes.len() as i64;
    let url = http.upload_file(user_id, &file_name, &mime, &bytes).await?;
    Ok((url, file_name, size, ext, mime))
}

/// Read (width, height) from common image headers (PNG, GIF, JPEG, WebP).
/// Falls back to (200, 200) if the format cannot be parsed so UI widgets never collapse to 0x0.
fn read_image_dimensions(path: &str) -> (i32, i32) {
    use std::io::Read;
    let Ok(mut f) = std::fs::File::open(path) else {
        return (200, 200);
    };
    let mut buf = vec![0u8; 65536];
    let n = f.read(&mut buf).unwrap_or(0);
    buf.truncate(n);

    // PNG: 8-byte signature + IHDR (width at 16..20, height at 20..24)
    if buf.len() >= 24 && &buf[0..8] == b"\x89PNG\r\n\x1a\n" {
        let w = u32::from_be_bytes([buf[16], buf[17], buf[18], buf[19]]) as i32;
        let h = u32::from_be_bytes([buf[20], buf[21], buf[22], buf[23]]) as i32;
        if w > 0 && h > 0 {
            return (w, h);
        }
    }

    // GIF: "GIF87a" / "GIF89a" (width LE at 6..8, height LE at 8..10)
    if buf.len() >= 10 && (&buf[0..6] == b"GIF87a" || &buf[0..6] == b"GIF89a") {
        let w = u16::from_le_bytes([buf[6], buf[7]]) as i32;
        let h = u16::from_le_bytes([buf[8], buf[9]]) as i32;
        if w > 0 && h > 0 {
            return (w, h);
        }
    }

    // WebP: "RIFF"...."WEBP"
    if buf.len() >= 30 && &buf[0..4] == b"RIFF" && &buf[8..12] == b"WEBP" {
        if &buf[12..16] == b"VP8X" && buf.len() >= 30 {
            let w = (1 + (buf[24] as u32 | ((buf[25] as u32) << 8) | ((buf[26] as u32) << 16))) as i32;
            let h = (1 + (buf[27] as u32 | ((buf[28] as u32) << 8) | ((buf[29] as u32) << 16))) as i32;
            if w > 0 && h > 0 {
                return (w, h);
            }
        } else if &buf[12..16] == b"VP8 " && buf.len() >= 30 {
            let w = (u16::from_le_bytes([buf[26], buf[27]]) & 0x3FFF) as i32;
            let h = (u16::from_le_bytes([buf[28], buf[29]]) & 0x3FFF) as i32;
            if w > 0 && h > 0 {
                return (w, h);
            }
        } else if &buf[12..16] == b"VP8L" && buf.len() >= 25 {
            let bits = u32::from_le_bytes([buf[21], buf[22], buf[23], buf[24]]);
            let w = ((bits & 0x3FFF) + 1) as i32;
            let h = (((bits >> 14) & 0x3FFF) + 1) as i32;
            if w > 0 && h > 0 {
                return (w, h);
            }
        }
    }

    // JPEG: scan segments for SOF0..SOF3, SOF5..SOF7, SOF9..SOF11, SOF13..SOF15
    if buf.len() >= 4 && buf[0] == 0xFF && buf[1] == 0xD8 {
        let mut i = 2usize;
        while i + 3 < buf.len() {
            if buf[i] != 0xFF {
                i += 1;
                continue;
            }
            while i < buf.len() && buf[i] == 0xFF {
                i += 1;
            }
            if i >= buf.len() {
                break;
            }
            let marker = buf[i];
            i += 1;
            if marker == 0xD8 || marker == 0xD9 || marker == 0x00 || (0xD0..=0xD7).contains(&marker) {
                continue;
            }
            if i + 1 >= buf.len() {
                break;
            }
            let seg_len = u16::from_be_bytes([buf[i], buf[i + 1]]) as usize;
            let is_sof = matches!(
                marker,
                0xC0..=0xC3 | 0xC5..=0xC7 | 0xC9..=0xCB | 0xCD..=0xCF
            );
            if is_sof && i + 7 <= buf.len() {
                let h = u16::from_be_bytes([buf[i + 3], buf[i + 4]]) as i32;
                let w = u16::from_be_bytes([buf[i + 5], buf[i + 6]]) as i32;
                if w > 0 && h > 0 {
                    return (w, h);
                }
            }
            if seg_len < 2 || i + seg_len > buf.len() {
                break;
            }
            i += seg_len;
        }
    }

    (200, 200)
}

/// 11. 上传本地图片并发送图片消息（支持单聊 1 和群聊 3）
pub async fn send_picture(
    conversation_type: i32,
    target_id: String,
    file_path: String,
) -> Result<String> {
    let (width, height) = read_image_dimensions(&file_path);
    let (http, user_id) = get_http_and_user().await?;
    let (url, _, size, _, mime) =
        upload_local_file(&http, &user_id, &file_path, "image.png", None).await?;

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
            size,
            &mime,
            width,
            height,
        )
        .await?;
    Ok(resp.server_msg_id)
}

/// 12. 上传本地语音并发送语音消息（content_type = 103）
pub async fn send_sound(
    conversation_type: i32,
    target_id: String,
    file_path: String,
    duration: i64,
) -> Result<String> {
    let (http, user_id) = get_http_and_user().await?;
    let (url, _, size, ext, _) =
        upload_local_file(&http, &user_id, &file_path, "sound.m4a", None).await?;

    let elem = SoundElem {
        sound_path: file_path,
        source_url: url,
        data_size: size,
        duration,
        sound_type: ext,
        ..Default::default()
    };

    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client
        .send_sound_message(conversation_type, &target_id, &elem)
        .await?;
    Ok(resp.server_msg_id)
}

/// 13. 上传本地视频（及可选封面）并发送视频消息（content_type = 104）
pub async fn send_video(
    conversation_type: i32,
    target_id: String,
    video_path: String,
    duration: i64,
    snapshot_path: Option<String>,
) -> Result<String> {
    let (http, user_id) = get_http_and_user().await?;
    let (video_url, _, video_size, video_ext, _) =
        upload_local_file(&http, &user_id, &video_path, "video.mp4", None).await?;

    let (snapshot_url, snapshot_size, snapshot_ext, snap_path_str, snap_w, snap_h) =
        if let Some(ref snap) = snapshot_path {
            if !snap.is_empty() {
                let (w, h) = read_image_dimensions(snap);
                let (s_url, _, s_size, s_ext, _) =
                    upload_local_file(&http, &user_id, snap, "snapshot.jpg", None).await?;
                (s_url, s_size, s_ext, snap.clone(), w, h)
            } else {
                (String::new(), 0, String::new(), String::new(), 0, 0)
            }
        } else {
            (String::new(), 0, String::new(), String::new(), 0, 0)
        };

    let elem = VideoElem {
        video_path,
        video_url,
        video_type: video_ext,
        video_size,
        duration,
        snapshot_path: snap_path_str,
        snapshot_url,
        snapshot_size,
        snapshot_type: snapshot_ext,
        snapshot_width: snap_w,
        snapshot_height: snap_h,
        ..Default::default()
    };

    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client
        .send_video_message(conversation_type, &target_id, &elem)
        .await?;
    Ok(resp.server_msg_id)
}

/// 14. 上传本地文件并发送文件消息（content_type = 105）
pub async fn send_file(
    conversation_type: i32,
    target_id: String,
    file_path: String,
    file_name: Option<String>,
) -> Result<String> {
    let (http, user_id) = get_http_and_user().await?;
    let (url, resolved_name, size, ext, _) = upload_local_file(
        &http,
        &user_id,
        &file_path,
        "file.bin",
        file_name.as_deref(),
    )
    .await?;

    let elem = FileElem {
        file_path,
        source_url: url,
        file_name: resolved_name,
        file_size: size,
        file_type: ext,
        ..Default::default()
    };

    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client
        .send_file_message(conversation_type, &target_id, &elem)
        .await?;
    Ok(resp.server_msg_id)
}

/// 15. 发送群聊 @ 文本消息（content_type = 106）
pub async fn send_at_text(
    group_id: String,
    text: String,
    at_user_ids: Vec<String>,
) -> Result<String> {
    let elem = AtTextElem {
        text,
        at_user_list: at_user_ids,
        ..Default::default()
    };
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client.send_at_text_message(&group_id, &elem).await?;
    Ok(resp.server_msg_id)
}

/// 16. 发送名片消息（content_type = 108）
pub async fn send_card(
    conversation_type: i32,
    target_id: String,
    user_id: String,
    nickname: String,
    face_url: String,
    ex: String,
) -> Result<String> {
    let elem = CardElem {
        user_id,
        nickname,
        face_url,
        ex,
    };
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client
        .send_card_message(conversation_type, &target_id, &elem)
        .await?;
    Ok(resp.server_msg_id)
}

/// 17. 发送位置消息（content_type = 109）
pub async fn send_location(
    conversation_type: i32,
    target_id: String,
    description: String,
    longitude: f64,
    latitude: f64,
) -> Result<String> {
    let elem = LocationElem {
        description,
        longitude,
        latitude,
    };
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client
        .send_location_message(conversation_type, &target_id, &elem)
        .await?;
    Ok(resp.server_msg_id)
}

/// 18. 发送自定义消息（content_type = 110）
pub async fn send_custom(
    conversation_type: i32,
    target_id: String,
    data: String,
    description: String,
    extension: String,
) -> Result<String> {
    let elem = CustomElem {
        data,
        description,
        extension,
    };
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client
        .send_custom_message(conversation_type, &target_id, &elem)
        .await?;
    Ok(resp.server_msg_id)
}

/// 19. 发送正在输入提示（content_type = 113，单聊）
pub async fn send_typing(recv_id: String, msg_tips: String) -> Result<String> {
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client.send_typing_message(&recv_id, &msg_tips).await?;
    Ok(resp.server_msg_id)
}

/// 20. 发送引用回复消息（content_type = 114）
pub async fn send_quote(
    conversation_type: i32,
    target_id: String,
    conversation_id: String,
    quoted_seq: i64,
    text: String,
) -> Result<String> {
    let quoted_opt = {
        let guard = state().read().await;
        let db = guard
            .db
            .clone()
            .ok_or_else(|| anyhow::anyhow!("db not initialized"))?;
        db.get_message_by_seq(&conversation_id, quoted_seq)?
    };

    let quoted = quoted_opt.ok_or_else(|| {
        anyhow::anyhow!("quoted message not found: conv={conversation_id}, seq={quoted_seq}")
    })?;

    let quoted_msg = build_quoted_msg(
        &quoted.conversation_id,
        quoted.seq,
        &quoted.server_msg_id,
        &quoted.send_id,
        quoted.content_type,
        &quoted.content,
        quoted.send_time,
    );
    let elem = QuoteElem {
        text,
        quote_message: Some(quoted_msg),
    };

    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client
        .send_quote_message(conversation_type, &target_id, &elem)
        .await?;
    Ok(resp.server_msg_id)
}

async fn get_db() -> Result<Arc<LocalDb>> {
    let guard = state().read().await;
    guard
        .db
        .clone()
        .ok_or_else(|| anyhow::anyhow!("db not initialized"))
}

/// 21. 分页查询历史消息（本地不足 count 条且已连接时自动向服务端补拉）
pub async fn get_history_messages(
    conversation_id: String,
    start_seq: i64,
    count: i64,
) -> Result<Vec<FfiMessage>> {
    let guard = state().read().await;
    if let Some(client) = guard.client.as_ref() {
        let msgs = client
            .get_history_messages_with_pull(&conversation_id, start_seq, count)
            .await?;
        return Ok(msgs.into_iter().map(FfiMessage::from).collect());
    }
    let db = guard
        .db
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("db not initialized"))?;
    let msgs = db.list_messages_before(&conversation_id, start_seq, count)?;
    Ok(msgs.into_iter().map(FfiMessage::from).collect())
}

/// 22. 删除本地及服务端指定消息（仅当前用户视角）
pub async fn delete_message(conversation_id: String, seq: i64) -> Result<()> {
    let (http, db, user_id) = {
        let guard = state().read().await;
        let db = guard
            .db
            .clone()
            .ok_or_else(|| anyhow::anyhow!("db not initialized"))?;
        (guard.http.clone(), db, guard.user_id.clone())
    };
    if seq > 0
        && let (Some(http), Some(user_id)) = (http, user_id) {
            http.delete_msgs(&user_id, &conversation_id, &[seq]).await?;
        }
    db.delete_message(&conversation_id, seq)
}

/// 23. 清空会话消息（同时清空服务端与本地）
pub async fn clear_conversation_messages(conversation_id: String) -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    let db = get_db().await?;
    http.clear_conversation_msg(&user_id, &conversation_id)
        .await?;
    db.clear_conversation_messages(&conversation_id)
}

/// 24. 本地搜索消息（conversation_id 为 None 时搜索全部会话）
pub async fn search_local_messages(
    conversation_id: Option<String>,
    keyword: String,
    limit: i64,
) -> Result<Vec<FfiMessage>> {
    let db = get_db().await?;
    let msgs = db.search_messages(conversation_id.as_deref(), &keyword, limit)?;
    Ok(msgs.into_iter().map(FfiMessage::from).collect())
}

/// 25. 发送已读回执并清零本地未读数
pub async fn mark_messages_read(
    conversation_id: String,
    has_read_seq: i64,
    seqs: Vec<i64>,
) -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    let db = get_db().await?;
    http.mark_conversation_as_read(&user_id, &conversation_id, has_read_seq, &seqs)
        .await?;
    db.clear_unread(&conversation_id)
}

/// 26. 设置会话置顶
pub async fn set_conversation_pinned(
    conversation_id: String,
    conversation_type: i32,
    is_pinned: bool,
) -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    let db = get_db().await?;
    http.set_conversation_pinned(&user_id, &conversation_id, conversation_type, is_pinned)
        .await?;
    db.set_conversation_pinned(&conversation_id, is_pinned)
}

/// 27. 设置会话免打扰（0=正常, 1=接收不提醒, 2=屏蔽）
pub async fn set_conversation_recv_msg_opt(
    conversation_id: String,
    conversation_type: i32,
    recv_msg_opt: i32,
) -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    let db = get_db().await?;
    http.set_conversation_recv_msg_opt(&user_id, &conversation_id, conversation_type, recv_msg_opt)
        .await?;
    db.set_conversation_recv_msg_opt(&conversation_id, recv_msg_opt)
}

/// 28. 登出并关闭长连接、清理内存会话状态
pub async fn logout() -> Result<()> {
    let mut guard = state().write().await;
    if let Some(client) = guard.client.take() {
        client.close();
    }
    guard.http = None;
    guard.db = None;
    guard.user_id = None;
    guard.login_status = LoginStatus::Logout;
    Ok(())
}

/// 29. 获取当前登录状态（1=未登录/已登出, 2=登录中, 3=已登录）
pub async fn get_login_status() -> i32 {
    state().read().await.login_status as i32
}

/// 30. 获取当前已登录的 userID（未登录返回 None）
pub async fn get_login_user() -> Option<String> {
    state().read().await.user_id.clone()
}

/// 31. 发送好友申请
pub async fn add_friend(to_user_id: String, req_msg: String) -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    http.add_friend(&user_id, &to_user_id, &req_msg).await
}

/// 32. 删除好友
pub async fn delete_friend(friend_user_id: String) -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    http.delete_friend(&user_id, &friend_user_id).await
}

/// 33. 同意好友申请
pub async fn accept_friend_application(from_user_id: String, handle_msg: String) -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    http.respond_friend_apply(&user_id, &from_user_id, 1, &handle_msg)
        .await
}

/// 34. 拒绝好友申请
pub async fn refuse_friend_application(from_user_id: String, handle_msg: String) -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    http.respond_friend_apply(&user_id, &from_user_id, -1, &handle_msg)
        .await
}

/// 35. 获取收到的好友申请列表
pub async fn get_recv_friend_application_list() -> Result<Vec<FfiFriendApplication>> {
    let (http, user_id) = get_http_and_user().await?;
    let list = http.get_recv_friend_application_list(&user_id).await?;
    Ok(list.into_iter().map(FfiFriendApplication::from).collect())
}

/// 36. 获取自己发出的好友申请列表
pub async fn get_self_friend_application_list() -> Result<Vec<FfiFriendApplication>> {
    let (http, user_id) = get_http_and_user().await?;
    let list = http.get_self_friend_application_list(&user_id).await?;
    Ok(list.into_iter().map(FfiFriendApplication::from).collect())
}

/// 37. 修改好友备注
pub async fn set_friend_remark(friend_user_id: String, remark: String) -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    http.set_friend_remark(&user_id, &friend_user_id, &remark)
        .await
}

/// 38. 拉黑用户
pub async fn add_black(black_user_id: String, ex: String) -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    http.add_black(&user_id, &black_user_id, &ex).await
}

/// 39. 移出黑名单
pub async fn remove_black(black_user_id: String) -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    http.remove_black(&user_id, &black_user_id).await
}

/// 40. 获取黑名单列表
pub async fn get_black_list() -> Result<Vec<FfiBlackInfo>> {
    let (http, user_id) = get_http_and_user().await?;
    let list = http.get_black_list(&user_id).await?;
    Ok(list
        .into_iter()
        .map(|b| FfiBlackInfo {
            user_id: b.black_user_info.user_id,
            nickname: b.black_user_info.nickname,
            face_url: b.black_user_info.face_url,
            create_time: b.create_time,
        })
        .collect())
}

/// 41. 创建群聊
pub async fn create_group(
    group_name: String,
    face_url: String,
    introduction: String,
    notification: String,
    member_user_ids: Vec<String>,
) -> Result<FfiGroup> {
    let (http, user_id) = get_http_and_user().await?;
    let g = http
        .create_group(
            &user_id,
            &group_name,
            &face_url,
            &introduction,
            &notification,
            &member_user_ids,
        )
        .await?;
    if let Ok(db) = get_db().await {
        let _ = db.upsert_groups(&[StoredGroup {
            group_id: g.group_id.clone(),
            group_name: g.group_name.clone(),
            face_url: g.face_url.clone(),
            member_count: g.member_count,
            owner_user_id: g.owner_user_id.clone(),
            notification: g.notification.clone(),
        }]);
    }
    Ok(FfiGroup::from(g))
}

/// 42. 申请加入群聊（join_source: 2=邀请, 3=搜索, 4=二维码）
pub async fn join_group(group_id: String, req_msg: String, join_source: i32) -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    http.join_group(&user_id, &group_id, &req_msg, join_source)
        .await
}

/// 43. 退出群聊
pub async fn quit_group(group_id: String) -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    http.quit_group(&user_id, &group_id).await?;
    if let Ok(db) = get_db().await {
        let _ = db.delete_groups(std::slice::from_ref(&group_id));
    }
    Ok(())
}

/// 44. 解散群聊
pub async fn dismiss_group(group_id: String) -> Result<()> {
    let (http, _) = get_http_and_user().await?;
    http.dismiss_group(&group_id).await?;
    if let Ok(db) = get_db().await {
        let _ = db.delete_groups(std::slice::from_ref(&group_id));
    }
    Ok(())
}

/// 45. 修改群资料/群公告
pub async fn set_group_info(
    group_id: String,
    group_name: Option<String>,
    face_url: Option<String>,
    notification: Option<String>,
    introduction: Option<String>,
) -> Result<()> {
    let (http, _) = get_http_and_user().await?;
    http.set_group_info(
        &group_id,
        group_name.as_deref(),
        face_url.as_deref(),
        notification.as_deref(),
        introduction.as_deref(),
    )
    .await
}

/// 46. 邀请用户进群
pub async fn invite_user_to_group(
    group_id: String,
    reason: String,
    user_ids: Vec<String>,
) -> Result<()> {
    let (http, _) = get_http_and_user().await?;
    http.invite_user_to_group(&group_id, &reason, &user_ids)
        .await
}

/// 47. 踢出群成员
pub async fn kick_group_member(
    group_id: String,
    reason: String,
    user_ids: Vec<String>,
) -> Result<()> {
    let (http, _) = get_http_and_user().await?;
    http.kick_group_member(&group_id, &reason, &user_ids).await
}

/// 48. 转让群主
pub async fn transfer_group_owner(group_id: String, new_owner_user_id: String) -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    http.transfer_group_owner(&group_id, &user_id, &new_owner_user_id)
        .await
}

/// 49. 分页获取群成员列表（filter: 0=全部, 1=群主, 2=管理员, 3=普通成员）
pub async fn get_group_member_list(
    group_id: String,
    filter: i32,
    page_number: i32,
    show_number: i32,
) -> Result<Vec<FfiGroupMember>> {
    let (http, _) = get_http_and_user().await?;
    let list = http
        .get_group_member_list(&group_id, filter, page_number, show_number)
        .await?;
    Ok(list.into_iter().map(FfiGroupMember::from).collect())
}

/// 50. 设置群成员角色（role_level: 20=普通成员, 60=管理员）
pub async fn set_group_member_role(
    group_id: String,
    user_id: String,
    role_level: i32,
) -> Result<()> {
    let (http, _) = get_http_and_user().await?;
    http.set_group_member_info(&group_id, &user_id, Some(role_level), None)
        .await
}

/// 51. 修改群成员群内昵称
pub async fn set_group_member_nickname(
    group_id: String,
    user_id: String,
    nickname: String,
) -> Result<()> {
    let (http, _) = get_http_and_user().await?;
    http.set_group_member_info(&group_id, &user_id, None, Some(&nickname))
        .await
}

/// 52. 禁言/取消禁言群成员（muted_seconds == 0 表示取消禁言）
pub async fn mute_group_member(
    group_id: String,
    user_id: String,
    muted_seconds: u32,
) -> Result<()> {
    let (http, _) = get_http_and_user().await?;
    http.mute_group_member(&group_id, &user_id, muted_seconds)
        .await
}

/// 53. 全员禁言/取消全员禁言
pub async fn mute_group(group_id: String, mute: bool) -> Result<()> {
    let (http, _) = get_http_and_user().await?;
    http.mute_group(&group_id, mute).await
}

/// 54. 获取收到的进群申请列表
pub async fn get_recv_group_application_list() -> Result<Vec<FfiGroupApplication>> {
    let (http, user_id) = get_http_and_user().await?;
    let list = http.get_recv_group_application_list(&user_id).await?;
    Ok(list.into_iter().map(FfiGroupApplication::from).collect())
}

/// 55. 获取自己发出的进群申请列表
pub async fn get_self_group_application_list() -> Result<Vec<FfiGroupApplication>> {
    let (http, user_id) = get_http_and_user().await?;
    let list = http.get_self_group_application_list(&user_id).await?;
    Ok(list.into_iter().map(FfiGroupApplication::from).collect())
}

/// 56. 同意进群申请
pub async fn accept_group_application(
    group_id: String,
    from_user_id: String,
    handle_msg: String,
) -> Result<()> {
    let (http, _) = get_http_and_user().await?;
    http.respond_group_application(&group_id, &from_user_id, &handle_msg, 1)
        .await
}

/// 57. 拒绝进群申请
pub async fn refuse_group_application(
    group_id: String,
    from_user_id: String,
    handle_msg: String,
) -> Result<()> {
    let (http, _) = get_http_and_user().await?;
    http.respond_group_application(&group_id, &from_user_id, &handle_msg, -1)
        .await
}

/// 58. 获取当前登录用户资料
pub async fn get_self_user_info() -> Result<FfiUserProfile> {
    let (http, user_id) = get_http_and_user().await?;
    let profile = http.get_self_user_info(&user_id).await?;
    Ok(FfiUserProfile::from(profile))
}

/// 59. 批量获取指定用户资料
pub async fn get_users_info(user_ids: Vec<String>) -> Result<Vec<FfiUserProfile>> {
    let (http, _) = get_http_and_user().await?;
    let list = http.get_users_info(&user_ids).await?;
    Ok(list.into_iter().map(FfiUserProfile::from).collect())
}

/// 60. 更新当前用户资料（昵称、头像、扩展信息、全局免打扰）
pub async fn set_self_info(
    nickname: Option<String>,
    face_url: Option<String>,
    ex: Option<String>,
    global_recv_msg_opt: Option<i32>,
) -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    http.set_self_info(
        &user_id,
        nickname.as_deref(),
        face_url.as_deref(),
        ex.as_deref(),
        global_recv_msg_opt,
    )
    .await
}

/// 61. 设置全局免打扰选项（0=正常, 1=接收不提醒, 2=屏蔽）
pub async fn set_global_recv_msg_opt(opt: i32) -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    http.set_self_info(&user_id, None, None, None, Some(opt))
        .await
}

/// 62. 获取用户客户端配置
pub async fn get_user_client_config() -> Result<HashMap<String, String>> {
    let (http, user_id) = get_http_and_user().await?;
    http.get_user_client_config(&user_id).await
}

/// 63. 手动触发全量同步好友、黑名单与群组到本地缓存
pub async fn sync_caches() -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    let db = get_db().await?;
    sync_all_caches(&http, &db, &user_id).await
}

/// 64. 从本地缓存读取好友列表（离线可用）
pub async fn get_local_friend_list() -> Result<Vec<FfiFriend>> {
    let db = get_db().await?;
    let list = db.list_friends()?;
    Ok(list
        .into_iter()
        .map(|f| FfiFriend {
            user_id: f.user_id,
            nickname: f.nickname,
            face_url: f.face_url,
            remark: f.remark,
        })
        .collect())
}

/// 65. 从本地缓存读取已加入群组列表（离线可用）
pub async fn get_local_joined_groups() -> Result<Vec<FfiGroup>> {
    let db = get_db().await?;
    let list = db.list_groups()?;
    Ok(list.into_iter().map(stored_group_to_ffi).collect())
}

/// 66. 从本地缓存读取黑名单列表（离线可用）
pub async fn get_local_black_list() -> Result<Vec<FfiBlackInfo>> {
    let db = get_db().await?;
    let list = db.list_blacks()?;
    Ok(list
        .into_iter()
        .map(|b| FfiBlackInfo {
            user_id: b.user_id,
            nickname: b.nickname,
            face_url: b.face_url,
            create_time: b.create_time,
        })
        .collect())
}

/// 67. 设置会话草稿文本（为空时清空草稿）
pub async fn set_conversation_draft(conversation_id: String, draft_text: String) -> Result<()> {
    let db = get_db().await?;
    db.set_conversation_draft(&conversation_id, &draft_text)
}

/// 68. 发送合并转发消息（content_type = 107）
pub async fn send_merge(
    conversation_type: i32,
    target_id: String,
    conversation_id: String,
    title: String,
    seqs: Vec<i64>,
) -> Result<String> {
    let db = get_db().await?;
    let mut multi_message = Vec::with_capacity(seqs.len());
    let mut abstract_list = Vec::with_capacity(seqs.len().min(4));
    for seq in seqs {
        if let Some(m) = db.get_message_by_seq(&conversation_id, seq)? {
            if abstract_list.len() < 4 {
                abstract_list.push(format!("{}: {}", m.send_id, m.content));
            }
            multi_message.push(build_quoted_msg(
                &m.conversation_id,
                m.seq,
                &m.server_msg_id,
                &m.send_id,
                m.content_type,
                &m.content,
                m.send_time,
            ));
        }
    }
    if multi_message.is_empty() {
        anyhow::bail!("no valid messages found for merge");
    }

    let elem = MergeElem {
        title,
        abstract_list,
        multi_message,
    };
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client
        .send_merge_message(conversation_type, &target_id, &elem)
        .await?;
    Ok(resp.server_msg_id)
}

/// 69. 订阅指定用户的在线状态
pub async fn subscribe_users_status(user_ids: Vec<String>) -> Result<()> {
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    client.subscribe_users_status(user_ids).await
}

/// 70. 取消订阅指定用户的在线状态
pub async fn unsubscribe_users_status(user_ids: Vec<String>) -> Result<()> {
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    client.unsubscribe_users_status(user_ids).await
}

/// 71. 发送高级富文本消息（content_type = 117）
pub async fn send_advanced_text(
    conversation_type: i32,
    target_id: String,
    text: String,
) -> Result<String> {
    let elem = AdvancedTextElem {
        text,
        message_entity_list: Vec::new(),
    };
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client
        .send_advanced_text_message(conversation_type, &target_id, &elem)
        .await?;
    Ok(resp.server_msg_id)
}

/// 72. 发送 Markdown 消息（content_type = 118）
pub async fn send_markdown(
    conversation_type: i32,
    target_id: String,
    content: String,
) -> Result<String> {
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client
        .send_markdown_message(conversation_type, &target_id, &content)
        .await?;
    Ok(resp.server_msg_id)
}

/// 73. 从本地缓存读取群成员列表（离线可用）
pub async fn get_local_group_member_list(group_id: String) -> Result<Vec<FfiGroupMember>> {
    let db = get_db().await?;
    let list = db.list_group_members(&group_id)?;
    Ok(list
        .into_iter()
        .map(|m| FfiGroupMember {
            group_id: m.group_id,
            user_id: m.user_id,
            role_level: m.role_level,
            join_time: m.join_time,
            nickname: m.nickname,
            face_url: m.face_url,
            mute_end_time: m.mute_end_time,
            join_source: 0,
            inviter_user_id: String::new(),
        })
        .collect())
}

/// 74. 增量同步指定群组的群成员到本地缓存
pub async fn sync_group_members(group_id: String) -> Result<()> {
    let (http, _) = get_http_and_user().await?;
    let db = get_db().await?;
    sync_group_members_cache(&http, &db, &group_id).await
}

/// 75. 从本地缓存读取收到的好友申请列表（离线可用）
pub async fn get_local_recv_friend_application_list() -> Result<Vec<FfiFriendApplication>> {
    let db = get_db().await?;
    let list = db.list_friend_requests()?;
    Ok(list
        .into_iter()
        .map(|r| FfiFriendApplication {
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
        .collect())
}

/// 76. 从本地缓存读取收到的进群申请列表（离线可用）
pub async fn get_local_recv_group_application_list() -> Result<Vec<FfiGroupApplication>> {
    let db = get_db().await?;
    let list = db.list_group_requests()?;
    Ok(list
        .into_iter()
        .map(|r| FfiGroupApplication {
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
        .collect())
}

/// 77. 隐藏本地会话（不删除消息，新消息到达时自动恢复显示）
pub async fn hide_conversation(conversation_id: String) -> Result<()> {
    let db = get_db().await?;
    db.hide_conversation(&conversation_id)
}

/// 78. 彻底删除会话及其消息（同步清空服务端会话消息）
pub async fn delete_conversation(conversation_id: String) -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    let db = get_db().await?;
    let _ = http
        .clear_conversation_msg(&user_id, &conversation_id)
        .await;
    db.delete_conversation(&conversation_id)
}

/// 79. 设置会话阅后即焚状态与焚毁时长（秒）
pub async fn set_conversation_private_chat(
    conversation_id: String,
    conversation_type: i32,
    is_private: bool,
    burn_duration: i32,
) -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    let db = get_db().await?;
    http.set_conversation_private_chat(
        &user_id,
        &conversation_id,
        conversation_type,
        is_private,
        burn_duration,
    )
    .await?;
    db.set_conversation_private_chat(&conversation_id, is_private, burn_duration)
}

/// 80. 获取本地所有可见且未免打扰会话的总未读数
pub async fn get_total_unread_msg_count() -> Result<i64> {
    let db = get_db().await?;
    db.get_total_unread_msg_count()
}

/// 81. 同步服务端会话配置到本地
pub async fn sync_conversations() -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    let db = get_db().await?;
    sync_conversations_cache(&http, &db, &user_id).await
}

/// 82. 校验指定 userID 列表中哪些是有效好友（排除黑名单）
pub async fn check_friend(user_ids: Vec<String>) -> Result<Vec<String>> {
    let db = get_db().await?;
    let friends: std::collections::HashSet<String> = db
        .list_friends()?
        .into_iter()
        .map(|f| f.user_id)
        .collect();
    let blacks: std::collections::HashSet<String> = db
        .list_blacks()?
        .into_iter()
        .map(|b| b.user_id)
        .collect();
    Ok(user_ids
        .into_iter()
        .filter(|uid| friends.contains(uid) && !blacks.contains(uid))
        .collect())
}

/// 83. 查询指定好友列表详情
pub async fn get_designated_friends_info(user_ids: Vec<String>) -> Result<Vec<FfiFriend>> {
    let (http, user_id) = get_http_and_user().await?;
    let list = http.get_designated_friends(&user_id, &user_ids).await?;
    Ok(list
        .into_iter()
        .map(|f| FfiFriend {
            user_id: f.friend_user.user_id,
            nickname: f.friend_user.nickname,
            face_url: f.friend_user.face_url,
            remark: f.remark,
        })
        .collect())
}

/// 84. 批量获取指定群组详情
pub async fn get_groups_info(group_ids: Vec<String>) -> Result<Vec<FfiGroup>> {
    let (http, _) = get_http_and_user().await?;
    let list = http.get_groups_info(&group_ids).await?;
    Ok(list.into_iter().map(FfiGroup::from).collect())
}

/// 85. 批量获取指定群成员详情
pub async fn get_group_members_info(
    group_id: String,
    user_ids: Vec<String>,
) -> Result<Vec<FfiGroupMember>> {
    let (http, _) = get_http_and_user().await?;
    let list = http.get_group_members_info(&group_id, &user_ids).await?;
    Ok(list.into_iter().map(FfiGroupMember::from).collect())
}

/// 86. 使用新 Token 无缝重连（用于收到 UserTokenExpired 后刷新恢复）
pub async fn update_token_and_reconnect(new_token: String) -> Result<()> {
    let (api_addr, ws_addr, user_id, platform_id, db_path) = {
        let guard = state().read().await;
        let api_addr = guard
            .api_addr
            .clone()
            .ok_or_else(|| anyhow::anyhow!("missing previous session config"))?;
        let ws_addr = guard
            .ws_addr
            .clone()
            .ok_or_else(|| anyhow::anyhow!("missing previous session config"))?;
        let user_id = guard
            .user_id
            .clone()
            .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
        let db_path = guard
            .db_path
            .clone()
            .ok_or_else(|| anyhow::anyhow!("missing db_path"))?;
        (api_addr, ws_addr, user_id, guard.platform_id, db_path)
    };
    login_with_token(api_addr, ws_addr, user_id, new_token, platform_id, db_path).await
}

/// 87. 初始化 SDK 配置（保存服务地址与平台参数）
pub async fn init_sdk(
    api_addr: String,
    ws_addr: String,
    data_dir: String,
    platform_id: i32,
) -> Result<()> {
    let mut guard = state().write().await;
    guard.api_addr = Some(api_addr);
    guard.ws_addr = Some(ws_addr);
    guard.db_path = Some(data_dir);
    guard.platform_id = platform_id;
    Ok(())
}

/// 88. 反初始化 SDK，关闭连接并释放全部内存状态
pub async fn un_init_sdk() -> Result<()> {
    logout().await?;
    let mut guard = state().write().await;
    guard.api_addr = None;
    guard.ws_addr = None;
    guard.db_path = None;
    Ok(())
}

/// 89. 设置 App 前后台状态（通知服务端调整推送策略）
pub async fn set_app_background_status(is_background: bool) -> Result<()> {
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    client.set_app_background_status(is_background).await
}

/// 90. 网络状态变化时立即触发重连
pub async fn network_status_changed() -> Result<()> {
    let guard = state().read().await;
    if let Some(client) = guard.client.as_ref() {
        client.reconnect_now();
    }
    Ok(())
}

/// 91. 上报离线推送 Token（APNs / FCM）
pub async fn update_fcm_token(fcm_token: String, expire_time: i64) -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    let platform_id = state().read().await.platform_id;
    http.update_fcm_token(platform_id, &fcm_token, &user_id, expire_time)
        .await
}

/// 92. 优先从本地缓存获取用户资料，缺失部分自动请求服务端并回写缓存
pub async fn get_users_info_with_cache(user_ids: Vec<String>) -> Result<Vec<FfiUserProfile>> {
    if user_ids.is_empty() {
        return Ok(Vec::new());
    }
    let db = get_db().await?;
    let cached = db.get_users_cache(&user_ids)?;
    let cached_map: HashMap<String, StoredUser> = cached
        .into_iter()
        .map(|u| (u.user_id.clone(), u))
        .collect();

    let missing: Vec<String> = user_ids
        .iter()
        .filter(|id| !cached_map.contains_key(*id))
        .cloned()
        .collect();

    let mut fetched_map: HashMap<String, StoredUser> = HashMap::new();
    if !missing.is_empty() {
        let (http, _) = get_http_and_user().await?;
        let remote = http.get_users_info(&missing).await?;
        let to_store: Vec<StoredUser> = remote
            .into_iter()
            .map(|u| StoredUser {
                user_id: u.user_id,
                nickname: u.nickname,
                face_url: u.face_url,
                ex: u.ex,
                global_recv_msg_opt: u.global_recv_msg_opt,
            })
            .collect();
        let _ = db.upsert_users_cache(&to_store);
        for u in to_store {
            fetched_map.insert(u.user_id.clone(), u);
        }
    }

    let mut result = Vec::with_capacity(user_ids.len());
    for uid in user_ids {
        if let Some(u) = cached_map.get(&uid).or_else(|| fetched_map.get(&uid)) {
            result.push(FfiUserProfile {
                user_id: u.user_id.clone(),
                nickname: u.nickname.clone(),
                face_url: u.face_url.clone(),
                ex: u.ex.clone(),
                global_recv_msg_opt: u.global_recv_msg_opt,
            });
        }
    }
    Ok(result)
}

/// 93. 查询当前已订阅用户的在线状态
pub async fn get_subscribe_users_status() -> Result<Vec<FfiUserStatus>> {
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    Ok(client
        .get_subscribe_users_status()
        .into_iter()
        .map(|(user_id, platform_ids)| FfiUserStatus {
            user_id,
            status: if platform_ids.is_empty() { 0 } else { 1 },
            platform_ids,
        })
        .collect())
}

/// 94. 订阅并查询指定用户的在线状态
pub async fn get_user_status(user_ids: Vec<String>) -> Result<Vec<FfiUserStatus>> {
    subscribe_users_status(user_ids.clone()).await?;
    let all = get_subscribe_users_status().await?;
    let set: std::collections::HashSet<String> = user_ids.into_iter().collect();
    Ok(all
        .into_iter()
        .filter(|s| set.contains(&s.user_id))
        .collect())
}

/// 95. 分页获取本地会话列表
pub async fn get_conversation_list_split(
    offset: i64,
    count: i64,
) -> Result<Vec<FfiConversation>> {
    let (list, http) = {
        let guard = state().read().await;
        let db = guard
            .db
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("db not initialized"))?;
        if let Some(client) = guard.client.as_ref() {
            let _ = client.sync_messages().await;
        }
        (db.list_conversations_split(offset, count)?, guard.http.clone())
    };
    let mut result: Vec<FfiConversation> = list.into_iter().map(FfiConversation::from).collect();
    enrich_conversations(&mut result, http.as_ref()).await;
    Ok(result)
}

/// 96. 根据会话类型与目标 ID 计算标准 conversationID
pub async fn get_conversation_id_by_session_type(
    source_id: String,
    session_type: i32,
) -> Result<String> {
    if session_type == 1 {
        let self_uid = state()
            .read()
            .await
            .user_id
            .clone()
            .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
        if self_uid <= source_id {
            Ok(format!("si_{self_uid}_{source_id}"))
        } else {
            Ok(format!("si_{source_id}_{self_uid}"))
        }
    } else {
        Ok(format!("sg_{source_id}"))
    }
}

/// 97. 获取或创建单个本地会话
pub async fn get_one_conversation(
    session_type: i32,
    source_id: String,
) -> Result<FfiConversation> {
    let conv_id = get_conversation_id_by_session_type(source_id.clone(), session_type).await?;
    let (conv, http) = {
        let guard = state().read().await;
        let db = guard
            .db
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("db not initialized"))?;
        (
            db.get_one_conversation(&conv_id, session_type, &source_id)?,
            guard.http.clone(),
        )
    };
    let mut result = vec![FfiConversation::from(conv)];
    enrich_conversations(&mut result, http.as_ref()).await;
    Ok(result.into_iter().next().unwrap())
}

/// 98. 批量获取本地会话
pub async fn get_multiple_conversation(
    conversation_ids: Vec<String>,
) -> Result<Vec<FfiConversation>> {
    let (list, http) = {
        let guard = state().read().await;
        let db = guard
            .db
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("db not initialized"))?;
        (
            db.get_multiple_conversation(&conversation_ids)?,
            guard.http.clone(),
        )
    };
    let mut result: Vec<FfiConversation> = list.into_iter().map(FfiConversation::from).collect();
    enrich_conversations(&mut result, http.as_ref()).await;
    Ok(result)
}

/// 99. 批量查询会话免打扰状态
pub async fn get_conversation_recv_message_opt(
    conversation_ids: Vec<String>,
) -> Result<Vec<FfiConvRecvOpt>> {
    let db = get_db().await?;
    let list = db.get_conversation_recv_msg_opt(&conversation_ids)?;
    Ok(list
        .into_iter()
        .map(|(conversation_id, recv_msg_opt)| FfiConvRecvOpt {
            conversation_id,
            recv_msg_opt,
        })
        .collect())
}

/// 100. 搜索本地会话
pub async fn search_conversations(keyword: String) -> Result<Vec<FfiConversation>> {
    let (list, http) = {
        let guard = state().read().await;
        let db = guard
            .db
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("db not initialized"))?;
        (db.search_conversations(&keyword)?, guard.http.clone())
    };
    let mut result: Vec<FfiConversation> = list.into_iter().map(FfiConversation::from).collect();
    enrich_conversations(&mut result, http.as_ref()).await;
    Ok(result)
}

/// 101. 清空本地全部会话与消息
pub async fn delete_all_conversation_from_local() -> Result<()> {
    let db = get_db().await?;
    db.delete_all_conversations()
}

/// 102. 重置群会话 @ 提醒标记
pub async fn reset_conversation_group_at_type(conversation_id: String) -> Result<()> {
    let db = get_db().await?;
    db.reset_conversation_group_at_type(&conversation_id)
}

fn stored_friend_to_ffi(f: StoredFriend) -> FfiFriend {
    FfiFriend {
        user_id: f.user_id,
        nickname: f.nickname,
        face_url: f.face_url,
        remark: f.remark,
    }
}

fn stored_group_to_ffi(g: StoredGroup) -> FfiGroup {
    FfiGroup {
        group_id: g.group_id,
        group_name: g.group_name,
        face_url: g.face_url,
        member_count: g.member_count,
        owner_user_id: g.owner_user_id,
        notification: g.notification,
        status: 0,
    }
}

fn stored_member_to_ffi(m: StoredGroupMember) -> FfiGroupMember {
    FfiGroupMember {
        group_id: m.group_id,
        user_id: m.user_id,
        role_level: m.role_level,
        join_time: m.join_time,
        nickname: m.nickname,
        face_url: m.face_url,
        mute_end_time: m.mute_end_time,
        join_source: 0,
        inviter_user_id: String::new(),
    }
}

/// 103. 分页查询本地好友列表
pub async fn get_friend_list_page(offset: i64, count: i64) -> Result<Vec<FfiFriend>> {
    let db = get_db().await?;
    Ok(db
        .list_friends_page(offset, count)?
        .into_iter()
        .map(stored_friend_to_ffi)
        .collect())
}

/// 104. 搜索本地好友
pub async fn search_friends(keyword: String) -> Result<Vec<FfiFriend>> {
    let db = get_db().await?;
    Ok(db
        .search_friends(&keyword)?
        .into_iter()
        .map(stored_friend_to_ffi)
        .collect())
}

/// 105. 批量设置好友置顶状态
pub async fn set_friends_pin(friend_user_ids: Vec<String>, is_pinned: bool) -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    http.set_friends_pin(&user_id, &friend_user_ids, is_pinned)
        .await
}

/// 106. 分页查询本地已加入群组
pub async fn get_joined_group_list_page(offset: i64, count: i64) -> Result<Vec<FfiGroup>> {
    let db = get_db().await?;
    Ok(db
        .list_groups_page(offset, count)?
        .into_iter()
        .map(stored_group_to_ffi)
        .collect())
}

/// 107. 判断当前用户是否已加入指定群组
pub async fn is_joined_group(group_id: String) -> Result<bool> {
    let db = get_db().await?;
    db.is_joined_group(&group_id)
}

/// 108. 搜索本地群组
pub async fn search_groups(keyword: String) -> Result<Vec<FfiGroup>> {
    let db = get_db().await?;
    Ok(db
        .search_groups(&keyword)?
        .into_iter()
        .map(stored_group_to_ffi)
        .collect())
}

/// 109. 搜索指定群的群成员
pub async fn search_group_members(
    group_id: String,
    keyword: String,
    offset: i64,
    count: i64,
) -> Result<Vec<FfiGroupMember>> {
    let db = get_db().await?;
    Ok(db
        .search_group_members(&group_id, &keyword, offset, count)?
        .into_iter()
        .map(stored_member_to_ffi)
        .collect())
}

/// 110. 获取指定群的群主和管理员列表
pub async fn get_group_owner_and_admin(group_id: String) -> Result<Vec<FfiGroupMember>> {
    let db = get_db().await?;
    Ok(db
        .list_group_owner_and_admin(&group_id)?
        .into_iter()
        .map(stored_member_to_ffi)
        .collect())
}

/// 111. 按入群时间范围分页查询群成员
pub async fn get_group_member_list_by_join_time(
    group_id: String,
    join_time_begin: i64,
    join_time_end: i64,
    offset: i64,
    count: i64,
) -> Result<Vec<FfiGroupMember>> {
    let db = get_db().await?;
    Ok(db
        .list_group_members_by_join_time(&group_id, join_time_begin, join_time_end, offset, count)?
        .into_iter()
        .map(stored_member_to_ffi)
        .collect())
}

/// 112. 检查指定 userIDs 中哪些在群内
pub async fn get_users_in_group(group_id: String, user_ids: Vec<String>) -> Result<Vec<String>> {
    let db = get_db().await?;
    db.get_users_in_group(&group_id, &user_ids)
}

/// 113. 获取未处理的进群申请数
pub async fn get_group_application_unhandled_count(time: i64) -> Result<i64> {
    let (http, user_id) = get_http_and_user().await?;
    http.get_group_application_unhandled_count(&user_id, time)
        .await
}

/// 114. 设置进群验证方式（0=需验证, 1=直接进群, 2=不允许）
pub async fn set_group_verification(group_id: String, need_verification: i32) -> Result<()> {
    let (http, _) = get_http_and_user().await?;
    http.set_group_rule(&group_id, "needVerification", need_verification)
        .await
}

/// 115. 设置是否允许查看群成员资料（0=允许, 1=不允许）
pub async fn set_group_look_member_info(group_id: String, rule: i32) -> Result<()> {
    let (http, _) = get_http_and_user().await?;
    http.set_group_rule(&group_id, "lookMemberInfo", rule).await
}

/// 116. 设置是否允许通过群加成员好友（0=允许, 1=不允许）
pub async fn set_group_apply_member_friend(group_id: String, rule: i32) -> Result<()> {
    let (http, _) = get_http_and_user().await?;
    http.set_group_rule(&group_id, "applyMemberFriend", rule)
        .await
}

fn new_draft_message<T: serde::Serialize>(ct: i32, elem: &T) -> Result<FfiDraftMessage> {
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_millis() as i64;
    Ok(FfiDraftMessage {
        client_msg_id: format!("rust_{now_ms}_{ct}"),
        content_type: ct,
        content: serde_json::to_string(elem)?,
        send_time: now_ms,
    })
}

/// 117. 创建文本消息（两段式发送第 1 步）
pub fn create_text_message(text: String) -> Result<FfiDraftMessage> {
    new_draft_message(content_type::TEXT, &TextElem { content: text })
}

/// 118. 创建表情消息
pub fn create_face_message(index: i32, data: String) -> Result<FfiDraftMessage> {
    new_draft_message(content_type::FACE, &FaceElem { index, data })
}

/// 119. 创建位置消息
pub fn create_location_message(
    description: String,
    longitude: f64,
    latitude: f64,
) -> Result<FfiDraftMessage> {
    new_draft_message(
        content_type::LOCATION,
        &LocationElem {
            description,
            longitude,
            latitude,
        },
    )
}

/// 120. 创建自定义消息
pub fn create_custom_message(
    data: String,
    description: String,
    extension: String,
) -> Result<FfiDraftMessage> {
    new_draft_message(
        content_type::CUSTOM,
        &CustomElem {
            data,
            description,
            extension,
        },
    )
}

/// 121. 创建名片消息
pub fn create_card_message(
    user_id: String,
    nickname: String,
    face_url: String,
    ex: String,
) -> Result<FfiDraftMessage> {
    new_draft_message(
        content_type::CARD,
        &CardElem {
            user_id,
            nickname,
            face_url,
            ex,
        },
    )
}

/// 122. 创建引用消息
pub async fn create_quote_message(
    conversation_id: String,
    quoted_seq: i64,
    text: String,
) -> Result<FfiDraftMessage> {
    let db = get_db().await?;
    let quoted = db
        .get_message_by_seq(&conversation_id, quoted_seq)?
        .ok_or_else(|| anyhow::anyhow!("quoted message not found: seq={quoted_seq}"))?;
    let qm = build_quoted_msg(
        &quoted.conversation_id,
        quoted.seq,
        &quoted.server_msg_id,
        &quoted.send_id,
        quoted.content_type,
        &quoted.content,
        quoted.send_time,
    );
    new_draft_message(
        content_type::QUOTE,
        &QuoteElem {
            text,
            quote_message: Some(qm),
        },
    )
}

/// 123. 创建单条转发消息
pub async fn create_forward_message(
    conversation_id: String,
    seq: i64,
) -> Result<FfiDraftMessage> {
    let db = get_db().await?;
    let orig = db
        .get_message_by_seq(&conversation_id, seq)?
        .ok_or_else(|| anyhow::anyhow!("forward message not found: seq={seq}"))?;
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_millis() as i64;
    Ok(FfiDraftMessage {
        client_msg_id: format!("rust_{now_ms}_{}", orig.content_type),
        content_type: orig.content_type,
        content: orig.content,
        send_time: now_ms,
    })
}

/// 124. 通过 URL 创建图片消息
pub fn create_image_message_by_url(
    url: String,
    size: i64,
    mime: String,
) -> Result<FfiDraftMessage> {
    let pic = PictureBaseInfo {
        url,
        size,
        img_type: mime,
        ..Default::default()
    };
    new_draft_message(
        content_type::PICTURE,
        &PictureElem {
            source_picture: Some(pic.clone()),
            big_picture: Some(pic.clone()),
            snapshot_picture: Some(pic),
            ..Default::default()
        },
    )
}

/// 125. 通过 URL 创建语音消息
pub fn create_sound_message_by_url(
    url: String,
    size: i64,
    duration: i64,
    sound_type: String,
) -> Result<FfiDraftMessage> {
    new_draft_message(
        content_type::SOUND,
        &SoundElem {
            source_url: url,
            data_size: size,
            duration,
            sound_type,
            ..Default::default()
        },
    )
}

/// 126. 通过 URL 创建视频消息
pub fn create_video_message_by_url(
    video_url: String,
    video_size: i64,
    duration: i64,
    video_type: String,
    snapshot_url: String,
) -> Result<FfiDraftMessage> {
    new_draft_message(
        content_type::VIDEO,
        &VideoElem {
            video_url,
            video_size,
            duration,
            video_type,
            snapshot_url,
            ..Default::default()
        },
    )
}

/// 127. 通过 URL 创建文件消息
pub fn create_file_message_by_url(
    url: String,
    file_name: String,
    file_size: i64,
    file_type: String,
) -> Result<FfiDraftMessage> {
    new_draft_message(
        content_type::FILE,
        &FileElem {
            source_url: url,
            file_name,
            file_size,
            file_type,
            ..Default::default()
        },
    )
}

/// 128. 两段式发送消息（支持发送中状态队列、失败标记与 OfflinePushInfo）
pub async fn send_message(
    draft: FfiDraftMessage,
    recv_id: String,
    group_id: String,
    offline_push: Option<FfiOfflinePushInfo>,
    is_online_only: bool,
) -> Result<FfiMessage> {
    let (session_type, target_id) = if !group_id.is_empty() {
        (3, group_id.clone())
    } else {
        (1, recv_id.clone())
    };
    let conv_id = get_conversation_id_by_session_type(target_id.clone(), session_type).await?;
    let self_uid = state()
        .read()
        .await
        .user_id
        .clone()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let db = get_db().await?;

    let mut stored = StoredMessage {
        conversation_id: conv_id,
        seq: 0,
        server_msg_id: String::new(),
        client_msg_id: draft.client_msg_id.clone(),
        send_id: self_uid,
        content_type: draft.content_type,
        content: draft.content.clone(),
        send_time: draft.send_time,
        status: 1, // Sending
        local_ex: String::new(),
    };
    if !is_online_only {
        let _ = db.insert_sending_message(&stored, &recv_id, &group_id, session_type);
    }

    let push_param = offline_push.map(|p| OfflinePushParam {
        title: p.title,
        desc: p.desc,
        ex: p.ex,
        ios_push_sound: p.ios_push_sound,
        ios_badge_count: p.ios_badge_count,
        signal_info: p.signal_info,
    });

    let send_res = {
        let guard = state().read().await;
        let client = guard
            .client
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
        client
            .send_raw_msg(
                session_type,
                &target_id,
                &draft.client_msg_id,
                draft.content_type,
                draft.content.into_bytes(),
                push_param,
                is_online_only,
            )
            .await
    };

    match send_res {
        Ok(resp) => {
            let _ = db.remove_sending_message(&draft.client_msg_id);
            stored.server_msg_id = resp.server_msg_id;
            stored.send_time = resp.send_time;
            stored.status = 2; // Succeeded
            Ok(FfiMessage::from(stored))
        }
        Err(e) => {
            let _ = db.update_sending_message_status(&draft.client_msg_id, 3); // Failed
            Err(e)
        }
    }
}

/// 129. 高级历史消息查询（带 lastMinSeq 与 isEnd）
pub async fn get_advanced_history_message_list(
    conversation_id: String,
    start_seq: i64,
    count: i64,
) -> Result<FfiAdvancedHistoryResult> {
    let msgs = get_history_messages(conversation_id, start_seq, count).await?;
    let last_min_seq = msgs.last().map(|m| m.seq).unwrap_or(0);
    let is_end = (msgs.len() as i64) < count || last_min_seq <= 1;
    Ok(FfiAdvancedHistoryResult {
        message_list: msgs,
        last_min_seq,
        is_end,
    })
}

/// 130. 高级反向历史消息查询（seq > start_seq 正序）
pub async fn get_advanced_history_message_list_reverse(
    conversation_id: String,
    start_seq: i64,
    count: i64,
) -> Result<FfiAdvancedHistoryResult> {
    let db = get_db().await?;
    let list = db.list_messages_reverse(&conversation_id, start_seq, count)?;
    let msgs: Vec<FfiMessage> = list.into_iter().map(FfiMessage::from).collect();
    let last_min_seq = msgs.last().map(|m| m.seq).unwrap_or(start_seq);
    let is_end = (msgs.len() as i64) < count;
    Ok(FfiAdvancedHistoryResult {
        message_list: msgs,
        last_min_seq,
        is_end,
    })
}

/// 131. 高级本地消息搜索（支持多关键词、多消息类型、时间范围与分页）
pub async fn search_local_messages_advanced(
    conversation_id: Option<String>,
    keywords: Vec<String>,
    content_types: Vec<i32>,
    start_time: i64,
    end_time: i64,
    offset: i64,
    count: i64,
) -> Result<Vec<FfiMessage>> {
    let db = get_db().await?;
    let list = db.search_local_messages_advanced(
        conversation_id.as_deref(),
        &keywords,
        &content_types,
        start_time,
        end_time,
        offset,
        count,
    )?;
    Ok(list.into_iter().map(FfiMessage::from).collect())
}

/// 132. 按 clientMsgID 列表查找本地消息
pub async fn find_message_list(
    conversation_id: String,
    client_msg_ids: Vec<String>,
) -> Result<Vec<FfiMessage>> {
    let db = get_db().await?;
    let list = db.find_message_list(&conversation_id, &client_msg_ids)?;
    Ok(list.into_iter().map(FfiMessage::from).collect())
}

/// 133. 插入单聊消息到本地存储
pub async fn insert_single_message_to_local_storage(
    recv_id: String,
    send_id: String,
    draft: FfiDraftMessage,
) -> Result<FfiMessage> {
    let peer = if send_id == state().read().await.user_id.as_deref().unwrap_or("") {
        recv_id.clone()
    } else {
        send_id.clone()
    };
    let conv_id = get_conversation_id_by_session_type(peer, 1).await?;
    let db = get_db().await?;
    let seq = -(draft.send_time.abs());
    let msg = StoredMessage {
        conversation_id: conv_id,
        seq,
        server_msg_id: String::new(),
        client_msg_id: draft.client_msg_id,
        send_id,
        content_type: draft.content_type,
        content: draft.content,
        send_time: draft.send_time,
        status: 2,
        local_ex: String::new(),
    };
    db.insert_local_message(&msg, &recv_id)?;
    Ok(FfiMessage::from(msg))
}

/// 134. 插入群聊消息到本地存储
pub async fn insert_group_message_to_local_storage(
    group_id: String,
    send_id: String,
    draft: FfiDraftMessage,
) -> Result<FfiMessage> {
    let conv_id = get_conversation_id_by_session_type(group_id, 3).await?;
    let db = get_db().await?;
    let seq = -(draft.send_time.abs());
    let msg = StoredMessage {
        conversation_id: conv_id,
        seq,
        server_msg_id: String::new(),
        client_msg_id: draft.client_msg_id,
        send_id,
        content_type: draft.content_type,
        content: draft.content,
        send_time: draft.send_time,
        status: 2,
        local_ex: String::new(),
    };
    db.insert_local_message(&msg, "")?;
    Ok(FfiMessage::from(msg))
}

/// 135. 设置消息本地扩展字段 localEx
pub async fn set_message_local_ex(
    conversation_id: String,
    seq: i64,
    local_ex: String,
) -> Result<()> {
    let db = get_db().await?;
    db.set_message_local_ex(&conversation_id, seq, &local_ex)
}

/// 136. 通用文件/头像上传，返回最终可访问 URL
pub async fn upload_file(file_path: String, file_name: Option<String>) -> Result<String> {
    let (http, user_id) = get_http_and_user().await?;
    let override_name = file_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let (url, _, _, _, _) =
        upload_local_file(&http, &user_id, &file_path, "upload.bin", override_name).await?;
    Ok(url)
}
