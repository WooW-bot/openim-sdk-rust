pub mod conversation;
pub mod friend;
pub mod group;
pub mod message;
pub mod types;
pub mod user;

pub use conversation::*;
pub use friend::*;
pub use group::*;
pub use message::*;
pub use types::*;
pub use user::*;

use std::sync::{Arc, OnceLock};

use crate::frb_generated::StreamSink;
use anyhow::Result;
use flutter_rust_bridge::frb;
use openim_core::db::LocalDb;
use openim_core::http::OpenimHttpClient;
use openim_core::ws::{SdkEvent, WsClient, connect_with_http, sync_all_caches};
use openim_core::{LoginStatus, Platform};
use tokio::sync::RwLock;

pub(crate) struct SdkState {
    pub(crate) client: Option<Arc<WsClient>>,
    pub(crate) db: Option<Arc<LocalDb>>,
    pub(crate) http: Option<OpenimHttpClient>,
    pub(crate) user_id: Option<String>,
    pub(crate) api_addr: Option<String>,
    pub(crate) ws_addr: Option<String>,
    pub(crate) db_path: Option<String>,
    pub(crate) platform_id: i32,
    pub(crate) login_status: LoginStatus,
}

static STATE: OnceLock<RwLock<SdkState>> = OnceLock::new();

pub(crate) fn state() -> &'static RwLock<SdkState> {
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


#[frb(init)]
pub fn init_app() {
    flutter_rust_bridge::setup_default_user_utils();
}

/// 1. 生产环境登录（使用业务服务端下发的 token 直接建连）
pub async fn login_with_token(
    api_addr: String,
    ws_addr: String,
    user_id: String,
    token: String,
    platform_id: i32,
    db_path: String,
) -> Result<()> {
    let platform = Platform::from_id(platform_id);

    {
        let mut guard = state().write().await;
        if let Some(old) = guard.client.take() {
            old.close();
        }
        guard.login_status = LoginStatus::Logging;
    }

    // Open local SQLite first (offline-first, matching WeChat): even if the
    // remote handshake fails (offline / server 500), cached conversations,
    // messages, and contacts remain readable immediately.
    let db = Arc::new(LocalDb::open(&db_path)?);
    let http = OpenimHttpClient::new(&api_addr, Some(token.clone()))?;
    {
        let mut guard = state().write().await;
        guard.db = Some(Arc::clone(&db));
        guard.http = Some(http.clone());
        guard.user_id = Some(user_id.clone());
        guard.api_addr = Some(api_addr.clone());
        guard.ws_addr = Some(ws_addr.clone());
        guard.db_path = Some(db_path.clone());
        guard.platform_id = platform_id;
    }

    let res: Result<WsClient> = connect_with_http(
        &ws_addr,
        &user_id,
        &token,
        platform,
        Arc::clone(&db),
        Some(http.clone()),
    )
    .await;

    let mut guard = state().write().await;
    match res {
        Ok(client) => {
            let http = http.with_event_tx(client.event_sender());
            let http_warm = http.clone();
            let db_warm = Arc::clone(&db);
            let uid_warm = user_id.clone();
            tokio::spawn(async move {
                let _ = sync_all_caches(&http_warm, &db_warm, &uid_warm).await;
            });

            // Global burn-after-reading expiration scheduler (Telegram/Signal style):
            // deletes expired messages and notifies Dart to refresh conversation rows
            // even while the user is not inside that chat page.
            let db_burn = Arc::clone(&db);
            let tx_burn = client.event_sender();
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(std::time::Duration::from_secs(2));
                loop {
                    ticker.tick().await;
                    let still_active = state()
                        .read()
                        .await
                        .db
                        .as_ref()
                        .map(|d| Arc::ptr_eq(d, &db_burn))
                        .unwrap_or(false);
                    if !still_active {
                        break;
                    }
                    let now_ms = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_millis() as i64)
                        .unwrap_or(0);
                    if let Ok(cids) = db_burn.cleanup_expired_burn_messages_with_cids(now_ms) {
                        for cid in cids {
                            let _ = tx_burn.send(openim_core::ws::SdkEvent::Notification {
                                content_type: openim_core::message::content_type::CONVERSATION_CHANGE,
                                detail: serde_json::json!({ "conversationID": cid }).to_string(),
                            });
                        }
                    }
                }
            });

            guard.client = Some(Arc::new(client));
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

    loop {
        let ev = match rx.recv().await {
            Ok(ev) => ev,
            Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                eprintln!("[openim-ffi] listen_events lagged, skipped {skipped} events");
                continue;
            }
            Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                eprintln!("[openim-ffi] listen_events channel closed");
                break;
            }
        };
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
            SdkEvent::UploadProgress {
                client_msg_id,
                progress,
            } => FfiEvent::UploadProgress {
                client_msg_id,
                progress,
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


pub(crate) async fn get_client() -> Result<Arc<WsClient>> {
    let guard = state().read().await;
    guard
        .client
        .clone()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))
}

pub(crate) async fn get_http_and_user() -> Result<(OpenimHttpClient, String)> {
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
pub(crate) async fn upload_local_file(
    http: &OpenimHttpClient,
    user_id: &str,
    file_path: &str,
    default_name: &str,
    override_name: Option<&str>,
) -> Result<(String, String, i64, String, String)> {
    let path_obj = std::path::Path::new(file_path);
    let size = std::fs::metadata(path_obj)?.len() as i64;
    let file_name = override_name
        .map(str::trim)
        .filter(|s| !s.is_empty())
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
    let noop: std::sync::Arc<dyn Fn(u64, u64) + Send + Sync> = std::sync::Arc::new(|_, _| {});
    let url = http
        .upload_file_from_path_with_progress(user_id, path_obj, &file_name, &mime, noop)
        .await?;
    Ok((url, file_name, size, ext, mime))
}

/// Read (width, height) from common image headers (PNG, GIF, JPEG, WebP).
/// Falls back to (200, 200) if the format cannot be parsed so UI widgets never collapse to 0x0.
pub(crate) fn read_image_dimensions(path: &str) -> (i32, i32) {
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

pub(crate) async fn get_db() -> Result<Arc<LocalDb>> {
    let guard = state().read().await;
    guard
        .db
        .clone()
        .ok_or_else(|| anyhow::anyhow!("db not initialized"))
}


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


pub async fn sync_caches() -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    let db = get_db().await?;
    sync_all_caches(&http, &db, &user_id).await
}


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
    let client = get_client().await?;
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

/// 上传文件/图片并通过事件流上报真实字节级进度（节流至变化 >= 1%）
pub async fn upload_file_with_progress(
    file_path: String,
    file_name: Option<String>,
    client_msg_id: String,
) -> Result<String> {
    let (http, user_id, event_tx, db) = {
        let guard = state().read().await;
        let http = guard
            .http
            .clone()
            .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
        let user_id = guard
            .user_id
            .clone()
            .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
        let event_tx = guard
            .client
            .as_ref()
            .map(|c| c.event_sender());
        let db = guard.db.clone();
        (http, user_id, event_tx, db)
    };
    let path_obj = std::path::Path::new(&file_path);
    let resolved_name = file_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| {
            path_obj
                .file_name()
                .and_then(|n| n.to_str())
                .map(str::to_string)
        })
        .unwrap_or_else(|| "upload.bin".to_string());
    let ext = path_obj
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_default();
    let mime = infer_mime(&ext).to_string();

    let last_pct = std::sync::Arc::new(std::sync::atomic::AtomicI32::new(-1));
    let on_progress: std::sync::Arc<dyn Fn(u64, u64) + Send + Sync> = {
        let last_pct = std::sync::Arc::clone(&last_pct);
        let cid = client_msg_id.clone();
        std::sync::Arc::new(move |uploaded, total| {
            if cid.is_empty() || total == 0 {
                return;
            }
            let pct = ((uploaded.saturating_mul(100)) / total).min(100) as i32;
            let prev = last_pct.load(std::sync::atomic::Ordering::Relaxed);
            if pct != prev && (pct >= 100 || pct > prev) {
                last_pct.store(pct, std::sync::atomic::Ordering::Relaxed);
                if let Some(tx) = &event_tx {
                    let _ = tx.send(SdkEvent::UploadProgress {
                        client_msg_id: cid.clone(),
                        progress: pct,
                    });
                }
            }
        })
    };

    let cancel_id = if client_msg_id.is_empty() {
        None
    } else {
        Some(client_msg_id.as_str())
    };
    http.upload_file_from_path_resumable_cancellable(
        &user_id,
        path_obj,
        &resolved_name,
        &mime,
        db.as_deref(),
        cancel_id,
        on_progress,
    )
    .await
}

/// 主动取消正在进行的分片上传（传入对应的 `client_msg_id`）
pub fn cancel_upload(cancel_id: String) -> bool {
    openim_core::http::cancel_upload(&cancel_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use openim_core::db::{StoredConversation, StoredFriend, StoredGroup, StoredMessage};
    use openim_core::message::{content_type, msg_status, session_type};

    #[test]
    fn draft_message_builders_produce_expected_content_types() {
        let txt = create_text_message("hello".to_string()).unwrap();
        assert_eq!(txt.content_type, content_type::TEXT);
        assert!(!txt.client_msg_id.is_empty());
        assert!(txt.content.contains("hello"));

        let face = create_face_message(3, "emoji".to_string()).unwrap();
        assert_eq!(face.content_type, content_type::FACE);

        let loc = create_location_message("Beijing".to_string(), 116.4, 39.9).unwrap();
        assert_eq!(loc.content_type, content_type::LOCATION);

        let card = create_card_message(
            "u1".to_string(),
            "Alice".to_string(),
            "".to_string(),
            "".to_string(),
        )
        .unwrap();
        assert_eq!(card.content_type, content_type::CARD);
    }

    #[test]
    fn ffi_type_conversions_preserve_core_fields() {
        let msg = FfiMessage::from(StoredMessage {
            conversation_id: "si_u1_u2".to_string(),
            seq: 12,
            server_msg_id: "srv1".to_string(),
            client_msg_id: "cli1".to_string(),
            send_id: "u1".to_string(),
            content_type: content_type::TEXT,
            content: r#"{"content":"hi"}"#.to_string(),
            send_time: 123456,
            status: msg_status::SUCCEEDED,
            local_ex: String::new(),
        });
        assert_eq!(msg.seq, 12);
        assert_eq!(msg.status, msg_status::SUCCEEDED);

        let conv = FfiConversation::from(StoredConversation {
            conversation_id: "sg_g1".to_string(),
            conversation_type: session_type::SUPER_GROUP,
            peer_id: "g1".to_string(),
            unread_count: 5,
            is_pinned: true,
            ..Default::default()
        });
        assert_eq!(conv.conversation_type, session_type::SUPER_GROUP);
        assert_eq!(conv.unread_count, 5);
        assert!(conv.is_pinned);

        let friend = stored_friend_to_ffi(StoredFriend {
            user_id: "u2".to_string(),
            nickname: "Bob".to_string(),
            face_url: "".to_string(),
            remark: "Bobby".to_string(),
        });
        assert_eq!(friend.remark, "Bobby");

        let group = stored_group_to_ffi(StoredGroup {
            group_id: "g1".to_string(),
            group_name: "Team".to_string(),
            face_url: "".to_string(),
            member_count: 4,
            owner_user_id: "u1".to_string(),
            notification: "notice".to_string(),
        });
        assert_eq!(group.member_count, 4);
    }

    #[test]
    fn read_image_dimensions_falls_back_when_missing() {
        assert_eq!(read_image_dimensions("/nonexistent/path/image.png"), (200, 200));
    }
}
