use std::sync::Arc;

use openim_protocol::openim::sdkws::{
    MsgData, PushMessages, SubUserOnlineStatusTips, UserSendMsgResp,
};
use prost::Message as ProstMessage;
use tokio::sync::broadcast;

use crate::db::{LocalDb, StoredMessage};
use crate::http::OpenimHttpClient;

use super::constants::{
    CONTENT_TYPE_NOTIFICATION_MIN, ERR_CODE_KICKED_TOKEN, ERR_CODE_TOKEN_EXPIRED_RANGE,
    MSG_STATUS_SUCCEEDED, REQ_KICK_ONLINE_MSG, REQ_PUSH_MSG, REQ_SEND_MSG,
    REQ_SUB_USER_ONLINE_STATUS,
};
use super::envelope::{SdkType, decode_ws_resp};
use super::notification::handle_notification_msg;
use super::sync::update_conv_from_msgs;
use super::{OnlineStatusMap, PendingMap, SdkEvent};

/// 解析网关发来的 Binary 帧（JSON 或 Protobuf）并按 req_identifier 分发处理
#[allow(clippy::too_many_arguments)]
pub(super) fn handle_binary_msg(
    bytes: &[u8],
    sdk_type: SdkType,
    pending: &PendingMap,
    db: &Arc<LocalDb>,
    event_tx: &broadcast::Sender<SdkEvent>,
    self_user_id: &str,
    http: Option<&OpenimHttpClient>,
    online_statuses: Option<&OnlineStatusMap>,
) -> bool {
    // 1. 按协议类型解外层信封
    let resp = match decode_ws_resp(sdk_type, bytes) {
        Ok(r) => r,
        Err(e) => {
            log::warn!("parse ws response failed ({sdk_type:?}): {e}");
            return false;
        }
    };

    // 如果有正在等待该 msg_incr 的请求，先把回包交还给它；
    // 若同时携带 Token 失效/被踢错误码，仍需继续触发掉线事件并终止 WS 循环。
    let is_token_err = resp.err_code != 0 && ERR_CODE_TOKEN_EXPIRED_RANGE.contains(&resp.err_code);
    if let Some(tx) = pending.lock().unwrap().remove(&resp.msg_incr) {
        let _ = tx.send(resp.clone());
        if !is_token_err {
            return false;
        }
    }

    // 2. 检查服务端业务错误码（Token 失效/过期/被踢）
    if resp.err_code != 0 {
        log::warn!("server error: code={}, msg={}", resp.err_code, resp.err_msg);
        if is_token_err {
            if resp.err_code == ERR_CODE_KICKED_TOKEN {
                let _ = event_tx.send(SdkEvent::KickedOffline);
            } else {
                let _ = event_tx.send(SdkEvent::UserTokenExpired);
            }
            return true;
        }
        return false;
    }

    if resp.req_identifier == REQ_KICK_ONLINE_MSG {
        let _ = event_tx.send(SdkEvent::KickedOffline);
        return true;
    }

    if resp.data.is_empty() {
        return false;
    }

    let pb_bytes = resp.data;

    // 3. 按 req_identifier 解码对应的 Protobuf 结构体
    match resp.req_identifier {
        REQ_SEND_MSG => match UserSendMsgResp::decode(pb_bytes.as_slice()) {
            Ok(r) => log::debug!(
                "SendMsg OK -> server_msg_id={}, client_msg_id={}",
                r.server_msg_id,
                r.client_msg_id
            ),
            Err(e) => log::warn!("decode UserSendMsgResp failed: {e}"),
        },
        REQ_PUSH_MSG => match PushMessages::decode(pb_bytes.as_slice()) {
            Ok(push) => handle_push_messages(&push, db, event_tx, self_user_id, http),
            Err(e) => log::warn!("decode PushMessages failed: {e}"),
        },
        REQ_SUB_USER_ONLINE_STATUS => match SubUserOnlineStatusTips::decode(pb_bytes.as_slice()) {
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
            Err(e) => log::warn!("decode SubUserOnlineStatusTips failed: {e}"),
        },
        other => log::debug!("Unhandled req_identifier={other}"),
    }
    false
}

pub(super) fn advance_conv_seq(db: &LocalDb, conv_id: &str, msgs: &[MsgData]) {
    let Some(max_seq) = msgs.iter().map(|m| m.seq).max() else {
        return;
    };
    let cur = db.get_conv_seq(conv_id).unwrap_or(0);
    if max_seq > cur
        && let Err(e) = db.upsert_conv_seq(conv_id, max_seq)
    {
        log::error!("upsert_conv_seq failed (conv={conv_id}, seq={max_seq}): {e}");
    }
}

fn handle_push_messages(
    push: &PushMessages,
    db: &Arc<LocalDb>,
    event_tx: &broadcast::Sender<SdkEvent>,
    self_user_id: &str,
    http: Option<&OpenimHttpClient>,
) {
    for (conv_id, pull) in &push.msgs {
        let mut pre_read_ids: std::collections::HashSet<String> =
            std::collections::HashSet::new();
        let persist_msgs: Vec<MsgData> = pull.msgs.iter().filter(|m| m.seq > 0).cloned().collect();
        if !persist_msgs.is_empty() {
            // 仅在消息落库成功后推进 conv_seq 与会话摘要，避免写失败时后续离线同步漏消息
            match db.save_messages(conv_id, &persist_msgs) {
                Ok(()) => {
                    if let Ok(peer_seq) = db.get_peer_read_seq(conv_id)
                        && peer_seq > 0
                        && let Ok(updated) = db.mark_messages_read_local(
                            conv_id,
                            Some(self_user_id),
                            peer_seq,
                            &[],
                        )
                    {
                        pre_read_ids.extend(updated);
                    }
                    let prev_seq = db.get_conv_seq(conv_id).unwrap_or(0);
                    advance_conv_seq(db, conv_id, &persist_msgs);
                    update_conv_from_msgs(db, self_user_id, conv_id, &persist_msgs, prev_seq);
                }
                Err(e) => log::error!("save push msgs failed (conv={conv_id}): {e}"),
            }
        }
        for m in &pull.msgs {
            if m.content_type >= CONTENT_TYPE_NOTIFICATION_MIN {
                handle_notification_msg(db, m, event_tx, self_user_id, http);
            }
            let local_ex = if pre_read_ids.contains(&m.client_msg_id) {
                r#"{"isRead":true}"#.to_string()
            } else {
                String::new()
            };
            let _ = event_tx.send(SdkEvent::NewMessage(StoredMessage {
                conversation_id: conv_id.clone(),
                seq: m.seq,
                server_msg_id: m.server_msg_id.clone(),
                client_msg_id: m.client_msg_id.clone(),
                send_id: m.send_id.clone(),
                content_type: m.content_type,
                content: String::from_utf8_lossy(&m.content).into_owned(),
                send_time: m.send_time,
                status: MSG_STATUS_SUCCEEDED,
                local_ex,
            }));
            log::debug!(
                "PushMsg [conv={conv_id} seq={}] from={} content={}",
                m.seq,
                m.send_id,
                String::from_utf8_lossy(&m.content)
            );
        }
    }
    for (conv_id, pull) in &push.notification_msgs {
        advance_conv_seq(db, conv_id, &pull.msgs);
        for m in &pull.msgs {
            log::debug!(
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
