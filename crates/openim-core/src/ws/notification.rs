use std::sync::Arc;

use openim_protocol::openim::sdkws::MsgData;
use serde::Deserialize;
use tokio::sync::broadcast;

use crate::db::{LocalDb, StoredBlack, StoredFriend, StoredGroup};
use crate::http::{OpenimHttpClient, null_vec};
use crate::message::content_type;

use super::SdkEvent;
use super::constants::{
    FRIEND_NOTIFICATION_RANGE, FRIEND_RELATION_NOTIFICATION_RANGE,
    FRIEND_REQUEST_NOTIFICATION_RANGE, NOTIFY_CONVERSATION_REFRESH,
};
use super::sync::{sync_conversations_cache, sync_friends_and_blacks, sync_groups_cache};

#[derive(Deserialize)]
struct NotifyWrapper {
    #[serde(default)]
    detail: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BurnAfterReadingTips {
    #[serde(default)]
    is_private: Option<bool>,
    #[serde(default)]
    burn_duration: Option<i32>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ConvIdTips {
    #[serde(rename = "conversationID", default)]
    conversation_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RevokeTips {
    #[serde(rename = "conversationID", default)]
    conversation_id: String,
    seq: i64,
    #[serde(rename = "revokerUserID", alias = "revokerID", default)]
    revoker_user_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct MarkAsReadTips {
    #[serde(rename = "markAsReadUserID", default)]
    mark_as_read_user_id: String,
    #[serde(rename = "conversationID", default)]
    conversation_id: String,
    #[serde(default = "Vec::new", deserialize_with = "null_vec")]
    seqs: Vec<i64>,
    #[serde(default)]
    has_read_seq: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StreamTips {
    #[serde(rename = "conversationID", default)]
    conversation_id: String,
    #[serde(rename = "clientMsgID", default)]
    client_msg_id: String,
    #[serde(default)]
    start_index: i64,
    #[serde(default = "Vec::new", deserialize_with = "null_vec")]
    packets: Vec<String>,
    #[serde(default)]
    end: bool,
}

pub(super) fn handle_revoke_notification(
    db: &LocalDb,
    m: &MsgData,
    self_user_id: &str,
    event_tx: Option<&broadcast::Sender<SdkEvent>>,
) {
    match serde_json::from_slice::<NotifyWrapper>(&m.content) {
        Ok(wrapper) => match serde_json::from_str::<RevokeTips>(&wrapper.detail) {
            Ok(tips) => {
                let conv_id = if !tips.conversation_id.is_empty() {
                    tips.conversation_id
                } else if !m.group_id.is_empty() {
                    format!("sg_{}", m.group_id)
                } else if !m.send_id.is_empty() && !m.recv_id.is_empty() {
                    if m.send_id <= m.recv_id {
                        format!("si_{}_{}", m.send_id, m.recv_id)
                    } else {
                        format!("si_{}_{}", m.recv_id, m.send_id)
                    }
                } else {
                    log::warn!("revoke notification missing conversationID: {}", wrapper.detail);
                    return;
                };
                if let Err(e) =
                    db.mark_message_revoked(&conv_id, tips.seq, &tips.revoker_user_id)
                {
                    log::error!(
                        "mark_message_revoked failed (conv={conv_id}, seq={}): {e}",
                        tips.seq
                    );
                }
                let is_group = conv_id.starts_with("sg_");
                if is_group {
                    if let Err(e) = db.recalc_conversation_group_at_type(&conv_id, self_user_id) {
                        log::warn!("recalc_conversation_group_at_type failed (conv={conv_id}): {e}");
                    }
                }
                if let Some(tx) = event_tx {
                    let _ = tx.send(SdkEvent::MsgRevoked {
                        conversation_id: conv_id,
                        seq: tips.seq,
                    });
                    if is_group {
                        let _ = tx.send(SdkEvent::Notification {
                            content_type: super::constants::NOTIFY_CONVERSATION_REFRESH,
                            detail: String::new(),
                        });
                    }
                }
            }
            Err(e) => log::warn!("parse RevokeTips failed: {e}, detail={}", wrapper.detail),
        },
        Err(e) => log::warn!(
            "parse Revoke NotifyWrapper failed: {e}, content={}",
            String::from_utf8_lossy(&m.content)
        ),
    }
}

pub(super) fn handle_notification_msg(
    db: &Arc<LocalDb>,
    m: &MsgData,
    event_tx: &broadcast::Sender<SdkEvent>,
    self_user_id: &str,
    http: Option<&OpenimHttpClient>,
) {
    let ct = m.content_type;
    if ct == content_type::REVOKE_NOTIFICATION {
        handle_revoke_notification(db, m, self_user_id, Some(event_tx));
        return;
    }

    let detail = serde_json::from_slice::<NotifyWrapper>(&m.content)
        .map(|w| w.detail)
        .unwrap_or_else(|_| String::from_utf8_lossy(&m.content).into_owned());

    if ct == content_type::HAS_READ_RECEIPT || ct == content_type::SIGNAL_HAS_READ_RECEIPT {
        handle_read_receipt(db, ct, &detail, self_user_id, event_tx);
    } else if ct == content_type::CONVERSATION_CHANGE {
        handle_conversation_change(db, ct, detail, self_user_id, event_tx, http);
    } else if ct == content_type::CLEAR_CONVERSATION {
        handle_clear_conversation(db, ct, detail, event_tx);
    } else if ct == content_type::BURN_AFTER_READING {
        handle_burn_after_reading(db, m, ct, detail, event_tx);
    } else if FRIEND_NOTIFICATION_RANGE.contains(&ct) {
        handle_friend_notification(db, ct, detail, self_user_id, event_tx, http);
    } else if content_type::is_group_notification(ct) {
        handle_group_notification(db, ct, detail, self_user_id, event_tx, http);
    } else if ct == content_type::STREAM_MSG_NOTIFICATION {
        handle_stream_msg(&detail, event_tx);
    } else {
        let _ = event_tx.send(SdkEvent::Notification {
            content_type: ct,
            detail,
        });
    }
}

fn handle_read_receipt(
    db: &LocalDb,
    ct: i32,
    detail: &str,
    self_user_id: &str,
    event_tx: &broadcast::Sender<SdkEvent>,
) {
    let Ok(tips) = serde_json::from_str::<MarkAsReadTips>(detail) else {
        return;
    };
    if tips.conversation_id.is_empty() {
        return;
    }
    // 本人在其他端已读（单聊与群聊通用）：同步清零本地未读数并刷新会话列表
    if tips.mark_as_read_user_id == self_user_id {
        if let Err(e) = db.clear_unread(&tips.conversation_id) {
            log::warn!("clear_unread from self read receipt failed: {e}");
        } else {
            let _ = event_tx.send(SdkEvent::Notification {
                content_type: super::constants::NOTIFY_CONVERSATION_REFRESH,
                detail: String::new(),
            });
        }
        return;
    }
    if !tips.conversation_id.starts_with("si_") {
        return;
    }
    if tips.has_read_seq > 0 {
        let _ = db.upsert_peer_read_seq(&tips.conversation_id, tips.has_read_seq);
    }
    let msg_ids = match db.mark_messages_read_local(
        &tips.conversation_id,
        Some(self_user_id),
        tips.has_read_seq,
        &tips.seqs,
    ) {
        Ok(ids) => ids,
        Err(e) => {
            log::error!(
                "mark_messages_read_local failed (conv={}): {e}",
                tips.conversation_id
            );
            Vec::new()
        }
    };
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

fn handle_conversation_change(
    db: &Arc<LocalDb>,
    ct: i32,
    detail: String,
    self_user_id: &str,
    event_tx: &broadcast::Sender<SdkEvent>,
    http: Option<&OpenimHttpClient>,
) {
    let Some(client) = http.cloned() else {
        let _ = event_tx.send(SdkEvent::Notification {
            content_type: ct,
            detail,
        });
        return;
    };
    let db_clone = Arc::clone(db);
    let uid = self_user_id.to_string();
    let tx = event_tx.clone();
    tokio::spawn(async move {
        if let Err(e) = sync_conversations_cache(&client, &db_clone, &uid).await {
            log::warn!("sync_conversations_cache on notification({ct}) failed: {e}");
        }
        let _ = tx.send(SdkEvent::Notification {
            content_type: ct,
            detail,
        });
    });
}

fn handle_burn_after_reading(
    db: &LocalDb,
    m: &MsgData,
    ct: i32,
    detail: String,
    event_tx: &broadcast::Sender<SdkEvent>,
) {
    let conv_id = if !m.send_id.is_empty() && !m.recv_id.is_empty() {
        if m.send_id <= m.recv_id {
            format!("si_{}_{}", m.send_id, m.recv_id)
        } else {
            format!("si_{}_{}", m.recv_id, m.send_id)
        }
    } else {
        String::new()
    };
    if !conv_id.is_empty()
        && let Ok(tips) = serde_json::from_str::<BurnAfterReadingTips>(&detail)
        && let Some(is_private) = tips.is_private
    {
        let existing_burn = db
            .get_multiple_conversation(&[conv_id.clone()])
            .ok()
            .and_then(|v| v.into_iter().next())
            .map(|c| c.burn_duration)
            .filter(|&d| d > 0)
            .unwrap_or(30);
        let burn_duration = tips.burn_duration.filter(|&d| d > 0).unwrap_or(existing_burn);
        let _ = db.set_conversation_private_chat(&conv_id, is_private, burn_duration);
        let _ = event_tx.send(SdkEvent::Notification {
            content_type: NOTIFY_CONVERSATION_REFRESH,
            detail: conv_id,
        });
    }
    let _ = event_tx.send(SdkEvent::Notification {
        content_type: ct,
        detail,
    });
}

fn handle_clear_conversation(
    db: &LocalDb,
    ct: i32,
    detail: String,
    event_tx: &broadcast::Sender<SdkEvent>,
) {
    if let Ok(tips) = serde_json::from_str::<ConvIdTips>(&detail)
        && !tips.conversation_id.is_empty()
        && let Err(e) = db.clear_conversation_messages(&tips.conversation_id)
    {
        log::error!(
            "clear_conversation_messages failed (conv={}): {e}",
            tips.conversation_id
        );
    }
    let _ = event_tx.send(SdkEvent::Notification {
        content_type: ct,
        detail,
    });
}

fn handle_friend_notification(
    db: &Arc<LocalDb>,
    ct: i32,
    detail: String,
    self_user_id: &str,
    event_tx: &broadcast::Sender<SdkEvent>,
    http: Option<&OpenimHttpClient>,
) {
    let Some(client) = http.cloned() else {
        let _ = event_tx.send(SdkEvent::FriendChanged {
            content_type: ct,
            detail,
        });
        return;
    };
    let db_clone = Arc::clone(db);
    let uid = self_user_id.to_string();
    let tx = event_tx.clone();
    tokio::spawn(async move {
        if let Err(e) = sync_friends_and_blacks(&client, &db_clone, &uid).await {
            log::warn!("sync_friends_and_blacks on notification({ct}) failed: {e}");
        }
        let emitted_details = collect_friend_event_details(ct, &detail, &uid, &db_clone, &tx);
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
}

fn collect_friend_event_details(
    ct: i32,
    detail: &str,
    uid: &str,
    db: &LocalDb,
    tx: &broadcast::Sender<SdkEvent>,
) -> Vec<String> {
    let Ok(v) = serde_json::from_str::<serde_json::Value>(detail) else {
        return Vec::new();
    };
    if FRIEND_REQUEST_NOTIFICATION_RANGE.contains(&ct) {
        return v
            .get("request")
            .filter(|r| r.is_object())
            .map(|req| vec![req.to_string()])
            .unwrap_or_default();
    }
    if !FRIEND_RELATION_NOTIFICATION_RANGE.contains(&ct) {
        return Vec::new();
    }

    let target_uids = extract_friend_target_uids(ct, &v, uid);
    let friends = db.list_friends().unwrap_or_default();
    let blacks = if ct == content_type::BLACK_ADDED {
        db.list_blacks().unwrap_or_default()
    } else {
        Vec::new()
    };

    let mut emitted_details = Vec::new();
    for target in target_uids
        .into_iter()
        .filter(|s| !s.is_empty() && s != uid)
    {
        emitted_details.push(build_friend_event_detail(ct, &target, &friends, &blacks));
        if ct != content_type::BLACK_ADDED && ct != content_type::BLACK_DELETED {
            let conv_id = if uid <= target.as_str() {
                format!("si_{uid}_{target}")
            } else {
                format!("si_{target}_{uid}")
            };
            if let Ok(convs) = db.get_multiple_conversation(std::slice::from_ref(&conv_id))
                && !convs.is_empty()
            {
                let _ = tx.send(SdkEvent::Notification {
                    content_type: NOTIFY_CONVERSATION_REFRESH,
                    detail: conv_id,
                });
            }
        }
    }
    emitted_details
}

fn extract_friend_target_uids(ct: i32, v: &serde_json::Value, uid: &str) -> Vec<String> {
    if ct == content_type::FRIEND_INFO_UPDATED {
        return v
            .get("userID")
            .and_then(|s| s.as_str())
            .map(|s| vec![s.to_string()])
            .unwrap_or_default();
    }
    if ct == content_type::FRIENDS_INFO_UPDATE {
        return v
            .get("friendIDs")
            .and_then(|arr| arr.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|item| item.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default();
    }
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
}

fn build_friend_event_detail(
    ct: i32,
    target: &str,
    friends: &[StoredFriend],
    blacks: &[StoredBlack],
) -> String {
    if ct == content_type::BLACK_ADDED {
        if let Some(b) = blacks.iter().find(|b| b.user_id == target) {
            return serde_json::json!({
                "userID": b.user_id,
                "nickname": b.nickname,
                "faceURL": b.face_url,
                "createTime": b.create_time,
            })
            .to_string();
        }
        return serde_json::json!({ "userID": target }).to_string();
    }
    if ct == content_type::FRIEND_DELETED || ct == content_type::BLACK_DELETED {
        return serde_json::json!({ "userID": target }).to_string();
    }
    if let Some(f) = friends.iter().find(|f| f.user_id == target) {
        return serde_json::json!({
            "userID": f.user_id,
            "nickname": f.nickname,
            "faceURL": f.face_url,
            "remark": f.remark,
        })
        .to_string();
    }
    serde_json::json!({ "userID": target }).to_string()
}

fn handle_group_notification(
    db: &Arc<LocalDb>,
    ct: i32,
    detail: String,
    self_user_id: &str,
    event_tx: &broadcast::Sender<SdkEvent>,
    http: Option<&OpenimHttpClient>,
) {
    let Some(client) = http.cloned() else {
        let _ = event_tx.send(SdkEvent::GroupChanged {
            content_type: ct,
            detail,
        });
        return;
    };
    let db_clone = Arc::clone(db);
    let uid = self_user_id.to_string();
    let tx = event_tx.clone();
    tokio::spawn(async move {
        // 先用通知快照乐观更新本地，再同步服务端最新数据覆盖，避免延迟通知覆盖新状态
        let extra_group_info = apply_group_notification_snapshot(ct, &detail, &uid, &db_clone);
        if let Err(e) = sync_groups_cache(&client, &db_clone, &uid).await {
            log::warn!("sync_groups_cache on notification({ct}) failed: {e}");
        }
        if let Some(group_json) = extra_group_info {
            let _ = tx.send(SdkEvent::GroupChanged {
                content_type: content_type::GROUP_INFO_SET,
                detail: group_json,
            });
        }

        let (emitted_details, conv_ids) = normalize_group_event_details(ct, &detail, &db_clone);
        for cid in conv_ids {
            if let Ok(convs) = db_clone.get_multiple_conversation(std::slice::from_ref(&cid))
                && !convs.is_empty()
            {
                let _ = tx.send(SdkEvent::Notification {
                    content_type: NOTIFY_CONVERSATION_REFRESH,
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
}

fn apply_group_notification_snapshot(
    ct: i32,
    detail: &str,
    uid: &str,
    db: &LocalDb,
) -> Option<String> {
    let v = serde_json::from_str::<serde_json::Value>(detail).ok()?;
    let g = v.get("group").filter(|g| g.is_object())?;
    let gid = g
        .get("groupID")
        .and_then(|s| s.as_str())
        .unwrap_or_default()
        .to_string();
    if gid.is_empty() {
        return None;
    }

    let self_left_group = ct == content_type::GROUP_DISMISSED
        || (ct == content_type::MEMBER_QUIT
            && v.get("quitUser")
                .and_then(|u| u.get("userID"))
                .and_then(|s| s.as_str())
                == Some(uid))
        || (ct == content_type::MEMBER_KICKED
            && v.get("kickedUserList")
                .and_then(|arr| arr.as_array())
                .map(|arr| {
                    arr.iter()
                        .any(|u| u.get("userID").and_then(|s| s.as_str()) == Some(uid))
                })
                .unwrap_or(false));

    if self_left_group {
        if let Err(e) = db.delete_groups(std::slice::from_ref(&gid)) {
            log::error!("delete_groups failed (group={gid}): {e}");
        }
    } else {
        let stored = StoredGroup {
            group_id: gid.clone(),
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
            member_count: g.get("memberCount").and_then(|n| n.as_u64()).unwrap_or(0) as u32,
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
        if let Err(e) = db.upsert_groups(&[stored]) {
            log::error!("upsert_groups failed (group={gid}): {e}");
        }
    }

    matches!(
        ct,
        content_type::MEMBER_QUIT
            | content_type::GROUP_OWNER_TRANSFERRED
            | content_type::MEMBER_KICKED
            | content_type::MEMBER_INVITED
            | content_type::MEMBER_ENTER
    )
    .then(|| g.to_string())
}

fn handle_stream_msg(detail: &str, event_tx: &broadcast::Sender<SdkEvent>) {
    if let Ok(tips) = serde_json::from_str::<StreamTips>(detail) {
        let _ = event_tx.send(SdkEvent::StreamMsg {
            conversation_id: tips.conversation_id,
            client_msg_id: tips.client_msg_id,
            start_index: tips.start_index,
            packets: tips.packets,
            end: tips.end,
        });
    }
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
                && let Some(g) = groups.into_iter().find(|g| g.group_id == group_id)
            {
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
                    && !group_id.is_empty()
                    && !map.contains_key("groupID")
                {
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
                        && let Some(id) = g.get("groupID")
                    {
                        map.insert("groupID".to_string(), id.clone());
                    }
                    if !map.contains_key("groupName")
                        && let Some(name) = g.get("groupName")
                    {
                        map.insert("groupName".to_string(), name.clone());
                    }
                    if !map.contains_key("groupFaceURL")
                        && let Some(face) = g.get("faceURL")
                    {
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
    fn notification_tips_accept_null_vecs() {
        let read: MarkAsReadTips = serde_json::from_str(
            r#"{"markAsReadUserID":"u2","conversationID":"si_u1_u2","seqs":null,"hasReadSeq":10}"#,
        )
        .unwrap();
        assert!(read.seqs.is_empty());
        assert_eq!(read.has_read_seq, 10);

        let stream: StreamTips = serde_json::from_str(
            r#"{"conversationID":"si_u1_u2","clientMsgID":"c1","startIndex":0,"packets":null,"end":true}"#,
        )
        .unwrap();
        assert!(stream.packets.is_empty());
        assert!(stream.end);
    }
}
