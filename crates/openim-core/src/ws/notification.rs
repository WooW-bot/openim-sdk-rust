use std::sync::Arc;

use openim_protocol::openim::sdkws::MsgData;
use serde::Deserialize;
use tokio::sync::broadcast;

use crate::db::{LocalDb, StoredGroup};
use crate::http::OpenimHttpClient;
use crate::message::content_type;

use super::SdkEvent;
use super::sync::{sync_conversations_cache, sync_friends_and_blacks, sync_groups_cache};

pub(super) fn handle_revoke_notification(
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
                    log::warn!("sync_conversations_cache on notification(1300) failed: {e}");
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
                    log::warn!("sync_friends_and_blacks on notification({ct}) failed: {e}");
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

    if content_type::is_group_notification(ct) {
        if let Some(client) = http.cloned() {
            let db_clone = Arc::clone(db);
            let uid = self_user_id.to_string();
            let tx = event_tx.clone();
            tokio::spawn(async move {
                if let Err(e) = sync_groups_cache(&client, &db_clone, &uid).await {
                    log::warn!("sync_groups_cache on notification({ct}) failed: {e}");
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

