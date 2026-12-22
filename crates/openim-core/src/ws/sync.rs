use anyhow::Result;
use openim_protocol::openim::sdkws::MsgData;

use crate::db::{
    LocalDb, StoredBlack, StoredConversation, StoredFriend, StoredFriendRequest, StoredGroup,
    StoredGroupMember, StoredGroupRequest,
};
use crate::http::OpenimHttpClient;
use crate::message::{content_type, group_at_type};

pub(super) fn update_conv_from_msgs(db: &LocalDb, self_user_id: &str, conv_id: &str, msgs: &[MsgData]) {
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
        log::error!("upsert conversation failed: {e}");
    }
}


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

