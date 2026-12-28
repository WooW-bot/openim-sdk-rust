use anyhow::Result;
use openim_protocol::openim::sdkws::MsgData;

use crate::db::{
    LocalDb, StoredBlack, StoredConversation, StoredFriend, StoredFriendRequest, StoredGroup,
    StoredGroupMember, StoredGroupRequest,
};
use crate::http::{
    FriendProfile, GroupMemberProfile, GroupProfile, OpenimHttpClient, group_member_filter,
};
use crate::message::{content_type, group_at_type};

use super::constants::{CONTENT_TYPE_NOTIFICATION_MIN, SESSION_TYPE_SINGLE};

const GROUP_MEMBER_PAGE_SIZE: i32 = 200;

enum FullSyncMode {
    /// 增量同步已成功，无需全量拉取
    NotNeeded,
    /// 服务端要求全量，完成后更新本地 version_sync
    Required { version_id: String, version: u64 },
    /// 增量接口失败降级为全量，完成后不覆写本地 version_sync
    Fallback,
}

fn to_stored_friend(f: FriendProfile) -> StoredFriend {
    StoredFriend {
        user_id: f.friend_user.user_id,
        nickname: f.friend_user.nickname,
        face_url: f.friend_user.face_url,
        remark: f.remark,
    }
}

fn to_stored_group(g: GroupProfile) -> StoredGroup {
    StoredGroup {
        group_id: g.group_id,
        group_name: g.group_name,
        face_url: g.face_url,
        member_count: g.member_count,
        owner_user_id: g.owner_user_id,
        notification: g.notification,
    }
}

fn to_stored_member(m: GroupMemberProfile) -> StoredGroupMember {
    StoredGroupMember {
        group_id: m.group_id,
        user_id: m.user_id,
        role_level: m.role_level,
        join_time: m.join_time,
        nickname: m.nickname,
        face_url: m.face_url,
        mute_end_time: m.mute_end_time,
    }
}

async fn fetch_all_group_members(
    http: &OpenimHttpClient,
    group_id: &str,
) -> Result<Vec<GroupMemberProfile>> {
    let mut all = Vec::new();
    let mut page = 1;
    loop {
        let batch = http
            .get_group_member_list(group_id, group_member_filter::ALL, page, GROUP_MEMBER_PAGE_SIZE)
            .await?;
        let count = batch.len();
        all.extend(batch);
        if count < GROUP_MEMBER_PAGE_SIZE as usize {
            break;
        }
        page += 1;
    }
    Ok(all)
}

pub(super) fn update_conv_from_msgs(
    db: &LocalDb,
    self_user_id: &str,
    conv_id: &str,
    msgs: &[MsgData],
    prev_seq: i64,
) {
    // 系统通知会话（n_ 开头）不放进聊天会话列表
    if conv_id.starts_with("n_") {
        return;
    }
    // 过滤掉“正在输入”提示（content_type == TYPING），取最后一条真实消息
    let Some(last) = msgs.iter().rev().find(|m| m.content_type != content_type::TYPING) else {
        return;
    };

    let peer_id = if last.session_type == SESSION_TYPE_SINGLE {
        if last.send_id == self_user_id {
            last.recv_id.clone()
        } else {
            last.send_id.clone()
        }
    } else {
        last.group_id.clone()
    };

    // 仅累计 seq > prev_seq 且允许计入未读的真实聊天消息，防止重复拉取/通知/已读历史虚增未读数
    let unread_delta = msgs
        .iter()
        .filter(|m| {
            m.seq > prev_seq
                && m.send_id != self_user_id
                && m.content_type != content_type::TYPING
                && m.content_type < CONTENT_TYPE_NOTIFICATION_MIN
                && !matches!(m.options.get("unreadCount"), Some(false))
        })
        .count() as i64;

    let mut has_at_me = false;
    let mut has_at_all = false;
    for m in msgs {
        if m.seq > prev_seq
            && m.send_id != self_user_id
            && m.content_type == content_type::AT_TEXT
            && let Ok(v) = serde_json::from_slice::<serde_json::Value>(&m.content)
            && let Some(arr) = v.get("atUserList").and_then(|a| a.as_array())
        {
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
    let full_sync = match http
        .get_incremental_friends(user_id, &ver.version_id, ver.version)
        .await
    {
        Ok(resp) if !resp.full => {
            if !resp.delete.is_empty() {
                db.delete_friends(&resp.delete)?;
            }
            let upserts: Vec<StoredFriend> = resp
                .insert
                .into_iter()
                .chain(resp.update)
                .map(to_stored_friend)
                .collect();
            db.upsert_friends(&upserts)?;
            if !resp.version_id.is_empty() {
                db.upsert_version_sync("friends", user_id, &resp.version_id, resp.version)?;
            }
            FullSyncMode::NotNeeded
        }
        Ok(resp) => FullSyncMode::Required {
            version_id: resp.version_id,
            version: resp.version,
        },
        Err(e) => {
            log::warn!("incremental friends sync failed, falling back to full: {e}");
            FullSyncMode::Fallback
        }
    };

    if !matches!(full_sync, FullSyncMode::NotNeeded) {
        let friends = http.get_friend_list(user_id).await?;
        let stored_friends: Vec<StoredFriend> =
            friends.into_iter().map(to_stored_friend).collect();
        db.replace_friends(&stored_friends)?;
        if let FullSyncMode::Required {
            version_id,
            version,
        } = full_sync
            && !version_id.is_empty()
        {
            db.upsert_version_sync("friends", user_id, &version_id, version)?;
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
    let full_sync = match http
        .get_incremental_join_groups(user_id, &ver.version_id, ver.version)
        .await
    {
        Ok(resp) if !resp.full => {
            if !resp.delete.is_empty() {
                db.delete_groups(&resp.delete)?;
            }
            let upserts: Vec<StoredGroup> = resp
                .insert
                .into_iter()
                .chain(resp.update)
                .map(to_stored_group)
                .collect();
            db.upsert_groups(&upserts)?;
            if !resp.version_id.is_empty() {
                db.upsert_version_sync("groups", user_id, &resp.version_id, resp.version)?;
            }
            FullSyncMode::NotNeeded
        }
        Ok(resp) => FullSyncMode::Required {
            version_id: resp.version_id,
            version: resp.version,
        },
        Err(e) => {
            log::warn!("incremental groups sync failed, falling back to full: {e}");
            FullSyncMode::Fallback
        }
    };

    if !matches!(full_sync, FullSyncMode::NotNeeded) {
        let groups = http.get_joined_group_list(user_id).await?;
        let stored_groups: Vec<StoredGroup> = groups.into_iter().map(to_stored_group).collect();
        db.replace_groups(&stored_groups)?;
        if let FullSyncMode::Required {
            version_id,
            version,
        } = full_sync
            && !version_id.is_empty()
        {
            db.upsert_version_sync("groups", user_id, &version_id, version)?;
        }
    }
    Ok(())
}

/// 增量同步指定群组的群成员到本地 SQLite（全量兜底自动分页拉取全部成员）
pub async fn sync_group_members_cache(
    http: &OpenimHttpClient,
    db: &LocalDb,
    group_id: &str,
) -> Result<()> {
    let ver = db.get_version_sync("group_members", group_id)?;
    let full_sync = match http
        .get_incremental_group_members_batch(group_id, &ver.version_id, ver.version)
        .await
    {
        Ok(resp) if !resp.full => {
            if !resp.delete.is_empty() {
                db.delete_group_members(group_id, &resp.delete)?;
            }
            let upserts: Vec<StoredGroupMember> = resp
                .insert
                .into_iter()
                .chain(resp.update)
                .map(to_stored_member)
                .collect();
            db.upsert_group_members(&upserts)?;
            if !resp.version_id.is_empty() {
                db.upsert_version_sync("group_members", group_id, &resp.version_id, resp.version)?;
            }
            FullSyncMode::NotNeeded
        }
        Ok(resp) => FullSyncMode::Required {
            version_id: resp.version_id,
            version: resp.version,
        },
        Err(e) => {
            log::warn!(
                "incremental group members sync failed (group={group_id}), falling back to full: {e}"
            );
            FullSyncMode::Fallback
        }
    };

    if !matches!(full_sync, FullSyncMode::NotNeeded) {
        let members = fetch_all_group_members(http, group_id).await?;
        let stored: Vec<StoredGroupMember> = members.into_iter().map(to_stored_member).collect();
        db.replace_group_members(group_id, &stored)?;
        if let FullSyncMode::Required {
            version_id,
            version,
        } = full_sync
            && !version_id.is_empty()
        {
            db.upsert_version_sync("group_members", group_id, &version_id, version)?;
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
    match http.get_recv_friend_application_list(user_id).await {
        Ok(f_reqs) => {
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
            if let Err(e) = db.replace_friend_requests(&stored) {
                log::error!("replace friend requests failed: {e}");
            }
        }
        Err(e) => log::warn!("get recv friend application list failed: {e}"),
    }
    match http.get_recv_group_application_list(user_id).await {
        Ok(g_reqs) => {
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
            if let Err(e) = db.replace_group_requests(&stored) {
                log::error!("replace group requests failed: {e}");
            }
        }
        Err(e) => log::warn!("get recv group application list failed: {e}"),
    }
    Ok(())
}

/// 同步服务端会话配置（置顶/免打扰/阅后即焚）到本地 SQLite（优先走版本号增量同步）
pub async fn sync_conversations_cache(
    http: &OpenimHttpClient,
    db: &LocalDb,
    user_id: &str,
) -> Result<()> {
    let apply_settings = |convs: Vec<crate::http::ServerConversation>| {
        for c in convs {
            let peer_id = if c.conversation_type == SESSION_TYPE_SINGLE {
                c.user_id
            } else {
                c.group_id
            };
            if let Err(e) = db.sync_conversation_settings(
                &c.conversation_id,
                c.conversation_type,
                &peer_id,
                c.is_pinned,
                c.recv_msg_opt,
                c.is_private_chat,
                c.burn_duration,
            ) {
                log::error!(
                    "sync conversation settings failed (conv={}): {e}",
                    c.conversation_id
                );
            }
        }
    };

    let ver = db.get_version_sync("conversations", user_id)?;
    let full_sync = match http
        .get_incremental_conversations(user_id, &ver.version_id, ver.version)
        .await
    {
        Ok(resp) if !resp.full => {
            if !resp.delete.is_empty()
                && let Err(e) = db.delete_conversations(&resp.delete)
            {
                log::error!("delete incremental conversations failed: {e}");
            }
            let upserts: Vec<crate::http::ServerConversation> =
                resp.insert.into_iter().chain(resp.update).collect();
            apply_settings(upserts);
            if !resp.version_id.is_empty() {
                db.upsert_version_sync("conversations", user_id, &resp.version_id, resp.version)?;
            }
            FullSyncMode::NotNeeded
        }
        Ok(resp) => FullSyncMode::Required {
            version_id: resp.version_id,
            version: resp.version,
        },
        Err(e) => {
            log::warn!("incremental conversations sync failed, falling back to full: {e}");
            FullSyncMode::Fallback
        }
    };

    if !matches!(full_sync, FullSyncMode::NotNeeded) {
        let convs = http.get_all_conversations(user_id).await?;
        apply_settings(convs);
        if let FullSyncMode::Required {
            version_id,
            version,
        } = full_sync
            && !version_id.is_empty()
        {
            db.upsert_version_sync("conversations", user_id, &version_id, version)?;
        }
    }
    Ok(())
}

/// 全量刷新好友、黑名单、群组、会话配置与申请记录本地缓存（单项失败记录日志，不中断其余同步）
pub async fn sync_all_caches(http: &OpenimHttpClient, db: &LocalDb, user_id: &str) -> Result<()> {
    if let Err(e) = sync_friends_and_blacks(http, db, user_id).await {
        log::warn!("sync_friends_and_blacks failed: {e}");
    }
    if let Err(e) = sync_groups_cache(http, db, user_id).await {
        log::warn!("sync_groups_cache failed: {e}");
    }
    if let Err(e) = sync_requests_cache(http, db, user_id).await {
        log::warn!("sync_requests_cache failed: {e}");
    }
    if let Err(e) = sync_conversations_cache(http, db, user_id).await {
        log::warn!("sync_conversations_cache failed: {e}");
    }
    Ok(())
}
