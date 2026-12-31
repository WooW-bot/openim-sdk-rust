use std::collections::HashMap;
use anyhow::Result;
use openim_core::db::StoredFriend;
use openim_core::http::{GroupProfile, OpenimHttpClient, UserProfile};
use openim_core::message::session_type;
use openim_core::ws::sync_conversations_cache;
use super::types::{FfiConvRecvOpt, FfiConversation};
use super::{get_db, get_http_and_user, state};

pub async fn list_conversations() -> Result<Vec<FfiConversation>> {
    let (client, db, http) = {
        let guard = state().read().await;
        let db = guard
            .db
            .clone()
            .ok_or_else(|| anyhow::anyhow!("db not initialized"))?;
        (guard.client.clone(), db, guard.http.clone())
    };
    if let Some(client) = client {
        if let Err(e) = client.sync_messages().await {
            eprintln!("[openim_ffi] list_conversations sync_messages failed, falling back to local db: {e}");
        }
    }
    let list = db.list_conversations()?;

    let mut result: Vec<FfiConversation> = list.into_iter().map(FfiConversation::from).collect();
    enrich_conversations(&mut result, http.as_ref()).await;
    Ok(result)
}

async fn enrich_conversations(result: &mut [FfiConversation], http: Option<&OpenimHttpClient>) {
    let Some(http) = http else { return };
    // 收集所有单聊的 peer_id，一次性批量查出昵称和头像
    let peer_ids: Vec<String> = result
        .iter()
        .filter(|c| c.conversation_type == session_type::SINGLE && !c.peer_id.is_empty())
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
        // 先用本地 SQLite 好友缓存兜底，确保断网时仍显示备注/昵称与头像
        for c in result.iter_mut() {
            if c.conversation_type == session_type::SINGLE
                && let Some(f) = friend_map.get(&c.peer_id)
            {
                if !f.remark.is_empty() {
                    c.peer_nickname = f.remark.clone();
                } else if !f.nickname.is_empty() {
                    c.peer_nickname = f.nickname.clone();
                }
                if !f.face_url.is_empty() {
                    c.peer_face_url = f.face_url.clone();
                }
            }
        }
        if let Ok(users) = http.get_users_info(&peer_ids).await {
            let map: HashMap<String, UserProfile> =
                users.into_iter().map(|u| (u.user_id.clone(), u)).collect();
            for c in result.iter_mut() {
                if c.conversation_type == session_type::SINGLE {
                    if let Some(u) = map.get(&c.peer_id) {
                        if !u.nickname.is_empty() {
                            c.peer_nickname = u.nickname.clone();
                        }
                        if !u.face_url.is_empty() {
                            c.peer_face_url = u.face_url.clone();
                        }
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
        .filter(|c| {
            (c.conversation_type == session_type::GROUP
                || c.conversation_type == session_type::SUPER_GROUP)
                && !c.peer_id.is_empty()
        })
        .map(|c| c.peer_id.clone())
        .collect();
    if !group_ids.is_empty() {
        // 先用本地 SQLite 群资料缓存兜底，确保断网时仍显示群名与群头像
        if let Ok(db) = get_db().await {
            let group_map: HashMap<String, _> = db
                .list_groups()
                .unwrap_or_default()
                .into_iter()
                .map(|g| (g.group_id.clone(), g))
                .collect();
            for c in result.iter_mut() {
                if (c.conversation_type == session_type::GROUP
                    || c.conversation_type == session_type::SUPER_GROUP)
                    && let Some(g) = group_map.get(&c.peer_id)
                {
                    if !g.group_name.is_empty() {
                        c.peer_nickname = g.group_name.clone();
                    }
                    if !g.face_url.is_empty() {
                        c.peer_face_url = g.face_url.clone();
                    }
                }
            }
        }
        if let Ok(groups) = http.get_groups_info(&group_ids).await {
            let map: HashMap<String, GroupProfile> =
                groups.into_iter().map(|g| (g.group_id.clone(), g)).collect();
            for c in result.iter_mut() {
                if (c.conversation_type == session_type::GROUP
                    || c.conversation_type == session_type::SUPER_GROUP)
                    && let Some(g) = map.get(&c.peer_id)
                {
                    if !g.group_name.is_empty() {
                        c.peer_nickname = g.group_name.clone();
                    }
                    if !g.face_url.is_empty() {
                        c.peer_face_url = g.face_url.clone();
                    }
                }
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
        if let Some(ref uid) = user_id
            && conversation_id.starts_with("si_")
        {
            let _ = db.mark_incoming_messages_read_local(&conversation_id, uid, max_seq, &[]);
        }
        if let (Some(http), Some(user_id)) = (http, user_id) {
            if let Err(e) = http
                .mark_conversation_as_read(&user_id, &conversation_id, max_seq, &[])
                .await
            {
                eprintln!("[openim-ffi] mark_conversation_as_read server failed ({conversation_id}): {e}");
            }
        }
    }
    Ok(())
}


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


pub async fn set_conversation_draft(conversation_id: String, draft_text: String) -> Result<()> {
    let db = get_db().await?;
    db.set_conversation_draft(&conversation_id, &draft_text)
}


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


pub async fn get_conversation_list_split(
    offset: i64,
    count: i64,
) -> Result<Vec<FfiConversation>> {
    let (client, db, http) = {
        let guard = state().read().await;
        let db = guard
            .db
            .clone()
            .ok_or_else(|| anyhow::anyhow!("db not initialized"))?;
        (guard.client.clone(), db, guard.http.clone())
    };
    let mut list = db.list_conversations_split(offset, count)?;
    if list.is_empty()
        && let Some(client) = client
    {
        let _ = client.sync_messages().await;
        list = db.list_conversations_split(offset, count)?;
    }
    let mut result: Vec<FfiConversation> = list.into_iter().map(FfiConversation::from).collect();
    enrich_conversations(&mut result, http.as_ref()).await;
    Ok(result)
}

/// 96. 根据会话类型与目标 ID 计算标准 conversationID
pub async fn get_conversation_id_by_session_type(
    source_id: String,
    session_type: i32,
) -> Result<String> {
    if session_type == openim_core::message::session_type::SINGLE {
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

