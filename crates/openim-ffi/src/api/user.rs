use std::collections::HashMap;
use anyhow::Result;
use openim_core::db::StoredUser;
use super::types::{FfiUserProfile, FfiUserStatus};
use super::{get_db, get_http_and_user, state};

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
