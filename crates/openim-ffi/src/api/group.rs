use anyhow::Result;
use openim_core::db::StoredGroup;
use openim_core::ws::sync_group_members_cache;
use super::types::{
    FfiGroup, FfiGroupApplication, FfiGroupMember, stored_group_to_ffi, stored_member_to_ffi,
};
use super::{get_db, get_http_and_user, state};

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
    http.join_group(&user_id, &group_id, &req_msg, join_source, "")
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


pub async fn get_local_joined_groups() -> Result<Vec<FfiGroup>> {
    let db = get_db().await?;
    let list = db.list_groups()?;
    Ok(list.into_iter().map(stored_group_to_ffi).collect())
}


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

