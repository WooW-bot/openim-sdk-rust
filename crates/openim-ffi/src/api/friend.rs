use anyhow::Result;
use super::types::{FfiBlackInfo, FfiFriend, FfiFriendApplication, stored_friend_to_ffi};
use super::{get_db, get_http_and_user};

pub async fn get_friend_list() -> Result<Vec<FfiFriend>> {
    if let Ok((http, user_id)) = get_http_and_user().await {
        match http.get_friend_list(&user_id).await {
            Ok(friends) => {
                return Ok(friends
                    .into_iter()
                    .map(|f| FfiFriend {
                        user_id: f.friend_user.user_id,
                        nickname: f.friend_user.nickname,
                        face_url: f.friend_user.face_url,
                        remark: f.remark,
                    })
                    .collect());
            }
            Err(e) => {
                eprintln!("[openim_ffi] get_friend_list remote failed, falling back to local db: {e}");
            }
        }
    }
    let db = get_db().await?;
    Ok(db
        .list_friends()?
        .into_iter()
        .map(stored_friend_to_ffi)
        .collect())
}


pub async fn add_friend(to_user_id: String, req_msg: String) -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    http.add_friend(&user_id, &to_user_id, &req_msg, "").await
}

/// 32. 删除好友
pub async fn delete_friend(friend_user_id: String) -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    http.delete_friend(&user_id, &friend_user_id).await
}

/// 33. 同意好友申请
pub async fn accept_friend_application(from_user_id: String, handle_msg: String) -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    http.respond_friend_apply(
        &user_id,
        &from_user_id,
        openim_core::http::friend_handle_result::AGREE,
        &handle_msg,
    )
    .await
}

/// 34. 拒绝好友申请
pub async fn refuse_friend_application(from_user_id: String, handle_msg: String) -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    http.respond_friend_apply(
        &user_id,
        &from_user_id,
        openim_core::http::friend_handle_result::REFUSE,
        &handle_msg,
    )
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


pub async fn get_local_friend_list() -> Result<Vec<FfiFriend>> {
    let db = get_db().await?;
    let list = db.list_friends()?;
    Ok(list.into_iter().map(stored_friend_to_ffi).collect())
}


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
    // 注意：此处按产品约定排除黑名单用户（与服务端只查好友表的 IsFriend 语义不同）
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


pub async fn get_friend_list_page(offset: i64, count: i64) -> Result<Vec<FfiFriend>> {
    let db = get_db().await?;
    Ok(db
        .list_friends_page(offset.max(0), count.max(0))?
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
