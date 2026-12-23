use anyhow::Result;
use serde::Deserialize;

use super::{
    BlackProfile, FriendProfile, FriendRequestInfo, IncrementalFriendsResp, OpenimHttpClient,
    fetch_all_pages, friend_handle_result, pb_wrapper,
};

impl OpenimHttpClient {
    /// 获取全部好友列表（/friend/get_friend_list，自动循环分页）
    pub async fn get_friend_list(&self, user_id: &str) -> Result<Vec<FriendProfile>> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Resp {
            #[serde(default)]
            friends_info: Option<Vec<FriendProfile>>,
        }

        fetch_all_pages(|page_number, show_number| async move {
            let body = serde_json::json!({
                "userID": user_id,
                "pagination": { "pageNumber": page_number, "showNumber": show_number }
            });
            let res: Resp = self.post("/friend/get_friend_list", &body).await?;
            Ok(res.friends_info.unwrap_or_default())
        })
        .await
    }

    /// 发送好友申请（/friend/add_friend）
    pub async fn add_friend(
        &self,
        from_user_id: &str,
        to_user_id: &str,
        req_msg: &str,
        ex: &str,
    ) -> Result<()> {
        let body = serde_json::json!({
            "fromUserID": from_user_id,
            "toUserID": to_user_id,
            "reqMsg": req_msg,
            "ex": ex,
        });
        self.post_empty("/friend/add_friend", &body).await
    }

    /// 删除好友（/friend/delete_friend）
    pub async fn delete_friend(&self, owner_user_id: &str, friend_user_id: &str) -> Result<()> {
        let body = serde_json::json!({
            "ownerUserID": owner_user_id,
            "friendUserID": friend_user_id,
        });
        self.post_empty("/friend/delete_friend", &body).await
    }

    /// 处理好友申请（/friend/add_friend_response，使用 `friend_handle_result::AGREE`/`REFUSE`）
    pub async fn respond_friend_apply(
        &self,
        to_user_id: &str,
        from_user_id: &str,
        handle_result: i32,
        handle_msg: &str,
    ) -> Result<()> {
        if handle_result != friend_handle_result::AGREE
            && handle_result != friend_handle_result::REFUSE
        {
            anyhow::bail!("invalid friend handle_result: {handle_result} (expected 1 or -1)");
        }
        let body = serde_json::json!({
            "fromUserID": from_user_id,
            "toUserID": to_user_id,
            "handleResult": handle_result,
            "handleMsg": handle_msg,
        });
        self.post_empty("/friend/add_friend_response", &body).await
    }

    /// 获取全部收到的好友申请列表（/friend/get_friend_apply_list，自动循环分页）
    pub async fn get_recv_friend_application_list(
        &self,
        user_id: &str,
    ) -> Result<Vec<FriendRequestInfo>> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Resp {
            // 服务端 GetPaginationFriendsApplyToResp proto json tag 为大写 F，切勿改为小写
            #[serde(rename = "FriendRequests", default)]
            friend_requests: Option<Vec<FriendRequestInfo>>,
        }

        fetch_all_pages(|page_number, show_number| async move {
            let body = serde_json::json!({
                "userID": user_id,
                "pagination": { "pageNumber": page_number, "showNumber": show_number },
            });
            let res: Resp = self.post("/friend/get_friend_apply_list", &body).await?;
            Ok(res.friend_requests.unwrap_or_default())
        })
        .await
    }

    /// 获取全部自己发出的好友申请列表（/friend/get_self_friend_apply_list，自动循环分页）
    pub async fn get_self_friend_application_list(
        &self,
        user_id: &str,
    ) -> Result<Vec<FriendRequestInfo>> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Resp {
            // 服务端 GetPaginationFriendsApplyFromResp proto json tag 为小写 f（与收到的申请不同）
            #[serde(rename = "friendRequests", default)]
            friend_requests: Option<Vec<FriendRequestInfo>>,
        }

        fetch_all_pages(|page_number, show_number| async move {
            let body = serde_json::json!({
                "userID": user_id,
                "pagination": { "pageNumber": page_number, "showNumber": show_number },
            });
            let res: Resp = self
                .post("/friend/get_self_friend_apply_list", &body)
                .await?;
            Ok(res.friend_requests.unwrap_or_default())
        })
        .await
    }

    /// 修改好友备注（/friend/update_friends）
    pub async fn set_friend_remark(
        &self,
        owner_user_id: &str,
        friend_user_id: &str,
        remark: &str,
    ) -> Result<()> {
        let body = serde_json::json!({
            "ownerUserID": owner_user_id,
            "friendUserIDs": [friend_user_id],
            "remark": pb_wrapper(remark),
        });
        self.post_empty("/friend/update_friends", &body).await
    }

    /// 拉黑用户（/friend/add_black）
    pub async fn add_black(&self, owner_user_id: &str, black_user_id: &str, ex: &str) -> Result<()> {
        let body = serde_json::json!({
            "ownerUserID": owner_user_id,
            "blackUserID": black_user_id,
            "ex": ex,
        });
        self.post_empty("/friend/add_black", &body).await
    }

    /// 移出黑名单（/friend/remove_black）
    pub async fn remove_black(&self, owner_user_id: &str, black_user_id: &str) -> Result<()> {
        let body = serde_json::json!({
            "ownerUserID": owner_user_id,
            "blackUserID": black_user_id,
        });
        self.post_empty("/friend/remove_black", &body).await
    }

    /// 获取全部黑名单列表（/friend/get_black_list，自动循环分页）
    pub async fn get_black_list(&self, user_id: &str) -> Result<Vec<BlackProfile>> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Resp {
            #[serde(default)]
            blacks: Option<Vec<BlackProfile>>,
        }

        fetch_all_pages(|page_number, show_number| async move {
            let body = serde_json::json!({
                "userID": user_id,
                "pagination": { "pageNumber": page_number, "showNumber": show_number },
            });
            let res: Resp = self.post("/friend/get_black_list", &body).await?;
            Ok(res.blacks.unwrap_or_default())
        })
        .await
    }

    /// 增量同步好友列表（/friend/get_incremental_friends）
    pub async fn get_incremental_friends(
        &self,
        user_id: &str,
        version_id: &str,
        version: u64,
    ) -> Result<IncrementalFriendsResp> {
        let body = serde_json::json!({
            "userID": user_id,
            "versionID": version_id,
            "version": version,
        });
        self.post("/friend/get_incremental_friends", &body).await
    }

    /// 查询指定好友资料（/friend/get_designated_friends）
    pub async fn get_designated_friends(
        &self,
        owner_user_id: &str,
        friend_user_ids: &[String],
    ) -> Result<Vec<FriendProfile>> {
        if friend_user_ids.is_empty() {
            return Ok(Vec::new());
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Resp {
            #[serde(default)]
            friends_info: Option<Vec<FriendProfile>>,
        }

        let body = serde_json::json!({
            "ownerUserID": owner_user_id,
            "friendUserIDs": friend_user_ids,
        });
        let res: Resp = self.post("/friend/get_designated_friends", &body).await?;
        Ok(res.friends_info.unwrap_or_default())
    }

    /// 批量设置好友置顶状态（/friend/update_friends）
    pub async fn set_friends_pin(
        &self,
        owner_user_id: &str,
        friend_user_ids: &[String],
        is_pinned: bool,
    ) -> Result<()> {
        if friend_user_ids.is_empty() {
            return Ok(());
        }
        let body = serde_json::json!({
            "ownerUserID": owner_user_id,
            "friendUserIDs": friend_user_ids,
            "isPinned": pb_wrapper(is_pinned),
        });
        self.post_empty("/friend/update_friends", &body).await
    }

}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pb_wrapper_encodes_value_object() {
        assert_eq!(pb_wrapper("alice"), serde_json::json!({ "value": "alice" }));
        assert_eq!(pb_wrapper(true), serde_json::json!({ "value": true }));
        assert_eq!(pb_wrapper(2), serde_json::json!({ "value": 2 }));
    }

    #[test]
    fn friend_apply_resp_respects_server_case_difference() {
        #[derive(Deserialize)]
        struct RecvResp {
            #[serde(rename = "FriendRequests", default)]
            friend_requests: Option<Vec<FriendRequestInfo>>,
        }
        #[derive(Deserialize)]
        struct SelfResp {
            #[serde(rename = "friendRequests", default)]
            friend_requests: Option<Vec<FriendRequestInfo>>,
        }

        let recv: RecvResp =
            serde_json::from_str(r#"{"FriendRequests":[{"fromUserID":"u1","toUserID":"u2"}]}"#)
                .unwrap();
        assert_eq!(recv.friend_requests.unwrap().len(), 1);

        let sent: SelfResp =
            serde_json::from_str(r#"{"friendRequests":[{"fromUserID":"u2","toUserID":"u1"}]}"#)
                .unwrap();
        assert_eq!(sent.friend_requests.unwrap().len(), 1);
    }
}
