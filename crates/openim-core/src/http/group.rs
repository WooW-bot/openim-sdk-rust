use std::collections::HashMap;

use anyhow::Result;
use serde::Deserialize;

use super::{
    GROUP_TYPE_WORKING, GetGroupsInfoReq, GetGroupsInfoResp, GetJoinedGroupListReq,
    GetJoinedGroupListResp, GroupMemberProfile, GroupProfile, GroupRequestInfo,
    IncrementalGroupMembersResp, IncrementalGroupsResp, OpenimHttpClient, Pagination,
    fetch_all_pages, friend_handle_result, group_member_filter, group_role_level, pb_wrapper,
};

fn matches_member_filter(role_level: i32, filter: i32) -> bool {
    match filter {
        group_member_filter::ALL => true,
        group_member_filter::OWNER => role_level == group_role_level::OWNER,
        group_member_filter::ADMIN => role_level == group_role_level::ADMIN,
        group_member_filter::MEMBER => role_level == group_role_level::MEMBER,
        group_member_filter::ADMIN_AND_MEMBER => {
            role_level == group_role_level::ADMIN || role_level == group_role_level::MEMBER
        }
        group_member_filter::OWNER_AND_ADMIN => {
            role_level == group_role_level::OWNER || role_level == group_role_level::ADMIN
        }
        _ => true,
    }
}

fn validate_group_rule_field(field: &str) -> Result<()> {
    match field {
        "needVerification" | "lookMemberInfo" | "applyMemberFriend" => Ok(()),
        _ => anyhow::bail!("invalid group rule field: {field}"),
    }
}

impl OpenimHttpClient {
    /// 批量查询群信息（会话列表展示群名/群头像）
    pub async fn get_groups_info(&self, group_ids: &[String]) -> Result<Vec<GroupProfile>> {
        if group_ids.is_empty() {
            return Ok(Vec::new());
        }
        let resp: GetGroupsInfoResp = self
            .post("/group/get_groups_info", &GetGroupsInfoReq { group_ids })
            .await?;
        Ok(resp.group_infos.unwrap_or_default())
    }

    /// 获取当前用户加入的全部群列表（自动循环分页）
    pub async fn get_joined_group_list(&self, user_id: &str) -> Result<Vec<GroupProfile>> {
        fetch_all_pages(|page_number, show_number| async move {
            let resp: GetJoinedGroupListResp = self
                .post(
                    "/group/get_joined_group_list",
                    &GetJoinedGroupListReq {
                        from_user_id: user_id,
                        pagination: Pagination {
                            page_number,
                            show_number,
                        },
                    },
                )
                .await?;
            Ok(resp.groups.unwrap_or_default())
        })
        .await
    }

    /// 创建群聊（/group/create_group，groupType = 2 为工作群）
    pub async fn create_group(
        &self,
        owner_user_id: &str,
        group_name: &str,
        face_url: &str,
        introduction: &str,
        notification: &str,
        member_user_ids: &[String],
    ) -> Result<GroupProfile> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Resp {
            group_info: GroupProfile,
        }

        let body = serde_json::json!({
            "memberUserIDs": member_user_ids,
            "adminUserIDs": [],
            "ownerUserID": owner_user_id,
            "groupInfo": {
                "groupName": group_name,
                "faceURL": face_url,
                "introduction": introduction,
                "notification": notification,
                "groupType": GROUP_TYPE_WORKING,
                "creatorUserID": owner_user_id,
            },
        });
        let res: Resp = self.post("/group/create_group", &body).await?;
        Ok(res.group_info)
    }

    /// 申请加入群聊（/group/join_group）
    pub async fn join_group(
        &self,
        user_id: &str,
        group_id: &str,
        req_msg: &str,
        join_source: i32,
        ex: &str,
    ) -> Result<()> {
        let body = serde_json::json!({
            "groupID": group_id,
            "reqMessage": req_msg,
            "joinSource": join_source,
            "inviterUserID": user_id,
            "ex": ex,
        });
        self.post_empty("/group/join_group", &body).await
    }

    /// 退出群聊（/group/quit_group）
    pub async fn quit_group(&self, user_id: &str, group_id: &str) -> Result<()> {
        let body = serde_json::json!({
            "groupID": group_id,
            "userID": user_id,
        });
        self.post_empty("/group/quit_group", &body).await
    }

    /// 解散群聊（/group/dismiss_group）
    pub async fn dismiss_group(&self, group_id: &str) -> Result<()> {
        let body = serde_json::json!({ "groupID": group_id });
        self.post_empty("/group/dismiss_group", &body).await
    }

    /// 修改群资料/群公告（/group/set_group_info_ex）
    pub async fn set_group_info(
        &self,
        group_id: &str,
        group_name: Option<&str>,
        face_url: Option<&str>,
        notification: Option<&str>,
        introduction: Option<&str>,
    ) -> Result<()> {
        let mut map = serde_json::Map::new();
        map.insert("groupID".into(), serde_json::json!(group_id));
        if let Some(v) = group_name {
            map.insert("groupName".into(), pb_wrapper(v));
        }
        if let Some(v) = face_url {
            map.insert("faceURL".into(), pb_wrapper(v));
        }
        if let Some(v) = notification {
            map.insert("notification".into(), pb_wrapper(v));
        }
        if let Some(v) = introduction {
            map.insert("introduction".into(), pb_wrapper(v));
        }
        self.post_empty("/group/set_group_info_ex", &serde_json::Value::Object(map))
            .await
    }

    /// 邀请用户进群（/group/invite_user_to_group）
    pub async fn invite_user_to_group(
        &self,
        group_id: &str,
        reason: &str,
        user_ids: &[String],
    ) -> Result<()> {
        if user_ids.is_empty() {
            return Ok(());
        }
        let body = serde_json::json!({
            "groupID": group_id,
            "reason": reason,
            "invitedUserIDs": user_ids,
        });
        self.post_empty("/group/invite_user_to_group", &body).await
    }

    /// 踢出群成员（/group/kick_group）
    pub async fn kick_group_member(
        &self,
        group_id: &str,
        reason: &str,
        user_ids: &[String],
    ) -> Result<()> {
        if user_ids.is_empty() {
            return Ok(());
        }
        let body = serde_json::json!({
            "groupID": group_id,
            "reason": reason,
            "kickedUserIDs": user_ids,
        });
        self.post_empty("/group/kick_group", &body).await
    }

    /// 转让群主（/group/transfer_group）
    pub async fn transfer_group_owner(
        &self,
        group_id: &str,
        old_owner_user_id: &str,
        new_owner_user_id: &str,
    ) -> Result<()> {
        let body = serde_json::json!({
            "groupID": group_id,
            "oldOwnerUserID": old_owner_user_id,
            "newOwnerUserID": new_owner_user_id,
        });
        self.post_empty("/group/transfer_group", &body).await
    }

    /// 分页获取群成员列表（/group/get_group_member_list）
    /// 注：服务端 `GetGroupMemberList` 忽略 `filter` 字段，当 `filter != ALL` 时自动拉全量后过滤再分页切片。
    pub async fn get_group_member_list(
        &self,
        group_id: &str,
        filter: i32,
        page_number: i32,
        show_number: i32,
    ) -> Result<Vec<GroupMemberProfile>> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Resp {
            #[serde(default)]
            members: Option<Vec<GroupMemberProfile>>,
        }

        if filter == group_member_filter::ALL {
            let body = serde_json::json!({
                "groupID": group_id,
                "filter": filter,
                "pagination": {
                    "pageNumber": page_number,
                    "showNumber": show_number,
                },
            });
            let res: Resp = self.post("/group/get_group_member_list", &body).await?;
            return Ok(res.members.unwrap_or_default());
        }

        let mut members = fetch_all_pages(|page, size| async move {
            let body = serde_json::json!({
                "groupID": group_id,
                "filter": group_member_filter::ALL,
                "pagination": {
                    "pageNumber": page,
                    "showNumber": size,
                },
            });
            let res: Resp = self.post("/group/get_group_member_list", &body).await?;
            Ok(res.members.unwrap_or_default())
        })
        .await?;
        members.retain(|m| matches_member_filter(m.role_level, filter));
        let page = page_number.max(1) as usize;
        let size = show_number.max(0) as usize;
        let start = (page - 1).saturating_mul(size);
        if start >= members.len() || size == 0 {
            return Ok(Vec::new());
        }
        let end = start.saturating_add(size).min(members.len());
        Ok(members[start..end].to_vec())
    }

    /// 设置群成员角色或群昵称（/group/set_group_member_info）
    pub async fn set_group_member_info(
        &self,
        group_id: &str,
        user_id: &str,
        role_level: Option<i32>,
        nickname: Option<&str>,
    ) -> Result<()> {
        let mut member = serde_json::Map::new();
        member.insert("groupID".into(), serde_json::json!(group_id));
        member.insert("userID".into(), serde_json::json!(user_id));
        if let Some(r) = role_level {
            member.insert("roleLevel".into(), pb_wrapper(r));
        }
        if let Some(n) = nickname {
            member.insert("nickname".into(), pb_wrapper(n));
        }
        let body = serde_json::json!({
            "members": [serde_json::Value::Object(member)],
        });
        self.post_empty("/group/set_group_member_info", &body).await
    }

    /// 禁言/取消禁言群成员（muted_seconds == 0 时取消禁言）
    pub async fn mute_group_member(
        &self,
        group_id: &str,
        user_id: &str,
        muted_seconds: u32,
    ) -> Result<()> {
        if muted_seconds == 0 {
            let body = serde_json::json!({
                "groupID": group_id,
                "userID": user_id,
            });
            self.post_empty("/group/cancel_mute_group_member", &body)
                .await
        } else {
            let body = serde_json::json!({
                "groupID": group_id,
                "userID": user_id,
                "mutedSeconds": muted_seconds,
            });
            self.post_empty("/group/mute_group_member", &body).await
        }
    }

    /// 全员禁言/取消全员禁言
    pub async fn mute_group(&self, group_id: &str, mute: bool) -> Result<()> {
        let body = serde_json::json!({ "groupID": group_id });
        let path = if mute {
            "/group/mute_group"
        } else {
            "/group/cancel_mute_group"
        };
        self.post_empty(path, &body).await
    }

    /// 获取收到的进群申请列表（/group/get_recv_group_applicationList）
    pub async fn get_recv_group_application_list(
        &self,
        from_user_id: &str,
    ) -> Result<Vec<GroupRequestInfo>> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Resp {
            #[serde(default)]
            group_requests: Option<Vec<GroupRequestInfo>>,
        }

        fetch_all_pages(|page_number, show_number| async move {
            let body = serde_json::json!({
                "fromUserID": from_user_id,
                "pagination": { "pageNumber": page_number, "showNumber": show_number },
            });
            let res: Resp = self
                .post("/group/get_recv_group_applicationList", &body)
                .await?;
            Ok(res
                .group_requests
                .unwrap_or_default()
                .into_iter()
                .map(GroupRequestInfo::normalize)
                .collect())
        })
        .await
    }

    /// 获取全部自己发出的进群申请列表（/group/get_user_req_group_applicationList，自动循环分页）
    pub async fn get_self_group_application_list(
        &self,
        user_id: &str,
    ) -> Result<Vec<GroupRequestInfo>> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Resp {
            #[serde(default)]
            group_requests: Option<Vec<GroupRequestInfo>>,
        }

        fetch_all_pages(|page_number, show_number| async move {
            let body = serde_json::json!({
                "userID": user_id,
                "pagination": { "pageNumber": page_number, "showNumber": show_number },
            });
            let res: Resp = self
                .post("/group/get_user_req_group_applicationList", &body)
                .await?;
            Ok(res
                .group_requests
                .unwrap_or_default()
                .into_iter()
                .map(GroupRequestInfo::normalize)
                .collect())
        })
        .await
    }

    /// 处理进群申请（/group/group_application_response，使用 `friend_handle_result::AGREE`/`REFUSE`）
    pub async fn respond_group_application(
        &self,
        group_id: &str,
        from_user_id: &str,
        handled_msg: &str,
        handle_result: i32,
    ) -> Result<()> {
        if handle_result != friend_handle_result::AGREE
            && handle_result != friend_handle_result::REFUSE
        {
            anyhow::bail!("invalid group handle_result: {handle_result} (expected 1 or -1)");
        }
        let body = serde_json::json!({
            "groupID": group_id,
            "fromUserID": from_user_id,
            "handledMsg": handled_msg,
            "handleResult": handle_result,
        });
        self.post_empty("/group/group_application_response", &body)
            .await
    }

    /// 增量同步已加入群组（/group/get_incremental_join_groups）
    pub async fn get_incremental_join_groups(
        &self,
        user_id: &str,
        version_id: &str,
        version: u64,
    ) -> Result<IncrementalGroupsResp> {
        let body = serde_json::json!({
            "userID": user_id,
            "versionID": version_id,
            "version": version,
        });
        self.post("/group/get_incremental_join_groups", &body)
            .await
    }

    /// 批量增量同步群成员（/group/get_incremental_group_members_batch）
    pub async fn get_incremental_group_members_batch(
        &self,
        group_id: &str,
        version_id: &str,
        version: u64,
    ) -> Result<IncrementalGroupMembersResp> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct BatchResp {
            // 服务端 BatchGetIncrementalGroupMemberResp.respList 为 map[string]*GetIncrementalGroupMemberResp
            #[serde(default)]
            resp_list: HashMap<String, IncrementalGroupMembersResp>,
        }

        let body = serde_json::json!({
            "reqList": [{
                "groupID": group_id,
                "versionID": version_id,
                "version": version,
            }]
        });
        let mut res: BatchResp = self
            .post("/group/get_incremental_group_members_batch", &body)
            .await?;
        res.resp_list
            .remove(group_id)
            .ok_or_else(|| anyhow::anyhow!("empty respList for group {group_id}"))
    }

    /// 查询指定群成员信息（/group/get_group_members_info）
    pub async fn get_group_members_info(
        &self,
        group_id: &str,
        user_ids: &[String],
    ) -> Result<Vec<GroupMemberProfile>> {
        if user_ids.is_empty() {
            return Ok(Vec::new());
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Resp {
            #[serde(default)]
            members: Option<Vec<GroupMemberProfile>>,
        }

        let body = serde_json::json!({
            "groupID": group_id,
            "userIDs": user_ids,
        });
        let res: Resp = self.post("/group/get_group_members_info", &body).await?;
        Ok(res.members.unwrap_or_default())
    }

    /// 统一修改群验证/成员查看/加好友权限开关（/group/set_group_info_ex）
    pub async fn set_group_rule(&self, group_id: &str, field: &str, value: i32) -> Result<()> {
        validate_group_rule_field(field)?;
        let mut map = serde_json::Map::new();
        map.insert("groupID".into(), serde_json::json!(group_id));
        map.insert(field.into(), pb_wrapper(value));
        self.post_empty("/group/set_group_info_ex", &serde_json::Value::Object(map))
            .await
    }

    /// 获取未处理的进群申请数（/group/get_group_application_unhandled_count）
    pub async fn get_group_application_unhandled_count(
        &self,
        user_id: &str,
        time: i64,
    ) -> Result<i64> {
        #[derive(Deserialize)]
        struct Resp {
            #[serde(default)]
            count: i64,
        }

        let body = serde_json::json!({
            "userID": user_id,
            "time": time,
        });
        let res: Resp = self
            .post("/group/get_group_application_unhandled_count", &body)
            .await?;
        Ok(res.count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn batch_incremental_group_members_resp_is_map() {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct BatchResp {
            #[serde(default)]
            resp_list: HashMap<String, IncrementalGroupMembersResp>,
        }

        let json = r#"{
            "respList": {
                "g1": { "version": 3, "versionID": "v1", "full": false, "delete": ["u2"], "insert": [], "update": [] }
            }
        }"#;
        let mut parsed: BatchResp = serde_json::from_str(json).unwrap();
        let g1 = parsed.resp_list.remove("g1").unwrap();
        assert_eq!(g1.version, 3);
        assert_eq!(g1.version_id, "v1");
        assert!(!g1.full);
        assert_eq!(g1.delete, vec!["u2"]);
    }

    #[test]
    fn group_rule_field_allowlist() {
        assert!(validate_group_rule_field("needVerification").is_ok());
        assert!(validate_group_rule_field("lookMemberInfo").is_ok());
        assert!(validate_group_rule_field("applyMemberFriend").is_ok());
        assert!(validate_group_rule_field("groupName").is_err());
    }

    #[test]
    fn member_filter_matches_expected_roles() {
        assert!(matches_member_filter(
            group_role_level::OWNER,
            group_member_filter::OWNER_AND_ADMIN
        ));
        assert!(matches_member_filter(
            group_role_level::ADMIN,
            group_member_filter::OWNER_AND_ADMIN
        ));
        assert!(!matches_member_filter(
            group_role_level::MEMBER,
            group_member_filter::OWNER_AND_ADMIN
        ));
        assert!(matches_member_filter(
            group_role_level::MEMBER,
            group_member_filter::ADMIN_AND_MEMBER
        ));
    }
}
