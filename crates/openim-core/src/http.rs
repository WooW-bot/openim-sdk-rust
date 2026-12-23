use anyhow::Result;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

static OP_SEQ: AtomicU64 = AtomicU64::new(1);

/// 生成全链路追踪 ID：`{prefix}_{unix_ms}_{seq}_{rand16}`
pub(crate) fn next_operation_id(prefix: &str) -> String {
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let seq = OP_SEQ.fetch_add(1, Ordering::Relaxed);
    let mut rand_bytes = [0u8; 8];
    let _ = getrandom::getrandom(&mut rand_bytes);
    let rand = u64::from_ne_bytes(rand_bytes);
    format!("{prefix}_{now_ms}_{seq}_{rand:016x}")
}

pub mod group_role_level {
    pub const OWNER: i32 = 100;
    pub const ADMIN: i32 = 60;
    pub const MEMBER: i32 = 20;
}

pub mod group_member_filter {
    pub const ALL: i32 = 0;
    pub const OWNER: i32 = 1;
    pub const ADMIN: i32 = 2;
    pub const MEMBER: i32 = 3;
    pub const ADMIN_AND_MEMBER: i32 = 4;
    pub const OWNER_AND_ADMIN: i32 = 5;
}

/// 通用 API 外层响应
#[derive(Deserialize)]
pub(crate) struct ApiResp<T> {
    #[serde(rename = "errCode")]
    pub(crate) err_code: i32,
    #[serde(rename = "errMsg", default)]
    pub(crate) err_msg: String,
    #[serde(rename = "errDlt", default)]
    pub(crate) err_dlt: String,
    pub(crate) data: Option<T>,
}

impl<T> ApiResp<T> {
    pub(crate) fn ensure_ok(self, context: &str) -> Result<Option<T>> {
        if self.err_code != 0 {
            if self.err_dlt.is_empty() {
                anyhow::bail!("{context} failed: code={}, msg={}", self.err_code, self.err_msg);
            }
            anyhow::bail!(
                "{context} failed: code={}, msg={}, dlt={}",
                self.err_code,
                self.err_msg,
                self.err_dlt
            );
        }
        Ok(self.data)
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Pagination {
    page_number: i32,
    show_number: i32,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct GetGroupsInfoReq<'a> {
    #[serde(rename = "groupIDs")]
    group_ids: &'a [String],
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GetGroupsInfoResp {
    #[serde(default)]
    group_infos: Option<Vec<GroupProfile>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct GetJoinedGroupListReq<'a> {
    #[serde(rename = "fromUserID")]
    from_user_id: &'a str,
    pagination: Pagination,
}

#[derive(Deserialize)]
struct GetJoinedGroupListResp {
    #[serde(default)]
    groups: Option<Vec<GroupProfile>>,
}

/// 用户基础资料（对应 sdkws.UserInfo）
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserProfile {
    #[serde(rename = "userID")]
    pub user_id: String,
    #[serde(default)]
    pub nickname: String,
    #[serde(rename = "faceURL", default)]
    pub face_url: String,
    #[serde(default)]
    pub ex: String,
    #[serde(default)]
    pub global_recv_msg_opt: i32,
}

/// 好友资料（对应 sdkws.FriendInfo）
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FriendProfile {
    #[serde(default)]
    pub remark: String,
    pub friend_user: UserProfile,
}

/// 好友申请记录（对应 sdkws.FriendRequest）
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FriendRequestInfo {
    #[serde(rename = "fromUserID", default)]
    pub from_user_id: String,
    #[serde(default)]
    pub from_nickname: String,
    #[serde(rename = "fromFaceURL", default)]
    pub from_face_url: String,
    #[serde(rename = "toUserID", default)]
    pub to_user_id: String,
    #[serde(default)]
    pub to_nickname: String,
    #[serde(rename = "toFaceURL", default)]
    pub to_face_url: String,
    #[serde(default)]
    pub handle_result: i32,
    #[serde(default)]
    pub req_msg: String,
    #[serde(default)]
    pub create_time: i64,
    #[serde(default)]
    pub handle_msg: String,
    #[serde(default)]
    pub handle_time: i64,
    #[serde(default)]
    pub ex: String,
}

/// 黑名单信息（对应 sdkws.BlackInfo）
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BlackProfile {
    #[serde(rename = "ownerUserID", default)]
    pub owner_user_id: String,
    #[serde(rename = "blockUserID", default)]
    pub block_user_id: String,
    pub black_user_info: UserProfile,
    #[serde(default)]
    pub create_time: i64,
    #[serde(default)]
    pub ex: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupProfile {
    #[serde(rename = "groupID")]
    pub group_id: String,
    pub group_name: String,
    #[serde(rename = "faceURL")]
    pub face_url: String,
    pub member_count: u32,
    #[serde(rename = "ownerUserID", default)]
    pub owner_user_id: String,
    #[serde(default)]
    pub notification: String,
    #[serde(default)]
    pub status: i32,
}

/// 群成员信息（对应 sdkws.GroupMemberFullInfo）
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupMemberProfile {
    #[serde(rename = "groupID", default)]
    pub group_id: String,
    #[serde(rename = "userID", default)]
    pub user_id: String,
    #[serde(default)]
    pub role_level: i32,
    #[serde(default)]
    pub join_time: i64,
    #[serde(default)]
    pub nickname: String,
    #[serde(rename = "faceURL", default)]
    pub face_url: String,
    #[serde(default)]
    pub mute_end_time: i64,
    #[serde(default)]
    pub join_source: i32,
    #[serde(rename = "inviterUserID", default)]
    pub inviter_user_id: String,
    #[serde(default)]
    pub ex: String,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct GroupReqUserInfo {
    #[serde(rename = "userID", default)]
    pub user_id: String,
    #[serde(default)]
    pub nickname: String,
    #[serde(rename = "faceURL", default)]
    pub face_url: String,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct GroupReqGroupInfo {
    #[serde(rename = "groupID", default)]
    pub group_id: String,
    #[serde(default)]
    pub group_name: String,
    #[serde(rename = "faceURL", default)]
    pub face_url: String,
}

/// 进群申请记录（对应 sdkws.GroupRequest）
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupRequestInfo {
    #[serde(rename = "groupID", default)]
    pub group_id: String,
    #[serde(default)]
    pub group_name: String,
    #[serde(rename = "groupFaceURL", default)]
    pub group_face_url: String,
    #[serde(rename = "userID", default)]
    pub user_id: String,
    #[serde(default)]
    pub nickname: String,
    #[serde(rename = "userFaceURL", default)]
    pub user_face_url: String,
    #[serde(default)]
    pub handle_result: i32,
    #[serde(default)]
    pub req_msg: String,
    #[serde(default)]
    pub handle_msg: String,
    #[serde(default)]
    pub req_time: i64,
    #[serde(default)]
    pub handle_time: i64,
    #[serde(default)]
    pub ex: String,
    #[serde(default)]
    pub user_info: Option<GroupReqUserInfo>,
    #[serde(default)]
    pub group_info: Option<GroupReqGroupInfo>,
}

impl GroupRequestInfo {
    fn normalize(mut self) -> Self {
        if let Some(u) = self.user_info.take() {
            if self.user_id.is_empty() {
                self.user_id = u.user_id;
            }
            if self.nickname.is_empty() {
                self.nickname = u.nickname;
            }
            if self.user_face_url.is_empty() {
                self.user_face_url = u.face_url;
            }
        }
        if let Some(g) = self.group_info.take() {
            if self.group_id.is_empty() {
                self.group_id = g.group_id;
            }
            if self.group_name.is_empty() {
                self.group_name = g.group_name;
            }
            if self.group_face_url.is_empty() {
                self.group_face_url = g.face_url;
            }
        }
        self
    }
}

/// OpenIM REST API 通用客户端
#[derive(Clone)]
pub struct OpenimHttpClient {
    client: reqwest::Client,
    api_addr: String,
    token: Option<String>,
}

impl OpenimHttpClient {
    pub fn new(api_addr: &str, token: Option<String>) -> Result<Self> {
        let client = reqwest::Client::builder().build()?;
        Ok(Self {
            client,
            api_addr: api_addr.trim_end_matches('/').to_string(),
            token,
        })
    }

    /// 上传小文件/图片到 OpenIM 对象存储，返回最终可访问的 URL
    pub async fn upload_file(
        &self,
        user_id: &str,
        file_name: &str,
        content_type: &str,
        bytes: &[u8],
    ) -> Result<String> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct KeyValues {
            key: String,
            #[serde(default)]
            values: Option<Vec<String>>,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct SignPart {
            url: String,
            #[serde(default)]
            query: Option<Vec<KeyValues>>,
            #[serde(default)]
            header: Option<Vec<KeyValues>>,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct AuthSignParts {
            url: String,
            #[serde(default)]
            query: Option<Vec<KeyValues>>,
            #[serde(default)]
            header: Option<Vec<KeyValues>>,
            #[serde(default)]
            parts: Option<Vec<SignPart>>,
        }
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct UploadInfo {
            #[serde(rename = "uploadID")]
            upload_id: String,
            sign: AuthSignParts,
        }
        #[derive(Deserialize)]
        struct InitResp {
            #[serde(default)]
            url: String,
            upload: Option<UploadInfo>,
        }
        #[derive(Deserialize)]
        struct CompleteResp {
            url: String,
        }

        let part_md5 = format!("{:x}", md5::compute(bytes));
        let total_hash = format!("{:x}", md5::compute(part_md5.as_bytes())); // <--- 新增这一行
        let obj_name = format!("{user_id}/{file_name}");
        let size = bytes.len() as i64;

        let init_body = serde_json::json!({
            "hash": total_hash, // <--- 这里改成 total_hash
            "size": size,
            "partSize": size,
            "maxParts": 1,
            "cause": "",
            "name": obj_name,
            "contentType": content_type,
        });
        let init: InitResp = self
            .post("/object/initiate_multipart_upload", &init_body)
            .await?;

        // 如果服务端返回了 url 且没有 upload 凭证，说明命中秒传，直接返回
        if !init.url.is_empty() && init.upload.is_none() {
            return Ok(init.url);
        }

        let upload = init
            .upload
            .ok_or_else(|| anyhow::anyhow!("missing upload info from initiate_multipart_upload"))?;
        let parts = upload.sign.parts.as_deref().unwrap_or_default();
        let part = parts
            .first()
            .ok_or_else(|| anyhow::anyhow!("missing sign part"))?;

        let raw_url = if part.url.is_empty() {
            upload.sign.url.clone()
        } else if part.url.starts_with("http") {
            part.url.clone()
        } else {
            format!("{}{}", upload.sign.url, part.url)
        };

        let mut req = self.client.put(&raw_url);
        let sign_query = upload.sign.query.as_deref().unwrap_or_default();
        let part_query = part.query.as_deref().unwrap_or_default();
        for kv in sign_query.iter().chain(part_query.iter()) {
            for v in kv.values.as_deref().unwrap_or_default() {
                req = req.query(&[(kv.key.as_str(), v.as_str())]);
            }
        }
        let sign_header = upload.sign.header.as_deref().unwrap_or_default();
        let part_header = part.header.as_deref().unwrap_or_default();
        for kv in sign_header.iter().chain(part_header.iter()) {
            for v in kv.values.as_deref().unwrap_or_default() {
                req = req.header(kv.key.as_str(), v.as_str());
            }
        }

        let put_resp = req.body(bytes.to_vec()).send().await?;
        if !put_resp.status().is_success() {
            anyhow::bail!("object PUT failed: status={}", put_resp.status());
        }

        let complete_body = serde_json::json!({
            "uploadID": upload.upload_id,
            "parts": [part_md5],
            "name": obj_name,
            "contentType": content_type,
            "cause": "",
        });
        let done: CompleteResp = self
            .post("/object/complete_multipart_upload", &complete_body)
            .await?;
        Ok(done.url)
    }

    /// 通用泛型 POST 请求：自动带 token / operationID 并拆包 ApiResp<Resp>
    pub async fn post<Req, Resp>(&self, path: &str, body: &Req) -> Result<Resp>
    where
        Req: Serialize + ?Sized,
        Resp: DeserializeOwned,
    {
        let op_id = next_operation_id("http");
        let mut req_builder = self
            .client
            .post(format!("{}{}", self.api_addr, path))
            .header("operationID", op_id);

        if let Some(t) = &self.token {
            req_builder = req_builder.header("token", t);
        }

        let resp: ApiResp<Resp> = req_builder.json(body).send().await?.json().await?;
        resp.ensure_ok(&format!("api {path}"))?
            .ok_or_else(|| anyhow::anyhow!("api {path} returned empty data"))
    }

    async fn post_empty<Req: Serialize>(&self, path: &str, body: &Req) -> Result<()> {
        let op_id = next_operation_id("http");
        let mut req_builder = self
            .client
            .post(format!("{}{}", self.api_addr, path))
            .header("operationID", op_id);

        if let Some(t) = &self.token {
            req_builder = req_builder.header("token", t);
        }

        let resp: ApiResp<serde_json::Value> = req_builder.json(body).send().await?.json().await?;
        resp.ensure_ok(&format!("api {path}"))?;
        Ok(())
    }

    /// 批量获取用户资料（/user/get_users_info）
    pub async fn get_users_info(&self, user_ids: &[String]) -> Result<Vec<UserProfile>> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Resp {
            #[serde(default)]
            users_info: Option<Vec<UserProfile>>,
        }

        let res: Resp = self
            .post(
                "/user/get_users_info",
                &serde_json::json!({ "userIDs": user_ids }),
            )
            .await?;
        Ok(res.users_info.unwrap_or_default())
    }

    /// 获取当前登录用户资料
    pub async fn get_self_user_info(&self, user_id: &str) -> Result<UserProfile> {
        let mut list = self.get_users_info(&[user_id.to_string()]).await?;
        list.pop()
            .ok_or_else(|| anyhow::anyhow!("user not found: {user_id}"))
    }

    /// 更新当前用户资料或全局免打扰配置（/user/update_user_info_ex）
    pub async fn set_self_info(
        &self,
        user_id: &str,
        nickname: Option<&str>,
        face_url: Option<&str>,
        ex: Option<&str>,
        global_recv_msg_opt: Option<i32>,
    ) -> Result<()> {
        let mut info = serde_json::Map::new();
        info.insert("userID".into(), serde_json::json!(user_id));
        if let Some(v) = nickname {
            info.insert("nickname".into(), serde_json::json!(v));
        }
        if let Some(v) = face_url {
            info.insert("faceURL".into(), serde_json::json!(v));
        }
        if let Some(v) = ex {
            info.insert("ex".into(), serde_json::json!(v));
        }
        if let Some(v) = global_recv_msg_opt {
            info.insert("globalRecvMsgOpt".into(), serde_json::json!(v));
        }
        let body = serde_json::json!({
            "userInfo": serde_json::Value::Object(info),
        });
        self.post_empty("/user/update_user_info_ex", &body).await
    }

    /// 获取用户客户端配置（/user/get_user_client_config）
    pub async fn get_user_client_config(
        &self,
        user_id: &str,
    ) -> Result<std::collections::HashMap<String, String>> {
        #[derive(Deserialize)]
        struct Resp {
            #[serde(default)]
            configs: Option<std::collections::HashMap<String, String>>,
        }

        let res: Resp = self
            .post(
                "/user/get_user_client_config",
                &serde_json::json!({ "userID": user_id }),
            )
            .await?;
        Ok(res.configs.unwrap_or_default())
    }

    /// 获取好友列表（/friend/get_friend_list）
    pub async fn get_friend_list(&self, user_id: &str) -> Result<Vec<FriendProfile>> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Resp {
            #[serde(default)]
            friends_info: Option<Vec<FriendProfile>>,
        }

        let body = serde_json::json!({
            "userID": user_id,
            "pagination": { "pageNumber": 1, "showNumber": 100 }
        });
        let res: Resp = self.post("/friend/get_friend_list", &body).await?;
        Ok(res.friends_info.unwrap_or_default())
    }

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

    /// 获取当前用户加入的群列表
    pub async fn get_joined_group_list(&self, user_id: &str) -> Result<Vec<GroupProfile>> {
        let resp: GetJoinedGroupListResp = self
            .post(
                "/group/get_joined_group_list",
                &GetJoinedGroupListReq {
                    from_user_id: user_id,
                    pagination: Pagination {
                        page_number: 1,
                        show_number: 100,
                    },
                },
            )
            .await?;
        Ok(resp.groups.unwrap_or_default())
    }

    /// 撤回指定会话中的某条消息（/msg/revoke_msg）
    pub async fn revoke_msg(&self, user_id: &str, conversation_id: &str, seq: i64) -> Result<()> {
        let body = serde_json::json!({
            "conversationID": conversation_id,
            "seq": seq,
            "userID": user_id,
        });
        self.post_empty("/msg/revoke_msg", &body).await
    }

    /// 删除服务端指定会话中的消息（/msg/delete_msgs，仅对当前用户生效）
    pub async fn delete_msgs(
        &self,
        user_id: &str,
        conversation_id: &str,
        seqs: &[i64],
    ) -> Result<()> {
        let body = serde_json::json!({
            "conversationID": conversation_id,
            "seqs": seqs,
            "userID": user_id,
        });
        self.post_empty("/msg/delete_msgs", &body).await
    }

    /// 标记会话消息已读（/msg/mark_conversation_as_read）
    pub async fn mark_conversation_as_read(
        &self,
        user_id: &str,
        conversation_id: &str,
        has_read_seq: i64,
        seqs: &[i64],
    ) -> Result<()> {
        let body = serde_json::json!({
            "userID": user_id,
            "conversationID": conversation_id,
            "hasReadSeq": has_read_seq,
            "seqs": seqs,
        });
        self.post_empty("/msg/mark_conversation_as_read", &body)
            .await
    }

    /// 清空服务端指定会话消息（/msg/clear_conversation_msg）
    pub async fn clear_conversation_msg(&self, user_id: &str, conversation_id: &str) -> Result<()> {
        let body = serde_json::json!({
            "userID": user_id,
            "conversationIDs": [conversation_id],
        });
        self.post_empty("/msg/clear_conversation_msg", &body).await
    }

    /// 从 conversation_id 推导单聊 peer userID 或群聊 groupID
    fn extract_conv_targets(
        self_user_id: &str,
        conversation_id: &str,
        conversation_type: i32,
    ) -> (String, String) {
        if conversation_type == 1 {
            if let Some(rest) = conversation_id.strip_prefix("si_") {
                let parts: Vec<&str> = rest.split('_').collect();
                if parts.len() == 2 {
                    let peer = if parts[0] == self_user_id {
                        parts[1]
                    } else {
                        parts[0]
                    };
                    return (peer.to_string(), String::new());
                }
            }
            (String::new(), String::new())
        } else {
            let gid = conversation_id
                .strip_prefix("sg_")
                .or_else(|| conversation_id.strip_prefix("g_"))
                .unwrap_or("")
                .to_string();
            (String::new(), gid)
        }
    }

    /// 更新服务端会话属性（置顶 / 免打扰）
    async fn set_conversations(
        &self,
        user_id: &str,
        conversation_id: &str,
        conversation_type: i32,
        mut conversation: serde_json::Map<String, serde_json::Value>,
    ) -> Result<()> {
        let (peer_user_id, group_id) =
            Self::extract_conv_targets(user_id, conversation_id, conversation_type);
        conversation.insert("conversationID".into(), serde_json::json!(conversation_id));
        conversation.insert(
            "conversationType".into(),
            serde_json::json!(conversation_type),
        );
        if !peer_user_id.is_empty() {
            conversation.insert("userID".into(), serde_json::json!(peer_user_id));
        }
        if !group_id.is_empty() {
            conversation.insert("groupID".into(), serde_json::json!(group_id));
        }
        let body = serde_json::json!({
            "userIDs": [user_id],
            "conversation": serde_json::Value::Object(conversation),
        });
        self.post_empty("/conversation/set_conversations", &body)
            .await
    }

    /// 设置会话置顶（/conversation/set_conversations）
    pub async fn set_conversation_pinned(
        &self,
        user_id: &str,
        conversation_id: &str,
        conversation_type: i32,
        is_pinned: bool,
    ) -> Result<()> {
        let mut conv = serde_json::Map::new();
        conv.insert("isPinned".into(), serde_json::json!(is_pinned));
        self.set_conversations(user_id, conversation_id, conversation_type, conv)
            .await
    }

    /// 设置会话免打扰（/conversation/set_conversations）
    pub async fn set_conversation_recv_msg_opt(
        &self,
        user_id: &str,
        conversation_id: &str,
        conversation_type: i32,
        recv_msg_opt: i32,
    ) -> Result<()> {
        let mut conv = serde_json::Map::new();
        conv.insert("recvMsgOpt".into(), serde_json::json!(recv_msg_opt));
        self.set_conversations(user_id, conversation_id, conversation_type, conv)
            .await
    }

    /// 发送好友申请（/friend/add_friend）
    pub async fn add_friend(
        &self,
        from_user_id: &str,
        to_user_id: &str,
        req_msg: &str,
    ) -> Result<()> {
        let body = serde_json::json!({
            "fromUserID": from_user_id,
            "toUserID": to_user_id,
            "reqMsg": req_msg,
            "ex": "",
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

    /// 处理好友申请（/friend/add_friend_response，handle_result: 1=同意, -1=拒绝）
    pub async fn respond_friend_apply(
        &self,
        to_user_id: &str,
        from_user_id: &str,
        handle_result: i32,
        handle_msg: &str,
    ) -> Result<()> {
        let body = serde_json::json!({
            "fromUserID": from_user_id,
            "toUserID": to_user_id,
            "handleResult": handle_result,
            "handleMsg": handle_msg,
        });
        self.post_empty("/friend/add_friend_response", &body).await
    }

    /// 获取收到的好友申请列表（/friend/get_friend_apply_list）
    pub async fn get_recv_friend_application_list(
        &self,
        user_id: &str,
    ) -> Result<Vec<FriendRequestInfo>> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Resp {
            #[serde(rename = "FriendRequests", default)]
            friend_requests: Option<Vec<FriendRequestInfo>>,
        }

        let body = serde_json::json!({
            "userID": user_id,
            "pagination": { "pageNumber": 1, "showNumber": 100 },
        });
        let res: Resp = self.post("/friend/get_friend_apply_list", &body).await?;
        Ok(res.friend_requests.unwrap_or_default())
    }

    /// 获取自己发出的好友申请列表（/friend/get_self_friend_apply_list）
    pub async fn get_self_friend_application_list(
        &self,
        user_id: &str,
    ) -> Result<Vec<FriendRequestInfo>> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Resp {
            #[serde(rename = "friendRequests", default)]
            friend_requests: Option<Vec<FriendRequestInfo>>,
        }

        let body = serde_json::json!({
            "userID": user_id,
            "pagination": { "pageNumber": 1, "showNumber": 100 },
        });
        let res: Resp = self
            .post("/friend/get_self_friend_apply_list", &body)
            .await?;
        Ok(res.friend_requests.unwrap_or_default())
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
            "remark": remark,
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

    /// 获取黑名单列表（/friend/get_black_list）
    pub async fn get_black_list(&self, user_id: &str) -> Result<Vec<BlackProfile>> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Resp {
            #[serde(default)]
            blacks: Option<Vec<BlackProfile>>,
        }

        let body = serde_json::json!({
            "userID": user_id,
            "pagination": { "pageNumber": 1, "showNumber": 100 },
        });
        let res: Resp = self.post("/friend/get_black_list", &body).await?;
        Ok(res.blacks.unwrap_or_default())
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
                "groupType": 2,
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
    ) -> Result<()> {
        let body = serde_json::json!({
            "groupID": group_id,
            "reqMessage": req_msg,
            "joinSource": join_source,
            "inviterUserID": user_id,
            "ex": "",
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
            map.insert("groupName".into(), serde_json::json!(v));
        }
        if let Some(v) = face_url {
            map.insert("faceURL".into(), serde_json::json!(v));
        }
        if let Some(v) = notification {
            map.insert("notification".into(), serde_json::json!(v));
        }
        if let Some(v) = introduction {
            map.insert("introduction".into(), serde_json::json!(v));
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

        let body = serde_json::json!({
            "groupID": group_id,
            "filter": filter,
            "pagination": {
                "pageNumber": page_number,
                "showNumber": show_number,
            },
        });
        let res: Resp = self.post("/group/get_group_member_list", &body).await?;
        let mut members = res.members.unwrap_or_default();
        if filter != group_member_filter::ALL {
            members.retain(|m| match filter {
                group_member_filter::OWNER => m.role_level == group_role_level::OWNER,
                group_member_filter::ADMIN => m.role_level == group_role_level::ADMIN,
                group_member_filter::MEMBER => m.role_level == group_role_level::MEMBER,
                group_member_filter::ADMIN_AND_MEMBER => {
                    m.role_level == group_role_level::ADMIN
                        || m.role_level == group_role_level::MEMBER
                }
                group_member_filter::OWNER_AND_ADMIN => {
                    m.role_level == group_role_level::OWNER
                        || m.role_level == group_role_level::ADMIN
                }
                _ => true,
            });
        }
        Ok(members)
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
            member.insert("roleLevel".into(), serde_json::json!(r));
        }
        if let Some(n) = nickname {
            member.insert("nickname".into(), serde_json::json!(n));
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

        let body = serde_json::json!({
            "fromUserID": from_user_id,
            "pagination": { "pageNumber": 1, "showNumber": 100 },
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
    }

    /// 获取自己发出的进群申请列表（/group/get_user_req_group_applicationList）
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

        let body = serde_json::json!({
            "userID": user_id,
            "pagination": { "pageNumber": 1, "showNumber": 100 },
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
    }

    /// 处理进群申请（/group/group_application_response，handle_result: 1=同意, -1=拒绝）
    pub async fn respond_group_application(
        &self,
        group_id: &str,
        from_user_id: &str,
        handled_msg: &str,
        handle_result: i32,
    ) -> Result<()> {
        let body = serde_json::json!({
            "groupID": group_id,
            "fromUserID": from_user_id,
            "handledMsg": handled_msg,
            "handleResult": handle_result,
        });
        self.post_empty("/group/group_application_response", &body)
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
            #[serde(default)]
            resp_list: Vec<IncrementalGroupMembersResp>,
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
            .pop()
            .ok_or_else(|| anyhow::anyhow!("empty respList for group {group_id}"))
    }

    /// 获取服务端全部会话配置（/conversation/get_all_conversations）
    pub async fn get_all_conversations(
        &self,
        owner_user_id: &str,
    ) -> Result<Vec<ServerConversation>> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Resp {
            #[serde(default)]
            conversations: Option<Vec<ServerConversation>>,
        }

        let res: Resp = self
            .post(
                "/conversation/get_all_conversations",
                &serde_json::json!({ "ownerUserID": owner_user_id }),
            )
            .await?;
        Ok(res.conversations.unwrap_or_default())
    }

    /// 设置会话阅后即焚状态与时长（/conversation/set_conversations）
    pub async fn set_conversation_private_chat(
        &self,
        user_id: &str,
        conversation_id: &str,
        conversation_type: i32,
        is_private: bool,
        burn_duration: i32,
    ) -> Result<()> {
        let mut conv = serde_json::Map::new();
        conv.insert("isPrivateChat".into(), serde_json::json!(is_private));
        conv.insert("burnDuration".into(), serde_json::json!(burn_duration));
        self.set_conversations(user_id, conversation_id, conversation_type, conv)
            .await
    }

    /// 查询指定好友资料（/friend/get_designated_friends）
    pub async fn get_designated_friends(
        &self,
        owner_user_id: &str,
        friend_user_ids: &[String],
    ) -> Result<Vec<FriendProfile>> {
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

    /// 查询指定群成员信息（/group/get_group_members_info）
    pub async fn get_group_members_info(
        &self,
        group_id: &str,
        user_ids: &[String],
    ) -> Result<Vec<GroupMemberProfile>> {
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

    /// 上报离线推送 Token（/third/fcm_update_token）
    pub async fn update_fcm_token(
        &self,
        platform_id: i32,
        fcm_token: &str,
        account: &str,
        expire_time: i64,
    ) -> Result<()> {
        let body = serde_json::json!({
            "platformID": platform_id,
            "fcmToken": fcm_token,
            "account": account,
            "expireTime": expire_time,
        });
        self.post_empty("/third/fcm_update_token", &body).await
    }

    /// 批量设置好友置顶状态（/friend/update_friends）
    pub async fn set_friends_pin(
        &self,
        owner_user_id: &str,
        friend_user_ids: &[String],
        is_pinned: bool,
    ) -> Result<()> {
        let body = serde_json::json!({
            "ownerUserID": owner_user_id,
            "friendUserIDs": friend_user_ids,
            "isPinned": is_pinned,
        });
        self.post_empty("/friend/update_friends", &body).await
    }

    /// 统一修改群验证/成员查看/加好友权限开关（/group/set_group_info_ex）
    pub async fn set_group_rule(&self, group_id: &str, field: &str, value: i32) -> Result<()> {
        let mut map = serde_json::Map::new();
        map.insert("groupID".into(), serde_json::json!(group_id));
        map.insert(field.into(), serde_json::json!(value));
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

/// 服务端会话配置项
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServerConversation {
    #[serde(rename = "conversationID", default)]
    pub conversation_id: String,
    #[serde(default)]
    pub conversation_type: i32,
    #[serde(rename = "userID", default)]
    pub user_id: String,
    #[serde(rename = "groupID", default)]
    pub group_id: String,
    #[serde(default)]
    pub recv_msg_opt: i32,
    #[serde(default)]
    pub is_pinned: bool,
    #[serde(default)]
    pub is_private_chat: bool,
    #[serde(default)]
    pub burn_duration: i32,
}

/// 群成员增量同步响应
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IncrementalGroupMembersResp {
    #[serde(default)]
    pub version: u64,
    #[serde(rename = "versionID", default)]
    pub version_id: String,
    #[serde(default)]
    pub full: bool,
    #[serde(default)]
    pub delete: Vec<String>,
    #[serde(default)]
    pub insert: Vec<GroupMemberProfile>,
    #[serde(default)]
    pub update: Vec<GroupMemberProfile>,
}

/// 好友增量同步响应
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IncrementalFriendsResp {
    #[serde(default)]
    pub version: u64,
    #[serde(rename = "versionID", default)]
    pub version_id: String,
    #[serde(default)]
    pub full: bool,
    #[serde(default)]
    pub delete: Vec<String>,
    #[serde(default)]
    pub insert: Vec<FriendProfile>,
    #[serde(default)]
    pub update: Vec<FriendProfile>,
}

/// 群组增量同步响应
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct IncrementalGroupsResp {
    #[serde(default)]
    pub version: u64,
    #[serde(rename = "versionID", default)]
    pub version_id: String,
    #[serde(default)]
    pub full: bool,
    #[serde(default)]
    pub delete: Vec<String>,
    #[serde(default)]
    pub insert: Vec<GroupProfile>,
    #[serde(default)]
    pub update: Vec<GroupProfile>,
}
