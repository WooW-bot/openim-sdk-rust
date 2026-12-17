use anyhow::Result;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::sync::atomic::{AtomicU64, Ordering};

static HTTP_OP_SEQ: AtomicU64 = AtomicU64::new(1);

/// 通用 API 外层响应
#[derive(Deserialize)]
struct ApiResp<T> {
    #[serde(rename = "errCode")]
    err_code: i32,
    #[serde(rename = "errMsg")]
    err_msg: String,
    data: Option<T>,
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
    pub nickname: String,
    #[serde(rename = "faceURL")]
    pub face_url: String,
}

/// 好友资料（对应 sdkws.FriendInfo）
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FriendProfile {
    pub remark: String,
    pub friend_user: UserProfile,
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
        let client = reqwest::Client::builder().no_proxy().build()?;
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
        let op_id = format!("http_op_{}", HTTP_OP_SEQ.fetch_add(1, Ordering::Relaxed));
        let mut req_builder = self
            .client
            .post(format!("{}{}", self.api_addr, path))
            .header("operationID", op_id);

        if let Some(t) = &self.token {
            req_builder = req_builder.header("token", t);
        }

        let resp: ApiResp<Resp> = req_builder.json(body).send().await?.json().await?;
        if resp.err_code != 0 {
            anyhow::bail!(
                "api {path} failed: code={}, msg={}",
                resp.err_code,
                resp.err_msg
            );
        }
        resp.data
            .ok_or_else(|| anyhow::anyhow!("api {path} returned empty data"))
    }

    async fn post_empty<Req: Serialize>(&self, path: &str, body: &Req) -> Result<()> {
        let op_id = format!("http_op_{}", HTTP_OP_SEQ.fetch_add(1, Ordering::Relaxed));
        let mut req_builder = self
            .client
            .post(format!("{}{}", self.api_addr, path))
            .header("operationID", op_id);

        if let Some(t) = &self.token {
            req_builder = req_builder.header("token", t);
        }

        let resp: ApiResp<serde_json::Value> = req_builder.json(body).send().await?.json().await?;
        if resp.err_code != 0 {
            anyhow::bail!(
                "api {path} failed: code={}, msg={}",
                resp.err_code,
                resp.err_msg
            );
        }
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
}
