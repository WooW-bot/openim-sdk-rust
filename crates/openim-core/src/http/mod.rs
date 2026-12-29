use anyhow::Result;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};


mod friend;
mod group;
mod misc;
mod object;

pub use object::cancel_upload;

const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const HTTP_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const HTTP_UPLOAD_TIMEOUT: Duration = Duration::from_secs(120);
pub(super) const DEFAULT_PAGE_SIZE: i32 = 100;

/// 将值直接序列化为 JSON 裸值。
/// `open-im-server` 使用自定义的 `github.com/openimsdk/protocol/wrapperspb`，
/// 其 `UnmarshalJSON` 解析的是裸值（如 `2`、`true`、`"alice"`），而非 `{"value": ...}`。
pub(super) fn pb_wrapper<T: Serialize>(value: T) -> serde_json::Value {
    serde_json::json!(value)
}

/// 循环分页拉取全部数据（直到单页返回条数 < `DEFAULT_PAGE_SIZE`）
pub(super) async fn fetch_all_pages<T, F, Fut>(mut fetch_page: F) -> Result<Vec<T>>
where
    F: FnMut(i32, i32) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<T>>>,
{
    let mut all = Vec::new();
    let mut page = 1;
    loop {
        let batch = fetch_page(page, DEFAULT_PAGE_SIZE).await?;
        let count = batch.len();
        all.extend(batch);
        if count < DEFAULT_PAGE_SIZE as usize {
            break;
        }
        page += 1;
    }
    Ok(all)
}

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

pub mod friend_handle_result {
    pub const AGREE: i32 = 1;
    pub const REFUSE: i32 = -1;
}

pub const GROUP_TYPE_WORKING: i32 = 2;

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

/// 将 JSON `null` 或缺失数组字段反序列化为空 `Vec`（兼容 Go `nil` 切片序列化为 `null`）。
pub(crate) fn null_vec<'de, D, T>(deserializer: D) -> std::result::Result<Vec<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Ok(Option::<Vec<T>>::deserialize(deserializer)?.unwrap_or_default())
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
pub(super) struct Pagination {
    page_number: i32,
    show_number: i32,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct GetGroupsInfoReq<'a> {
    #[serde(rename = "groupIDs")]
    group_ids: &'a [String],
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct GetGroupsInfoResp {
    #[serde(default)]
    group_infos: Option<Vec<GroupProfile>>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct GetJoinedGroupListReq<'a> {
    #[serde(rename = "fromUserID")]
    from_user_id: &'a str,
    pagination: Pagination,
}

#[derive(Deserialize)]
pub(super) struct GetJoinedGroupListResp {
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
    #[serde(default)]
    pub group_name: String,
    #[serde(rename = "faceURL", default)]
    pub face_url: String,
    #[serde(default)]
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
    pub(super) fn normalize(mut self) -> Self {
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
    event_tx: Option<tokio::sync::broadcast::Sender<crate::ws::SdkEvent>>,
}

impl OpenimHttpClient {
    pub fn new(api_addr: &str, token: Option<String>) -> Result<Self> {
        let client = reqwest::Client::builder()
            .connect_timeout(HTTP_CONNECT_TIMEOUT)
            .timeout(HTTP_REQUEST_TIMEOUT)
            .build()?;
        Ok(Self {
            client,
            api_addr: api_addr.trim_end_matches('/').to_string(),
            token,
            event_tx: None,
        })
    }

    /// 绑定 SDK 事件广播通道，当 HTTP 接口返回 Token 失效/被踢错误码时自动发出掉线事件。
    pub fn with_event_tx(
        mut self,
        tx: tokio::sync::broadcast::Sender<crate::ws::SdkEvent>,
    ) -> Self {
        self.event_tx = Some(tx);
        self
    }

    /// 通用底层 POST：携带 token / operationID，校验 HTTP 状态码并拆包 ApiResp<Resp>
    async fn send_api_request<Req, Resp>(&self, path: &str, body: &Req) -> Result<Option<Resp>>
    where
        Req: Serialize + ?Sized,
        Resp: DeserializeOwned,
    {
        let op_id = next_operation_id("http");
        let mut req_builder = self
            .client
            .post(format!("{}{}", self.api_addr, path))
            .header("operationID", &op_id);

        if let Some(t) = &self.token {
            req_builder = req_builder.header("token", t);
        }

        let http_resp = req_builder.json(body).send().await?;
        let status = http_resp.status();
        if !status.is_success() {
            let err_body = http_resp.text().await.unwrap_or_default();
            anyhow::bail!("api {path} http error: status={status}, op={op_id}, body={err_body}");
        }

        let resp: ApiResp<Resp> = http_resp.json().await?;
        if resp.err_code != 0
            && crate::ws::constants::ERR_CODE_TOKEN_EXPIRED_RANGE.contains(&resp.err_code)
            && let Some(ref tx) = self.event_tx
        {
            if resp.err_code == crate::ws::constants::ERR_CODE_KICKED_TOKEN {
                let _ = tx.send(crate::ws::SdkEvent::KickedOffline);
            } else {
                let _ = tx.send(crate::ws::SdkEvent::UserTokenExpired);
            }
        }
        resp.ensure_ok(&format!("api {path} (op={op_id})"))
    }

    /// 通用泛型 POST 请求：要求 `data` 非空
    pub async fn post<Req, Resp>(&self, path: &str, body: &Req) -> Result<Resp>
    where
        Req: Serialize + ?Sized,
        Resp: DeserializeOwned,
    {
        self.send_api_request(path, body)
            .await?
            .ok_or_else(|| anyhow::anyhow!("api {path} returned empty data"))
    }

    async fn post_empty<Req: Serialize>(&self, path: &str, body: &Req) -> Result<()> {
        let _: Option<serde_json::Value> = self.send_api_request(path, body).await?;
        Ok(())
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

/// 通用增量同步响应（兼容 Go `nil` 切片序列化为 `null`）
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", bound(deserialize = "T: Deserialize<'de>"))]
pub struct IncrementalResp<T> {
    #[serde(default)]
    pub version: u64,
    #[serde(rename = "versionID", default)]
    pub version_id: String,
    #[serde(default)]
    pub full: bool,
    #[serde(default = "Vec::new", deserialize_with = "null_vec")]
    pub delete: Vec<String>,
    #[serde(default = "Vec::new", deserialize_with = "null_vec")]
    pub insert: Vec<T>,
    #[serde(default = "Vec::new", deserialize_with = "null_vec")]
    pub update: Vec<T>,
}

/// 群成员增量同步响应
pub type IncrementalGroupMembersResp = IncrementalResp<GroupMemberProfile>;
/// 好友增量同步响应
pub type IncrementalFriendsResp = IncrementalResp<FriendProfile>;
/// 群组增量同步响应
pub type IncrementalGroupsResp = IncrementalResp<GroupProfile>;
/// 会话增量同步响应
pub type IncrementalConversationsResp = IncrementalResp<ServerConversation>;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn incremental_resp_accepts_null_slices() {
        let json = r#"{"version":5,"versionID":"v5","full":false,"delete":null,"insert":null,"update":null}"#;
        let parsed: IncrementalFriendsResp = serde_json::from_str(json).unwrap();
        assert_eq!(parsed.version, 5);
        assert_eq!(parsed.version_id, "v5");
        assert!(!parsed.full);
        assert!(parsed.delete.is_empty());
        assert!(parsed.insert.is_empty());
        assert!(parsed.update.is_empty());
    }
}
