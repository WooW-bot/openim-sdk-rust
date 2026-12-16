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

    /// 批量获取用户资料（/user/get_users_info）
    pub async fn get_users_info(&self, user_ids: &[String]) -> Result<Vec<UserProfile>> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Resp {
            #[serde(default)]
            users_info: Vec<UserProfile>,
        }

        let res: Resp = self
            .post(
                "/user/get_users_info",
                &serde_json::json!({ "userIDs": user_ids }),
            )
            .await?;
        Ok(res.users_info)
    }

    /// 获取好友列表（/friend/get_friend_list）
    pub async fn get_friend_list(&self, user_id: &str) -> Result<Vec<FriendProfile>> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Resp {
            #[serde(default)]
            friends_info: Vec<FriendProfile>,
        }

        let body = serde_json::json!({
            "userID": user_id,
            "pagination": { "pageNumber": 1, "showNumber": 100 }
        });
        let res: Resp = self.post("/friend/get_friend_list", &body).await?;
        Ok(res.friends_info)
    }
}
