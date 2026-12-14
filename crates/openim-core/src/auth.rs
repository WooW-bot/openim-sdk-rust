use anyhow::Result;
use serde::Deserialize;

use crate::ws::Platform;

/// OpenIM REST API 通用外层响应（泛型 T 对应具体的 data 结构）
#[derive(Deserialize)]
struct ApiResp<T> {
    #[serde(rename = "errCode")]
    err_code: i32,
    #[serde(rename = "errMsg")]
    err_msg: String,
    data: Option<T>,
}

#[derive(Deserialize)]
struct TokenData {
    token: String,
}

/// 通过管理员密钥自动签发指定用户的 Token（本地开发/测试用）
pub async fn get_user_token(
    api_addr: &str,
    secret: &str,
    admin_user_id: &str,
    user_id: &str,
    platform: Platform,
) -> Result<String> {
    let base = api_addr.trim_end_matches('/');
    let client = reqwest::Client::builder().no_proxy().build()?;

    // 1. 获取管理员 token
    let admin_resp: ApiResp<TokenData> = client
        .post(format!("{base}/auth/get_admin_token"))
        .header("operationID", "rust_get_admin_token")
        .json(&serde_json::json!({
            "secret": secret,
            "userID": admin_user_id,
        }))
        .send()
        .await?
        .json()
        .await?;

    if admin_resp.err_code != 0 {
        anyhow::bail!(
            "get_admin_token failed: code={}, msg={}",
            admin_resp.err_code,
            admin_resp.err_msg
        );
    }
    let admin_token = admin_resp
        .data
        .ok_or_else(|| anyhow::anyhow!("admin token data is empty"))?
        .token;

    // 2. 用管理员 token 换取目标用户的 token
    let user_resp: ApiResp<TokenData> = client
        .post(format!("{base}/auth/get_user_token"))
        .header("operationID", "rust_get_user_token")
        .header("token", &admin_token)
        .json(&serde_json::json!({
            "userID": user_id,
            "platformID": platform as i32,
        }))
        .send()
        .await?
        .json()
        .await?;

    if user_resp.err_code != 0 {
        anyhow::bail!(
            "get_user_token failed: code={}, msg={}",
            user_resp.err_code,
            user_resp.err_msg
        );
    }
    let user_token = user_resp
        .data
        .ok_or_else(|| anyhow::anyhow!("user token data is empty"))?
        .token;

    Ok(user_token)
}
