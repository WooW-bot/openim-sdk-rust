use anyhow::Result;
use serde::Deserialize;

use crate::http::{ApiResp, next_operation_id};
use crate::Platform;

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
    let client = reqwest::Client::builder().build()?;

    // 1. 获取管理员 token
    let admin_resp: ApiResp<TokenData> = client
        .post(format!("{base}/auth/get_admin_token"))
        .header("operationID", next_operation_id("auth_admin"))
        .json(&serde_json::json!({
            "secret": secret,
            "userID": admin_user_id,
        }))
        .send()
        .await?
        .json()
        .await?;

    let admin_token = admin_resp
        .ensure_ok("get_admin_token")?
        .ok_or_else(|| anyhow::anyhow!("admin token data is empty"))?
        .token;

    // 2. 用管理员 token 换取目标用户的 token
    let user_resp: ApiResp<TokenData> = client
        .post(format!("{base}/auth/get_user_token"))
        .header("operationID", next_operation_id("auth_user"))
        .header("token", &admin_token)
        .json(&serde_json::json!({
            "userID": user_id,
            "platformID": platform as i32,
        }))
        .send()
        .await?
        .json()
        .await?;

    let user_token = user_resp
        .ensure_ok("get_user_token")?
        .ok_or_else(|| anyhow::anyhow!("user token data is empty"))?
        .token;

    Ok(user_token)
}
