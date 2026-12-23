use std::time::Duration;

use anyhow::Result;
use serde::Deserialize;

use crate::Platform;
use crate::http::{ApiResp, next_operation_id};

const AUTH_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const AUTH_REQUEST_TIMEOUT: Duration = Duration::from_secs(30);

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
    let client = reqwest::Client::builder()
        .connect_timeout(AUTH_CONNECT_TIMEOUT)
        .timeout(AUTH_REQUEST_TIMEOUT)
        .build()?;

    // 1. 获取管理员 token
    let admin_op = next_operation_id("auth_admin");
    let admin_http_resp = client
        .post(format!("{base}/auth/get_admin_token"))
        .header("operationID", &admin_op)
        .json(&serde_json::json!({
            "secret": secret,
            "userID": admin_user_id,
        }))
        .send()
        .await?;
    if !admin_http_resp.status().is_success() {
        let status = admin_http_resp.status();
        let body = admin_http_resp.text().await.unwrap_or_default();
        anyhow::bail!("get_admin_token http error: status={status}, op={admin_op}, body={body}");
    }
    let admin_resp: ApiResp<TokenData> = admin_http_resp.json().await?;

    let admin_token = admin_resp
        .ensure_ok(&format!("get_admin_token (op={admin_op})"))?
        .ok_or_else(|| anyhow::anyhow!("admin token data is empty"))?
        .token;

    // 2. 用管理员 token 换取目标用户的 token
    let user_op = next_operation_id("auth_user");
    let user_http_resp = client
        .post(format!("{base}/auth/get_user_token"))
        .header("operationID", &user_op)
        .header("token", &admin_token)
        .json(&serde_json::json!({
            "userID": user_id,
            "platformID": platform as i32,
        }))
        .send()
        .await?;
    if !user_http_resp.status().is_success() {
        let status = user_http_resp.status();
        let body = user_http_resp.text().await.unwrap_or_default();
        anyhow::bail!("get_user_token http error: status={status}, op={user_op}, body={body}");
    }
    let user_resp: ApiResp<TokenData> = user_http_resp.json().await?;

    let user_token = user_resp
        .ensure_ok(&format!("get_user_token (op={user_op})"))?
        .ok_or_else(|| anyhow::anyhow!("user token data is empty"))?
        .token;

    Ok(user_token)
}
