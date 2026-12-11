use anyhow::Result;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use tokio_tungstenite::connect_async;

/// 1. 握手参数（对应服务端 UserConnContextInfo）
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct WsConnArgs<'a> {
    #[serde(rename = "userID")]
    user_id: &'a str,
    token: &'a str,
    #[serde(rename = "platformID")]
    platform_id: i32,
    #[serde(rename = "operationID")]
    operation_id: &'a str,
    sdk_type: &'a str,
}

/// 2. 通用 WebSocket 请求 / 响应信封（JSON 模式）
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GeneralWsReq {
    pub req_identifier: i32,
    pub token: String,
    #[serde(rename = "sendID")]
    pub send_id: String,
    #[serde(rename = "operationID")]
    pub operation_id: String,
    pub msg_incr: String,
    pub data: String, // Base64 编码后的 Protobuf 字节
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GeneralWsResp {
    pub req_identifier: i32,
    pub err_code: i32,
    pub err_msg: String,
    pub msg_incr: String,
    #[serde(rename = "operationID")]
    pub operation_id: String,
    pub data: String,
}

/// 3. 构造握手 URL: ws://127.0.0.1:10001?v=<base64>
fn build_ws_url(ws_addr: &str, user_id: &str, token: &str, platform_id: i32) -> Result<String> {
    let args = WsConnArgs {
        user_id,
        token,
        platform_id,
        operation_id: "rust_sdk_init",
        sdk_type: "js", // 关键：告诉网关使用 JsonEncoder
    };
    let json_bytes = serde_json::to_vec(&args)?;
    let encoded = URL_SAFE_NO_PAD.encode(json_bytes);
    let base = ws_addr.trim_end_matches('/');
    Ok(format!("{base}/?v={encoded}"))
}

/// 4. 建立 WebSocket 连接并启动读循环
pub async fn connect(ws_addr: &str, user_id: &str, token: &str, platform_id: i32) -> Result<()> {
    let url = build_ws_url(ws_addr, user_id, token, platform_id)?;
    println!("Connecting to: {url}");

    let (ws_stream, resp) = connect_async(&url).await?;
    println!("Connected! HTTP status: {}", resp.status());

    // 拆分为写端(Sink)和读端(Stream)
    let (_write, mut read) = ws_stream.split();

    // 在后台异步任务中持续读取服务端推送
    tokio::spawn(async move {
        while let Some(msg) = read.next().await {
            match msg {
                Ok(m) => println!("Received: {m:?}"),
                Err(e) => {
                    eprintln!("WebSocket read error: {e}");
                    break;
                }
            }
        }
        println!("WebSocket read loop ended");
    });

    Ok(())
}
