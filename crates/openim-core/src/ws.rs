use anyhow::Result;
use base64::engine::general_purpose::STANDARD;
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use futures_util::SinkExt; // 调用 write.send(...) 必须导入这个 trait
use futures_util::StreamExt;
use openim_protocol::openim::sdkws::{MsgData, PushMessages, UserSendMsgResp};
use prost::Message as ProstMessage; // 起别名，避免和下面的 WsMessage 重名
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message as WsMessage;

type PendingMap = Arc<Mutex<HashMap<String, oneshot::Sender<GeneralWsResp>>>>;

/// OpenIM WebSocket 长连接客户端，通过内部 mpsc 通道向后台写任务发送消息
pub struct WsClient {
    user_id: String,
    token: String,
    platform: Platform,
    tx: mpsc::Sender<String>,
    pending: PendingMap,
}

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

/// OpenIM 支持的客户端平台类型（对应 protocol/constant/platform_id_to_name.go）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum Platform {
    Ios = 1,
    Android = 2,
    Windows = 3,
    Osx = 4,
    Web = 5,
    MiniWeb = 6,
    Linux = 7,
    AndroidPad = 8,
    IPad = 9,
    Admin = 10,
    HarmonyOs = 11,
    Bot = 12,
}

/// 3. 构造握手 URL: ws://127.0.0.1:10001/?v=<base64>
fn build_ws_url(ws_addr: &str, user_id: &str, token: &str, platform: Platform) -> Result<String> {
    let args = WsConnArgs {
        user_id,
        token,
        platform_id: platform as i32,
        operation_id: "rust_sdk_init",
        sdk_type: "js", // 关键：告诉网关使用 JsonEncoder
    };
    let json_bytes = serde_json::to_vec(&args)?;
    let encoded = URL_SAFE_NO_PAD.encode(json_bytes);
    // 确保端口与 ?v= 之间包含根路径 /，避免 HTTP 握手请求行缺少路径返回 400
    let base = ws_addr.trim_end_matches('/');
    Ok(format!("{base}/?v={encoded}"))
}

/// 4. 建立 WebSocket 连接，启动读写后台任务并返回 WsClient
pub async fn connect(
    ws_addr: &str,
    user_id: &str,
    token: &str,
    platform: Platform,
) -> Result<WsClient> {
    let url = build_ws_url(ws_addr, user_id, token, platform)?;
    println!("Connecting to: {url}");

    let (ws_stream, resp) = connect_async(&url).await?;
    println!("Connected! HTTP status: {}", resp.status());

    // 拆分为写端(Sink)和读端(Stream)
    let (mut write, mut read) = ws_stream.split();

    let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
    let pending_for_read = Arc::clone(&pending);

    // 在后台异步任务中持续读取服务端推送
    tokio::spawn(async move {
        while let Some(msg) = read.next().await {
            match msg {
                // 网关在 sdkType="js" 时通过 Binary 帧传输 JSON 信封
                Ok(WsMessage::Binary(bytes)) => {
                    handle_binary_msg(&bytes, &pending_for_read);
                }
                Ok(m) => println!("Received: {m:?}"),
                Err(e) => {
                    eprintln!("WebSocket read error: {e}");
                    break;
                }
            }
        }
        println!("WebSocket read loop ended");
    });

    // 新增：写循环（通过 mpsc 通道接收要发的 JSON 字符串）
    let (tx, mut rx) = mpsc::channel::<String>(32);
    tokio::spawn(async move {
        while let Some(text) = rx.recv().await {
            // openim-msggateway 仅支持通过 Binary 帧接收业务请求，不支持 Text 帧
            if let Err(e) = write
                .send(WsMessage::Binary(text.into_bytes().into()))
                .await
            {
                eprintln!("WebSocket write error: {e}");
                break;
            }
        }
    });

    Ok(WsClient {
        user_id: user_id.to_string(),
        token: token.to_string(),
        platform,
        tx,
        pending,
    })
}

/// 解析网关发来的 Binary JSON 帧并按 req_identifier 分发处理
fn handle_binary_msg(bytes: &[u8], pending: &PendingMap) {
    // 1. 解外层 JSON 信封
    let resp: GeneralWsResp = match serde_json::from_slice(bytes) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("parse GeneralWsResp failed: {e}");
            return;
        }
    };

    // 如果有正在等待该 msg_incr 的请求，直接把回包交还给它
    if let Some(tx) = pending.lock().unwrap().remove(&resp.msg_incr) {
        let _ = tx.send(resp);
        return;
    }

    // 2. 检查服务端业务错误码
    if resp.err_code != 0 {
        eprintln!("server error: code={}, msg={}", resp.err_code, resp.err_msg);
        return;
    }

    if resp.data.is_empty() {
        return;
    }

    // 3. Base64 解码出内层 Protobuf 字节
    let pb_bytes = match STANDARD.decode(&resp.data) {
        Ok(b) => b,
        Err(e) => {
            eprintln!("base64 decode failed: {e}");
            return;
        }
    };

    // 4. 按 req_identifier 解码对应的 Protobuf 结构体
    match resp.req_identifier {
        1003 => match UserSendMsgResp::decode(pb_bytes.as_slice()) {
            Ok(r) => println!(
                "SendMsg OK -> server_msg_id={}, client_msg_id={}",
                r.server_msg_id, r.client_msg_id
            ),
            Err(e) => eprintln!("decode UserSendMsgResp failed: {e}"),
        },
        2001 => match PushMessages::decode(pb_bytes.as_slice()) {
            Ok(push) => {
                // &push.msgs 只读借用遍历 HashMap，不转移所有权
                for (conv_id, pull) in &push.msgs {
                    for m in &pull.msgs {
                        println!(
                            "PushMsg [conv={conv_id}] from={} content={}",
                            m.send_id,
                            String::from_utf8_lossy(&m.content)
                        );
                    }
                }
            }
            Err(e) => eprintln!("decode PushMessages failed: {e}"),
        },
        other => println!("Unhandled req_identifier={other}"),
    }
}

impl WsClient {
    /// 发送单聊文本消息（WSSendMsg = 1003）
    pub async fn send_text_message(&self, recv_id: &str, text: &str) -> Result<UserSendMsgResp> {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis() as i64;
        let client_msg_id = format!("rust_{now_ms}");
        let msg_incr = client_msg_id.clone();

        // 1. 构造内层 Protobuf MsgData
        let msg = MsgData {
            send_id: self.user_id.clone(),
            recv_id: recv_id.to_string(),
            client_msg_id,
            sender_platform_id: self.platform as i32,
            session_type: 1,   // 1 = 单聊
            msg_from: 100,     // 100 = 用户消息
            content_type: 101, // 101 = 文本消息
            content: serde_json::to_vec(&serde_json::json!({ "content": text }))?,
            send_time: now_ms,
            create_time: now_ms,
            ..Default::default()
        };

        // 2. 编码成 Protobuf 字节，再 Base64 塞进外层 GeneralWsReq
        let req = GeneralWsReq {
            req_identifier: 1003, // 服务端 WSSendMsg
            token: self.token.clone(),
            send_id: self.user_id.clone(),
            operation_id: format!("op_{now_ms}"),
            msg_incr: msg_incr.clone(),
            data: STANDARD.encode(msg.encode_to_vec()),
        };

        let json = serde_json::to_string(&req)?;

        // 3. 先在 pending 表登记一次性通道（必须在发送前登记，防止回包太快找不到）
        let (resp_tx, resp_rx) = oneshot::channel();
        self.pending
            .lock()
            .unwrap()
            .insert(msg_incr.clone(), resp_tx);

        // 4. 发送请求；发送失败时清理残留条目
        if let Err(e) = self.tx.send(json).await {
            self.pending.lock().unwrap().remove(&msg_incr);
            return Err(e.into());
        }

        // 5. 等待回包（最多等 10 秒）
        let resp = match tokio::time::timeout(Duration::from_secs(10), resp_rx).await {
            Ok(Ok(r)) => r,
            Ok(Err(_)) => {
                self.pending.lock().unwrap().remove(&msg_incr);
                anyhow::bail!("ws response channel closed");
            }
            Err(_) => {
                self.pending.lock().unwrap().remove(&msg_incr);
                anyhow::bail!("wait ws response");
            }
        };

        if resp.err_code != 0 {
            anyhow::bail!("server error: code={}, msg={}", resp.err_code, resp.err_msg);
        }
        let pb_bytes = STANDARD.decode(&resp.data)?;
        let send_resp = UserSendMsgResp::decode(pb_bytes.as_slice())?;
        Ok(send_resp)
    }
}
