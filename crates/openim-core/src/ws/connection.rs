//! WebSocket 长连接生命周期管理：握手 URL 构造、连接/重连状态机与单会话事件循环。
//!
//! ```text
//! connect_with_sdk_type (mod.rs)
//!   └─ dial_ws (首次拨号，10s 超时)
//!        └─ tokio::spawn(WsLoopCtx::run(Some(stream)))
//!
//! WsLoopCtx::run  [外层重连循环]
//!   ├─ 有 initial_stream ──► 直接使用
//!   ├─ 无 initial_stream ──► reconnect()
//!   │                          ├─ sleep(backoff) [可被 shutdown / reconnect_notify 打断]
//!   │                          ├─ build_ws_url() [生成新 operationID]
//!   │                          └─ dial_ws()      [失败则 backoff × 2，上限 30s]
//!   │                        成功 ──► 重置 backoff = 1s
//!   │                        返回 None (已登出) ──► 退出任务
//!   ├─ 广播 SdkEvent::Connected
//!   ├─ run_session(write, read)  [内层单连接 select! 循环]
//!   │    ├─ read.next()         ──► Binary: handle_binary_msg()，被踢则返回 Kicked
//!   │    │                          Pong / 其他帧: 刷新 last_recv
//!   │    │                          Close / Err / None: 返回 Disconnected(reason)
//!   │    ├─ rx.recv()           ──► 发送业务帧；tx 全部 drop 则返回 Shutdown
//!   │    ├─ ping_interval(20s)  ──► 超过 45s 无收包则优雅关闭并返回 Disconnected
//!   │    │                          否则发送 Ping
//!   │    ├─ shutdown_rx         ──► 优雅关闭 (2s 超时) 并返回 Shutdown
//!   │    └─ reconnect_notify    ──► 优雅关闭 (2s 超时) 并返回 NetworkSwitched
//!   ├─ 清空 pending (未完成的请求不会再收到回包)
//!   └─ 根据 SessionExit 决定下一步:
//!        ├─ Shutdown / Kicked ──► 退出后台任务
//!        ├─ NetworkSwitched   ──► backoff = 200ms，发 Disconnected，进入下一轮重连
//!        └─ Disconnected(r)   ──► 发 Disconnected(r)，进入下一轮重连
//! ```

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Result;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use tokio::sync::{Notify, broadcast, mpsc, watch};
use tokio::time::timeout;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use crate::db::LocalDb;
use crate::http::{OpenimHttpClient, next_operation_id};
use crate::types::Platform;

use super::dispatch::handle_binary_msg;
use super::envelope::SdkType;
use super::{OnlineStatusMap, PendingMap, SdkEvent};

pub(super) const WS_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
pub(super) const WS_CLOSE_TIMEOUT: Duration = Duration::from_secs(2);
pub(super) const WS_PING_INTERVAL: Duration = Duration::from_secs(20);
pub(super) const WS_PONG_TIMEOUT: Duration = Duration::from_secs(45);
pub(super) const WS_BACKOFF_INITIAL: Duration = Duration::from_secs(1);
pub(super) const WS_BACKOFF_MAX: Duration = Duration::from_secs(30);
pub(super) const WS_BACKOFF_NETWORK_SWITCH: Duration = Duration::from_millis(200);

pub(super) type WsRawStream = tokio_tungstenite::WebSocketStream<
    tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
>;
pub(super) type WsSink = futures_util::stream::SplitSink<WsRawStream, WsMessage>;
pub(super) type WsStream = futures_util::stream::SplitStream<WsRawStream>;

enum SessionExit {
    Shutdown,
    Kicked,
    Disconnected(String),
    NetworkSwitched,
}

pub(super) struct WsLoopCtx {
    pub ws_addr: String,
    pub user_id: String,
    pub token: String,
    pub platform: Platform,
    pub sdk_type: SdkType,
    pub http: Option<OpenimHttpClient>,
    pub pending: PendingMap,
    pub db: Arc<LocalDb>,
    pub event_tx: broadcast::Sender<SdkEvent>,
    pub online_statuses: OnlineStatusMap,
    pub rx: mpsc::Receiver<(String, Vec<u8>)>,
    pub shutdown_rx: watch::Receiver<bool>,
    pub reconnect_notify: Arc<Notify>,
    pub backoff: Duration,
}

impl WsLoopCtx {
    pub(super) async fn run(mut self, mut initial_stream: Option<(WsSink, WsStream)>) {
        loop {
            if *self.shutdown_rx.borrow() {
                break;
            }

            let (mut write, mut read) = match initial_stream.take() {
                Some(pair) => pair,
                None => match self.reconnect().await {
                    Some(pair) => {
                        self.backoff = WS_BACKOFF_INITIAL;
                        pair
                    }
                    None => break,
                },
            };

            let _ = self.event_tx.send(SdkEvent::Connected);
            let exit = self.run_session(&mut write, &mut read).await;

            // 连接已断开：清理未完成的 pending
            self.pending.lock().unwrap().clear();

            match exit {
                SessionExit::Shutdown | SessionExit::Kicked => break,
                SessionExit::NetworkSwitched => {
                    self.backoff = WS_BACKOFF_NETWORK_SWITCH;
                    let _ = self
                        .event_tx
                        .send(SdkEvent::Disconnected("network switched".into()));
                }
                SessionExit::Disconnected(reason) => {
                    let _ = self.event_tx.send(SdkEvent::Disconnected(reason));
                }
            }
        }
    }

    async fn reconnect(&mut self) -> Option<(WsSink, WsStream)> {
        loop {
            if *self.shutdown_rx.borrow() {
                return None;
            }

            log::info!("Reconnecting in {:?}...", self.backoff);
            tokio::select! {
                _ = tokio::time::sleep(self.backoff) => {}
                res = self.shutdown_rx.changed() => {
                    if res.is_err() || *self.shutdown_rx.borrow() {
                        return None;
                    }
                }
                _ = self.reconnect_notify.notified() => {
                    log::info!("Reconnect backoff interrupted by network change");
                    self.backoff = WS_BACKOFF_NETWORK_SWITCH;
                }
            }

            if *self.shutdown_rx.borrow() {
                return None;
            }

            let reconn_url = match build_ws_url(
                &self.ws_addr,
                &self.user_id,
                &self.token,
                self.platform,
                self.sdk_type,
            ) {
                Ok(u) => u,
                Err(e) => {
                    log::warn!("Build reconnect ws url failed: {e}");
                    self.backoff = (self.backoff * 2).min(WS_BACKOFF_MAX);
                    continue;
                }
            };

            match dial_ws(&reconn_url, "Reconnected", self.sdk_type).await {
                Ok(pair) => return Some(pair),
                Err(e) => {
                    log::warn!("Reconnect failed: {e}");
                    self.backoff = (self.backoff * 2).min(WS_BACKOFF_MAX);
                }
            }
        }
    }

    async fn run_session(&mut self, write: &mut WsSink, read: &mut WsStream) -> SessionExit {
        let mut ping_interval = tokio::time::interval(WS_PING_INTERVAL);
        // 消耗掉第 0 秒的首次 tick，避免刚连上就发 Ping
        ping_interval.tick().await;
        let mut last_recv = Instant::now();

        loop {
            tokio::select! {
                // 分支 1：接收服务端推送或回包
                msg = read.next() => {
                    match msg {
                        Some(Ok(WsMessage::Binary(bytes))) => {
                            last_recv = Instant::now();
                            if handle_binary_msg(
                                &bytes,
                                self.sdk_type,
                                &self.pending,
                                &self.db,
                                &self.event_tx,
                                &self.user_id,
                                self.http.as_ref(),
                                Some(&self.online_statuses),
                            ) {
                                return SessionExit::Kicked;
                            }
                        }
                        Some(Ok(WsMessage::Pong(_))) => {
                            last_recv = Instant::now();
                            log::debug!("Recv Pong");
                        }
                        Some(Ok(WsMessage::Close(frame))) => {
                            log::info!("WebSocket close frame received: {frame:?}");
                            return SessionExit::Disconnected("server closed".into());
                        }
                        Some(Ok(m)) => {
                            last_recv = Instant::now();
                            log::debug!("Received: {m:?}");
                        }
                        Some(Err(e)) => {
                            log::warn!("WebSocket read error: {e}");
                            return SessionExit::Disconnected(format!("read error: {e}"));
                        }
                        None => {
                            log::info!("WebSocket closed by server");
                            return SessionExit::Disconnected("server closed".into());
                        }
                    }
                }
                // 分支 2：接收业务层要发送的二进制帧（JSON 或 Protobuf）
                payload = self.rx.recv() => {
                    match payload {
                        Some((msg_incr, bytes)) => {
                            if !msg_incr.is_empty()
                                && !self.pending.lock().unwrap().contains_key(&msg_incr)
                            {
                                log::info!(
                                    "Dropping stale/timed-out WS frame msg_incr={msg_incr}"
                                );
                                continue;
                            }
                            match tokio::time::timeout(
                                std::time::Duration::from_secs(10),
                                write.send(WsMessage::Binary(bytes)),
                            ).await {
                                Ok(Ok(())) => {}
                                Ok(Err(e)) => {
                                    log::warn!("WebSocket write error: {e}");
                                    return SessionExit::Disconnected(format!("write error: {e}"));
                                }
                                Err(_) => {
                                    log::warn!("WebSocket write timeout (10s)");
                                    return SessionExit::Disconnected("write timeout".into());
                                }
                            }
                        }
                        None => {
                            log::info!("WsClient dropped, exiting loop");
                            return SessionExit::Shutdown;
                        }
                    }
                }
                // 分支 3：每 20 秒发一次 Ping 心跳，并检测 Pong / 收包超时
                _ = ping_interval.tick() => {
                    if last_recv.elapsed() > WS_PONG_TIMEOUT {
                        log::warn!(
                            "WebSocket heartbeat timeout (no data for {:?})",
                            last_recv.elapsed()
                        );
                        close_ws_gracefully(write).await;
                        return SessionExit::Disconnected("heartbeat timeout".into());
                    }
                    log::debug!("Sending Ping...");
                    match tokio::time::timeout(
                        std::time::Duration::from_secs(10),
                        write.send(WsMessage::Ping(Default::default())),
                    ).await {
                        Ok(Ok(())) => {}
                        Ok(Err(e)) => {
                            log::warn!("WebSocket ping error: {e}");
                            return SessionExit::Disconnected(format!("ping error: {e}"));
                        }
                        Err(_) => {
                            log::warn!("WebSocket ping write timeout (10s)");
                            return SessionExit::Disconnected("ping timeout".into());
                        }
                    }
                }
                // 分支 4：主动登出信号（或 WsClient 被直接 drop）
                res = self.shutdown_rx.changed() => {
                    if res.is_err() || *self.shutdown_rx.borrow() {
                        close_ws_gracefully(write).await;
                        return SessionExit::Shutdown;
                    }
                }
                // 分支 5：网络切换强制重连信号
                _ = self.reconnect_notify.notified() => {
                    close_ws_gracefully(write).await;
                    return SessionExit::NetworkSwitched;
                }
            }
        }
    }
}

pub(super) async fn dial_ws(
    url: &str,
    label: &str,
    sdk_type: SdkType,
) -> Result<(WsSink, WsStream)> {
    let start = Instant::now();
    let (ws_stream, resp) = timeout(WS_CONNECT_TIMEOUT, connect_async(url))
        .await
        .map_err(|_| anyhow::anyhow!("ws connect timeout after {:?}", WS_CONNECT_TIMEOUT))?
        .map_err(|e| match e {
            tokio_tungstenite::tungstenite::Error::Http(http_resp) => {
                let status = http_resp.status();
                let body = http_resp
                    .body()
                    .as_deref()
                    .map(|b| String::from_utf8_lossy(b).into_owned())
                    .unwrap_or_default();
                anyhow::anyhow!("{}", format_ws_http_error(status.as_u16(), &body))
            }
            other => anyhow::Error::from(other),
        })?;
    log::info!(
        "{label}! HTTP status: {} (sdkType={}, cost={}ms)",
        resp.status(),
        sdk_type.as_str(),
        start.elapsed().as_millis()
    );
    Ok(ws_stream.split())
}

/// 将 OpenIM WS 握手失败时的 JSON 业务错误体统一格式化为
/// `code=<errCode>, msg=<errMsg>`，与 HTTP API 保持一致供上层解析。
fn format_ws_http_error(http_status: u16, body: &str) -> String {
    if let Ok(val) = serde_json::from_str::<serde_json::Value>(body)
        && let Some(code) = val.get("errCode").and_then(|v| v.as_i64())
        && code != 0
    {
        let err_msg = val
            .get("errMsg")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim();
        let err_dlt = val
            .get("errDlt")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .trim();
        let msg = match (err_msg.is_empty(), err_dlt.is_empty()) {
            (false, false) => format!("{err_msg}: {err_dlt}"),
            (false, true) => err_msg.to_string(),
            (true, false) => err_dlt.to_string(),
            (true, true) => format!("HTTP {http_status}"),
        };
        return format!("ws handshake failed: code={code}, msg={msg}");
    }
    format!("ws handshake failed (HTTP {http_status}): {body}")
}

async fn close_ws_gracefully(write: &mut WsSink) {
    if timeout(WS_CLOSE_TIMEOUT, write.close()).await.is_err() {
        log::warn!("WebSocket close timeout after {:?}", WS_CLOSE_TIMEOUT);
    }
}

/// 握手参数（对应服务端 UserConnContextInfo）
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

/// 构造握手 URL: ws://127.0.0.1:10001/?v=<base64>
pub(super) fn build_ws_url(
    ws_addr: &str,
    user_id: &str,
    token: &str,
    platform: Platform,
    sdk_type: SdkType,
) -> Result<String> {
    let operation_id = next_operation_id(&format!("ws_init_{user_id}"));
    let args = WsConnArgs {
        user_id,
        token,
        platform_id: platform as i32,
        operation_id: &operation_id,
        sdk_type: sdk_type.as_str(),
    };
    let json_bytes = serde_json::to_vec(&args)?;
    let encoded = URL_SAFE_NO_PAD.encode(json_bytes);
    // 确保端口与 ?v= 之间包含根路径 /，避免 HTTP 握手请求行缺少路径返回 400
    let base = ws_addr.trim_end_matches('/');
    Ok(format!("{base}/?v={encoded}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Mutex;

    fn make_test_ctx() -> (
        WsLoopCtx,
        mpsc::Sender<(String, Vec<u8>)>,
        watch::Sender<bool>,
        Arc<Notify>,
    ) {
        let (tx, rx) = mpsc::channel(4);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (event_tx, _) = broadcast::channel(8);
        let reconnect_notify = Arc::new(Notify::new());
        let db = Arc::new(LocalDb::open(":memory:").unwrap());
        let ctx = WsLoopCtx {
            ws_addr: "ws://127.0.0.1:1".into(),
            user_id: "u1".into(),
            token: "t1".into(),
            platform: Platform::Ios,
            sdk_type: SdkType::Pb,
            http: None,
            pending: Arc::new(Mutex::new(HashMap::new())),
            db,
            event_tx,
            online_statuses: Arc::new(Mutex::new(HashMap::new())),
            rx,
            shutdown_rx,
            reconnect_notify: Arc::clone(&reconnect_notify),
            backoff: Duration::from_secs(30),
        };
        (ctx, tx, shutdown_tx, reconnect_notify)
    }

    #[test]
    fn format_ws_http_error_extracts_openim_code_and_msg() {
        let s = format_ws_http_error(
            200,
            r#"{"errCode":1503,"errMsg":"TokenMalformedError","errDlt":""}"#,
        );
        assert_eq!(s, "ws handshake failed: code=1503, msg=TokenMalformedError");

        let s2 = format_ws_http_error(
            200,
            r#"{"errCode":500,"errMsg":"ServerInternalError","errDlt":"invalid syntax"}"#,
        );
        assert_eq!(
            s2,
            "ws handshake failed: code=500, msg=ServerInternalError: invalid syntax"
        );

        let s3 = format_ws_http_error(502, "bad gateway");
        assert_eq!(s3, "ws handshake failed (HTTP 502): bad gateway");
    }

    #[tokio::test]
    async fn reconnect_exits_when_shutdown_sender_dropped() {
        let (ctx, tx, shutdown_tx, _notify) = make_test_ctx();
        drop(tx);
        drop(shutdown_tx);

        // 即使未调用 close()、且 backoff 为 30s，drop 后也应立即退出重连循环
        let res = timeout(Duration::from_secs(2), ctx.run(None)).await;
        assert!(res.is_ok(), "WsLoopCtx::run should exit promptly on drop");
    }
}
