//! `WsClient` 消息构造与发送 API（`WSSendMsg`）。

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Result;
use openim_protocol::openim::sdkws::{MsgData, OfflinePushInfo, UserSendMsgResp};
use prost::Message as ProstMessage;
use serde::Serialize;

use crate::message::{
    AdvancedTextElem, AtTextElem, CardElem, CustomElem, FileElem, LocationElem, MergeElem,
    PictureBaseInfo, PictureElem, QuoteElem, SoundElem, TextElem, TypingElem, VideoElem,
    content_type,
};

use super::constants::{
    MSG_FROM_USER, REQ_SEND_MSG, SESSION_TYPE_READ_GROUP, SESSION_TYPE_SINGLE,
};
use super::{OfflinePushParam, WsClient};

static CLIENT_MSG_SEQ: AtomicU64 = AtomicU64::new(1);

/// 生成全局唯一的客户端消息 ID（对齐 OpenIM 生产标准：时间 + 发送者 + 自增序号 + CSPRNG 随机熵，输出 32 位 hex）
pub fn next_client_msg_id(send_id: &str) -> String {
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let seq = CLIENT_MSG_SEQ.fetch_add(1, Ordering::Relaxed);
    let mut rand_bytes = [0u8; 16];
    let _ = getrandom::getrandom(&mut rand_bytes);
    let input = format!("{now_ms}-{send_id}-{seq}-{rand_bytes:02x?}");
    format!("{:x}", md5::compute(input.as_bytes()))
}

impl WsClient {
    /// 使用自定义 client_msg_id 与可选离线推送配置发送消息（用于两段式 Create + Send）
    #[allow(clippy::too_many_arguments)]
    pub async fn send_raw_msg(
        &self,
        session_type: i32,
        target_id: &str,
        client_msg_id: &str,
        ct: i32,
        content: Vec<u8>,
        offline_push: Option<OfflinePushParam>,
        is_online_only: bool,
    ) -> Result<UserSendMsgResp> {
        if session_type != SESSION_TYPE_SINGLE && session_type != SESSION_TYPE_READ_GROUP {
            anyhow::bail!(
                "unsupported session_type: {session_type} (expected {SESSION_TYPE_SINGLE} or {SESSION_TYPE_READ_GROUP})"
            );
        }
        let now_ms = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64;
        let mut options = HashMap::new();
        if is_online_only || ct == content_type::TYPING {
            options.insert("history".to_string(), false);
            options.insert("persistent".to_string(), false);
            options.insert("conversationUpdate".to_string(), false);
            options.insert("unreadCount".to_string(), false);
            if ct == content_type::TYPING {
                options.insert("senderSync".to_string(), false);
                options.insert("offlinePush".to_string(), false);
            }
        }
        let msg = MsgData {
            send_id: self.user_id.clone(),
            recv_id: if session_type == SESSION_TYPE_SINGLE {
                target_id.to_string()
            } else {
                String::new()
            },
            group_id: if session_type != SESSION_TYPE_SINGLE {
                target_id.to_string()
            } else {
                String::new()
            },
            client_msg_id: client_msg_id.to_string(),
            sender_platform_id: self.platform as i32,
            session_type,
            msg_from: MSG_FROM_USER,
            content_type: ct,
            content,
            send_time: now_ms,
            create_time: now_ms,
            options,
            offline_push_info: offline_push.map(|p| OfflinePushInfo {
                title: p.title,
                desc: p.desc,
                ex: p.ex,
                i_os_push_sound: p.ios_push_sound,
                i_os_badge_count: p.ios_badge_count,
                signal_info: p.signal_info,
            }),
            ..Default::default()
        };
        let pb_bytes = self
            .send_ws_request(REQ_SEND_MSG, msg.encode_to_vec())
            .await?;
        Ok(UserSendMsgResp::decode(pb_bytes.as_slice())?)
    }

    /// 构造并发送任意类型的 MsgData（WSSendMsg）
    async fn send_msg_data<T: Serialize>(
        &self,
        session_type: i32,
        target_id: &str,
        ct: i32,
        elem: &T,
    ) -> Result<UserSendMsgResp> {
        let client_msg_id = next_client_msg_id(&self.user_id);
        let content = serde_json::to_vec(elem)?;
        self.send_raw_msg(
            session_type,
            target_id,
            &client_msg_id,
            ct,
            content,
            None,
            false,
        )
        .await
    }

    /// 发送单聊文本消息（WSSendMsg）
    pub async fn send_text_message(&self, recv_id: &str, text: &str) -> Result<UserSendMsgResp> {
        let elem = TextElem {
            content: text.to_string(),
        };
        self.send_msg_data(SESSION_TYPE_SINGLE, recv_id, content_type::TEXT, &elem)
            .await
    }

    /// 发送群聊文本消息（content_type = 101）
    pub async fn send_group_text_message(
        &self,
        group_id: &str,
        text: &str,
    ) -> Result<UserSendMsgResp> {
        let elem = TextElem {
            content: text.to_string(),
        };
        self.send_msg_data(SESSION_TYPE_READ_GROUP, group_id, content_type::TEXT, &elem)
            .await
    }

    /// 发送图片消息（content_type = 102，支持单聊和群聊）
    #[allow(clippy::too_many_arguments)]
    pub async fn send_picture_message(
        &self,
        session_type: i32,
        target_id: &str,
        url: &str,
        size: i64,
        mime: &str,
        width: i32,
        height: i32,
    ) -> Result<UserSendMsgResp> {
        let pic_info = PictureBaseInfo {
            url: url.to_string(),
            size,
            img_type: mime.to_string(),
            width,
            height,
            ..Default::default()
        };
        let elem = PictureElem {
            source_picture: Some(pic_info.clone()),
            big_picture: Some(pic_info.clone()),
            snapshot_picture: Some(pic_info),
            ..Default::default()
        };
        self.send_msg_data(session_type, target_id, content_type::PICTURE, &elem)
            .await
    }

    /// 发送语音消息（content_type = 103）
    pub async fn send_sound_message(
        &self,
        session_type: i32,
        target_id: &str,
        elem: &SoundElem,
    ) -> Result<UserSendMsgResp> {
        self.send_msg_data(session_type, target_id, content_type::SOUND, elem)
            .await
    }

    /// 发送视频消息（content_type = 104）
    pub async fn send_video_message(
        &self,
        session_type: i32,
        target_id: &str,
        elem: &VideoElem,
    ) -> Result<UserSendMsgResp> {
        self.send_msg_data(session_type, target_id, content_type::VIDEO, elem)
            .await
    }

    /// 发送文件消息（content_type = 105）
    pub async fn send_file_message(
        &self,
        session_type: i32,
        target_id: &str,
        elem: &FileElem,
    ) -> Result<UserSendMsgResp> {
        self.send_msg_data(session_type, target_id, content_type::FILE, elem)
            .await
    }

    /// 发送群聊 @ 文本消息（content_type = 106）
    pub async fn send_at_text_message(
        &self,
        group_id: &str,
        elem: &AtTextElem,
    ) -> Result<UserSendMsgResp> {
        self.send_msg_data(SESSION_TYPE_READ_GROUP, group_id, content_type::AT_TEXT, elem)
            .await
    }

    /// 发送名片消息（content_type = 108）
    pub async fn send_card_message(
        &self,
        session_type: i32,
        target_id: &str,
        elem: &CardElem,
    ) -> Result<UserSendMsgResp> {
        self.send_msg_data(session_type, target_id, content_type::CARD, elem)
            .await
    }

    /// 发送位置消息（content_type = 109）
    pub async fn send_location_message(
        &self,
        session_type: i32,
        target_id: &str,
        elem: &LocationElem,
    ) -> Result<UserSendMsgResp> {
        self.send_msg_data(session_type, target_id, content_type::LOCATION, elem)
            .await
    }

    /// 发送自定义消息（content_type = 110）
    pub async fn send_custom_message(
        &self,
        session_type: i32,
        target_id: &str,
        elem: &CustomElem,
    ) -> Result<UserSendMsgResp> {
        self.send_msg_data(session_type, target_id, content_type::CUSTOM, elem)
            .await
    }

    /// 发送正在输入提示（content_type = 113，单聊）
    pub async fn send_typing_message(
        &self,
        recv_id: &str,
        msg_tips: &str,
    ) -> Result<UserSendMsgResp> {
        let elem = TypingElem {
            msg_tips: msg_tips.to_string(),
        };
        self.send_msg_data(SESSION_TYPE_SINGLE, recv_id, content_type::TYPING, &elem)
            .await
    }

    /// 发送引用回复消息（content_type = 114）
    pub async fn send_quote_message(
        &self,
        session_type: i32,
        target_id: &str,
        elem: &QuoteElem,
    ) -> Result<UserSendMsgResp> {
        self.send_msg_data(session_type, target_id, content_type::QUOTE, elem)
            .await
    }

    /// 发送合并转发消息（content_type = 107）
    pub async fn send_merge_message(
        &self,
        session_type: i32,
        target_id: &str,
        elem: &MergeElem,
    ) -> Result<UserSendMsgResp> {
        self.send_msg_data(session_type, target_id, content_type::MERGER, elem)
            .await
    }

    /// 发送高级富文本消息（content_type = 117）
    pub async fn send_advanced_text_message(
        &self,
        session_type: i32,
        target_id: &str,
        elem: &AdvancedTextElem,
    ) -> Result<UserSendMsgResp> {
        self.send_msg_data(session_type, target_id, content_type::ADVANCED_TEXT, elem)
            .await
    }

    /// 发送 Markdown 消息（content_type = 118）
    pub async fn send_markdown_message(
        &self,
        session_type: i32,
        target_id: &str,
        content: &str,
    ) -> Result<UserSendMsgResp> {
        let elem = TextElem {
            content: content.to_string(),
        };
        self.send_msg_data(session_type, target_id, content_type::MARKDOWN_TEXT, &elem)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn next_client_msg_id_is_unique_and_hex32() {
        let mut seen = HashSet::new();
        for _ in 0..1000 {
            let id = next_client_msg_id("u1");
            assert_eq!(id.len(), 32);
            assert!(id.chars().all(|c| c.is_ascii_hexdigit()));
            assert!(seen.insert(id), "duplicate client_msg_id generated");
        }
    }
}
