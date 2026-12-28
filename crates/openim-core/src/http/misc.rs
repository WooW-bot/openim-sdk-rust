use anyhow::Result;
use serde::Deserialize;

use crate::ws::SESSION_TYPE_SINGLE;

use super::{
    IncrementalConversationsResp, OpenimHttpClient, ServerConversation, UserProfile, pb_wrapper,
};

impl OpenimHttpClient {
    /// 批量获取用户资料（/user/get_users_info）
    pub async fn get_users_info(&self, user_ids: &[String]) -> Result<Vec<UserProfile>> {
        if user_ids.is_empty() {
            return Ok(Vec::new());
        }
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

    /// 获取当前登录用户资料
    pub async fn get_self_user_info(&self, user_id: &str) -> Result<UserProfile> {
        let mut list = self.get_users_info(&[user_id.to_string()]).await?;
        list.pop()
            .ok_or_else(|| anyhow::anyhow!("user not found: {user_id}"))
    }

    /// 更新当前用户资料或全局免打扰配置（/user/update_user_info_ex）
    pub async fn set_self_info(
        &self,
        user_id: &str,
        nickname: Option<&str>,
        face_url: Option<&str>,
        ex: Option<&str>,
        global_recv_msg_opt: Option<i32>,
    ) -> Result<()> {
        if nickname.is_none()
            && face_url.is_none()
            && ex.is_none()
            && global_recv_msg_opt.is_none()
        {
            return Ok(());
        }
        let mut info = serde_json::Map::new();
        info.insert("userID".into(), serde_json::json!(user_id));
        if let Some(v) = nickname {
            info.insert("nickname".into(), pb_wrapper(v));
        }
        if let Some(v) = face_url {
            info.insert("faceURL".into(), pb_wrapper(v));
        }
        if let Some(v) = ex {
            info.insert("ex".into(), pb_wrapper(v));
        }
        if let Some(v) = global_recv_msg_opt {
            info.insert("globalRecvMsgOpt".into(), pb_wrapper(v));
        }
        let body = serde_json::json!({
            "userInfo": serde_json::Value::Object(info),
        });
        self.post_empty("/user/update_user_info_ex", &body).await
    }

    /// 获取用户客户端配置（/user/get_user_client_config）
    pub async fn get_user_client_config(
        &self,
        user_id: &str,
    ) -> Result<std::collections::HashMap<String, String>> {
        #[derive(Deserialize)]
        struct Resp {
            #[serde(default)]
            configs: Option<std::collections::HashMap<String, String>>,
        }

        let res: Resp = self
            .post(
                "/user/get_user_client_config",
                &serde_json::json!({ "userID": user_id }),
            )
            .await?;
        Ok(res.configs.unwrap_or_default())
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

    /// 删除服务端指定会话中的消息（/msg/delete_msgs，仅对当前用户生效）
    pub async fn delete_msgs(
        &self,
        user_id: &str,
        conversation_id: &str,
        seqs: &[i64],
    ) -> Result<()> {
        if seqs.is_empty() {
            return Ok(());
        }
        let body = serde_json::json!({
            "conversationID": conversation_id,
            "seqs": seqs,
            "userID": user_id,
        });
        self.post_empty("/msg/delete_msgs", &body).await
    }

    /// 标记会话消息已读（/msg/mark_conversation_as_read）
    pub async fn mark_conversation_as_read(
        &self,
        user_id: &str,
        conversation_id: &str,
        has_read_seq: i64,
        seqs: &[i64],
    ) -> Result<()> {
        let body = serde_json::json!({
            "userID": user_id,
            "conversationID": conversation_id,
            "hasReadSeq": has_read_seq,
            "seqs": seqs,
        });
        self.post_empty("/msg/mark_conversation_as_read", &body)
            .await
    }

    /// 清空服务端指定会话消息（/msg/clear_conversation_msg）
    pub async fn clear_conversation_msg(&self, user_id: &str, conversation_id: &str) -> Result<()> {
        let body = serde_json::json!({
            "userID": user_id,
            "conversationIDs": [conversation_id],
        });
        self.post_empty("/msg/clear_conversation_msg", &body).await
    }

    /// 批量拉取会话的 maxSeq 与 hasReadSeq（/msg/get_conversations_has_read_and_max_seq）
    pub async fn get_conversations_has_read_and_max_seq(
        &self,
        user_id: &str,
        conversation_ids: &[String],
    ) -> Result<std::collections::HashMap<String, ConvSeqSummary>> {
        #[derive(serde::Deserialize)]
        struct Resp {
            #[serde(default)]
            seqs: Option<std::collections::HashMap<String, ConvSeqSummary>>,
        }
        let body = serde_json::json!({
            "userID": user_id,
            "conversationIDs": conversation_ids,
            "returnPinned": false,
        });
        let resp: Resp = self
            .post("/msg/get_conversations_has_read_and_max_seq", &body)
            .await?;
        Ok(resp.seqs.unwrap_or_default())
    }

    /// 从 conversation_id 推导单聊 peer userID 或群聊 groupID（兼容 userID 含下划线）
    fn extract_conv_targets(
        self_user_id: &str,
        conversation_id: &str,
        conversation_type: i32,
    ) -> (String, String) {
        if conversation_type == SESSION_TYPE_SINGLE {
            if let Some(rest) = conversation_id.strip_prefix("si_") {
                let prefix = format!("{self_user_id}_");
                let suffix = format!("_{self_user_id}");
                if let Some(peer) = rest.strip_prefix(&prefix) {
                    return (peer.to_string(), String::new());
                }
                if let Some(peer) = rest.strip_suffix(&suffix) {
                    return (peer.to_string(), String::new());
                }
            }
            (String::new(), String::new())
        } else {
            let gid = conversation_id
                .strip_prefix("sg_")
                .or_else(|| conversation_id.strip_prefix("g_"))
                .unwrap_or("")
                .to_string();
            (String::new(), gid)
        }
    }

    /// 更新服务端会话属性（置顶 / 免打扰）
    async fn set_conversations(
        &self,
        user_id: &str,
        conversation_id: &str,
        conversation_type: i32,
        mut conversation: serde_json::Map<String, serde_json::Value>,
    ) -> Result<()> {
        let (peer_user_id, group_id) =
            Self::extract_conv_targets(user_id, conversation_id, conversation_type);
        conversation.insert("conversationID".into(), serde_json::json!(conversation_id));
        conversation.insert(
            "conversationType".into(),
            serde_json::json!(conversation_type),
        );
        if !peer_user_id.is_empty() {
            conversation.insert("userID".into(), serde_json::json!(peer_user_id));
        }
        if !group_id.is_empty() {
            conversation.insert("groupID".into(), serde_json::json!(group_id));
        }
        let body = serde_json::json!({
            "userIDs": [user_id],
            "conversation": serde_json::Value::Object(conversation),
        });
        self.post_empty("/conversation/set_conversations", &body)
            .await
    }

    /// 设置会话置顶（/conversation/set_conversations）
    pub async fn set_conversation_pinned(
        &self,
        user_id: &str,
        conversation_id: &str,
        conversation_type: i32,
        is_pinned: bool,
    ) -> Result<()> {
        let mut conv = serde_json::Map::new();
        conv.insert("isPinned".into(), pb_wrapper(is_pinned));
        self.set_conversations(user_id, conversation_id, conversation_type, conv)
            .await
    }

    /// 设置会话免打扰（/conversation/set_conversations）
    pub async fn set_conversation_recv_msg_opt(
        &self,
        user_id: &str,
        conversation_id: &str,
        conversation_type: i32,
        recv_msg_opt: i32,
    ) -> Result<()> {
        let mut conv = serde_json::Map::new();
        conv.insert("recvMsgOpt".into(), pb_wrapper(recv_msg_opt));
        self.set_conversations(user_id, conversation_id, conversation_type, conv)
            .await
    }

    /// 获取服务端全部会话配置（/conversation/get_all_conversations）
    pub async fn get_all_conversations(
        &self,
        owner_user_id: &str,
    ) -> Result<Vec<ServerConversation>> {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Resp {
            #[serde(default)]
            conversations: Option<Vec<ServerConversation>>,
        }

        let res: Resp = self
            .post(
                "/conversation/get_all_conversations",
                &serde_json::json!({ "ownerUserID": owner_user_id }),
            )
            .await?;
        Ok(res.conversations.unwrap_or_default())
    }

    /// 增量同步服务端会话配置（/conversation/get_incremental_conversations）
    pub async fn get_incremental_conversations(
        &self,
        user_id: &str,
        version_id: &str,
        version: u64,
    ) -> Result<IncrementalConversationsResp> {
        let body = serde_json::json!({
            "userID": user_id,
            "versionID": version_id,
            "version": version,
        });
        self.post("/conversation/get_incremental_conversations", &body)
            .await
    }

    /// 设置会话阅后即焚状态与时长（/conversation/set_conversations）
    pub async fn set_conversation_private_chat(
        &self,
        user_id: &str,
        conversation_id: &str,
        conversation_type: i32,
        is_private: bool,
        burn_duration: i32,
    ) -> Result<()> {
        let mut conv = serde_json::Map::new();
        conv.insert("isPrivateChat".into(), pb_wrapper(is_private));
        conv.insert("burnDuration".into(), pb_wrapper(burn_duration));
        self.set_conversations(user_id, conversation_id, conversation_type, conv)
            .await
    }

    /// 上报离线推送 Token（/third/fcm_update_token）
    pub async fn update_fcm_token(
        &self,
        platform_id: i32,
        fcm_token: &str,
        account: &str,
        expire_time: i64,
    ) -> Result<()> {
        let body = serde_json::json!({
            "platformID": platform_id,
            "fcmToken": fcm_token,
            "account": account,
            "expireTime": expire_time,
        });
        self.post_empty("/third/fcm_update_token", &body).await
    }
}

/// 服务端会话已读与最大 seq 摘要
#[derive(Debug, Clone, Default, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConvSeqSummary {
    #[serde(default)]
    pub max_seq: i64,
    #[serde(default)]
    pub has_read_seq: i64,
    #[serde(default)]
    pub max_seq_time: i64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extract_conv_targets_handles_underscores_in_user_ids() {
        let (peer, gid) = OpenimHttpClient::extract_conv_targets("u_1", "si_u_1_u_2", 1);
        assert_eq!(peer, "u_2");
        assert!(gid.is_empty());

        let (peer2, gid2) = OpenimHttpClient::extract_conv_targets("u_2", "si_u_1_u_2", 1);
        assert_eq!(peer2, "u_1");
        assert!(gid2.is_empty());

        let (peer3, gid3) = OpenimHttpClient::extract_conv_targets("u_1", "sg_g_123", 3);
        assert!(peer3.is_empty());
        assert_eq!(gid3, "g_123");
    }
}
