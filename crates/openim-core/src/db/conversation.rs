use anyhow::Result;
use rusqlite::{OptionalExtension, params};

use crate::message::group_at_type;

use super::message::escape_like_pattern;
use super::{LocalDb, StoredConversation};

fn row_to_stored_conversation(row: &rusqlite::Row<'_>) -> rusqlite::Result<StoredConversation> {
    Ok(StoredConversation {
        conversation_id: row.get(0)?,
        conversation_type: row.get(1)?,
        peer_id: row.get(2)?,
        latest_msg: row.get(3)?,
        latest_msg_content_type: row.get(4)?,
        latest_msg_send_time: row.get(5)?,
        unread_count: row.get(6)?,
        is_pinned: row.get::<_, i64>(7)? != 0,
        recv_msg_opt: row.get(8)?,
        draft_text: row.get(9)?,
        draft_text_time: row.get(10)?,
        is_private_chat: row.get::<_, i64>(11)? != 0,
        burn_duration: row.get(12)?,
        group_at_type: row.get(13)?,
    })
}

impl LocalDb {
    pub fn upsert_conversation(&self, conv: &StoredConversation, unread_delta: i64) -> Result<()> {
        let conn = self.lock_conn()?;
        conn.execute(
            "INSERT INTO local_conversations
             (conversation_id, conversation_type, peer_id, latest_msg, latest_msg_content_type, latest_msg_send_time, unread_count, group_at_type)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(conversation_id) DO UPDATE SET
               latest_msg = CASE
                 WHEN excluded.latest_msg_send_time >= local_conversations.latest_msg_send_time
                 THEN excluded.latest_msg ELSE local_conversations.latest_msg END,
               latest_msg_content_type = CASE
                 WHEN excluded.latest_msg_send_time >= local_conversations.latest_msg_send_time
                 THEN excluded.latest_msg_content_type ELSE local_conversations.latest_msg_content_type END,
               latest_msg_send_time = MAX(local_conversations.latest_msg_send_time, excluded.latest_msg_send_time),
               unread_count = local_conversations.unread_count + excluded.unread_count,
               group_at_type = CASE
                 WHEN excluded.group_at_type = ?9 THEN local_conversations.group_at_type
                 WHEN local_conversations.group_at_type = ?12 OR excluded.group_at_type = ?12 THEN ?12
                 WHEN (local_conversations.group_at_type = ?10 AND excluded.group_at_type = ?11)
                   OR (local_conversations.group_at_type = ?11 AND excluded.group_at_type = ?10) THEN ?12
                 ELSE excluded.group_at_type END,
               is_hidden = 0",
            params![
                conv.conversation_id,
                conv.conversation_type,
                conv.peer_id,
                conv.latest_msg,
                conv.latest_msg_content_type,
                conv.latest_msg_send_time,
                unread_delta,
                conv.group_at_type,
                group_at_type::AT_NORMAL,
                group_at_type::AT_ME,
                group_at_type::AT_ALL,
                group_at_type::AT_ALL_AT_ME,
            ],
        )?;
        Ok(())
    }

    /// 按置顶优先、最新消息时间倒序查询本地会话列表
    pub fn list_conversations(&self) -> Result<Vec<StoredConversation>> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT conversation_id, conversation_type, peer_id, latest_msg,
                    latest_msg_content_type, latest_msg_send_time, unread_count,
                    is_pinned, recv_msg_opt, draft_text, draft_text_time,
                    is_private_chat, burn_duration, group_at_type
             FROM local_conversations
             WHERE is_hidden = 0
             ORDER BY is_pinned DESC, latest_msg_send_time DESC",
        )?;
        let rows = stmt.query_map([], row_to_stored_conversation)?;
        let mut list = Vec::new();
        for item in rows {
            list.push(item?);
        }
        Ok(list)
    }

    /// 清零指定会话的未读数
    pub fn clear_unread(&self, conversation_id: &str) -> Result<()> {
        let conn = self.lock_conn()?;
        conn.execute(
            "UPDATE local_conversations SET unread_count = 0 WHERE conversation_id = ?1",
            params![conversation_id],
        )?;
        Ok(())
    }

    /// 以服务端 maxSeq - hasReadSeq 为准覆写指定会话未读数
    pub fn set_unread_count(&self, conversation_id: &str, unread_count: i64) -> Result<()> {
        let conn = self.lock_conn()?;
        conn.execute(
            "UPDATE local_conversations SET unread_count = ?1 WHERE conversation_id = ?2 AND unread_count != ?1",
            params![unread_count.max(0), conversation_id],
        )?;
        Ok(())
    }

    /// 读取某会话本地已同步到的最大 seq（不存在则返回 0）
    pub fn get_conv_seq(&self, conversation_id: &str) -> Result<i64> {
        let conn = self.lock_conn()?;
        let seq: Option<i64> = conn
            .query_row(
                "SELECT max_seq FROM local_conv_seqs WHERE conversation_id = ?1",
                params![conversation_id],
                |row| row.get(0),
            )
            .optional()?;
        Ok(seq.unwrap_or(0))
    }

    /// 更新某会话本地已同步的最大 seq
    pub fn upsert_conv_seq(&self, conversation_id: &str, max_seq: i64) -> Result<()> {
        let conn = self.lock_conn()?;
        conn.execute(
            "INSERT INTO local_conv_seqs (conversation_id, max_seq)
             VALUES (?1, ?2)
             ON CONFLICT(conversation_id) DO UPDATE SET max_seq = excluded.max_seq",
            params![conversation_id, max_seq],
        )?;
        Ok(())
    }

    /// 读取单聊对方已读到的最大 seq（用于处理回执先于消息落库的乱序场景）
    pub fn get_peer_read_seq(&self, conversation_id: &str) -> Result<i64> {
        self.get_conv_seq(&format!("peer_read:{conversation_id}"))
    }

    /// 单调递增记录单聊对方已读到的最大 seq
    pub fn upsert_peer_read_seq(&self, conversation_id: &str, has_read_seq: i64) -> Result<()> {
        if has_read_seq <= 0 {
            return Ok(());
        }
        let key = format!("peer_read:{conversation_id}");
        let prev = self.get_conv_seq(&key).unwrap_or(0);
        if has_read_seq > prev {
            self.upsert_conv_seq(&key, has_read_seq)?;
        }
        Ok(())
    }


    pub fn set_conversation_pinned(&self, conversation_id: &str, is_pinned: bool) -> Result<()> {
        let conn = self.lock_conn()?;
        conn.execute(
            "UPDATE local_conversations SET is_pinned = ?2 WHERE conversation_id = ?1",
            params![conversation_id, if is_pinned { 1 } else { 0 }],
        )?;
        Ok(())
    }

    /// 设置本地会话免打扰选项（0=正常, 1=接收不提醒, 2=屏蔽）
    pub fn set_conversation_recv_msg_opt(
        &self,
        conversation_id: &str,
        recv_msg_opt: i32,
    ) -> Result<()> {
        let conn = self.lock_conn()?;
        conn.execute(
            "UPDATE local_conversations SET recv_msg_opt = ?2 WHERE conversation_id = ?1",
            params![conversation_id, recv_msg_opt],
        )?;
        Ok(())
    }

    /// 设置会话草稿文本（draft_text 为空时清空草稿）
    pub fn set_conversation_draft(&self, conversation_id: &str, draft_text: &str) -> Result<()> {
        let now_ms = if draft_text.is_empty() {
            0
        } else {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .unwrap_or(0)
        };
        let conn = self.lock_conn()?;
        conn.execute(
            "UPDATE local_conversations SET draft_text = ?2, draft_text_time = ?3 WHERE conversation_id = ?1",
            params![conversation_id, draft_text, now_ms],
        )?;
        Ok(())
    }


    pub fn hide_conversation(&self, conversation_id: &str) -> Result<()> {
        let conn = self.lock_conn()?;
        conn.execute(
            "UPDATE local_conversations SET is_hidden = 1, unread_count = 0 WHERE conversation_id = ?1",
            params![conversation_id],
        )?;
        Ok(())
    }

    /// 彻底删除本地会话及其消息（事务原子执行）
    pub fn delete_conversation(&self, conversation_id: &str) -> Result<()> {
        let mut conn = self.lock_conn()?;
        let tx = conn.transaction()?;
        tx.execute(
            "DELETE FROM local_conversations WHERE conversation_id = ?1",
            params![conversation_id],
        )?;
        tx.execute(
            "DELETE FROM local_messages WHERE conversation_id = ?1",
            params![conversation_id],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// 设置阅后即焚状态与焚毁时长（秒）
    pub fn set_conversation_private_chat(
        &self,
        conversation_id: &str,
        is_private: bool,
        burn_duration: i32,
    ) -> Result<()> {
        let conn = self.lock_conn()?;
        conn.execute(
            "UPDATE local_conversations SET is_private_chat = ?2, burn_duration = ?3 WHERE conversation_id = ?1",
            params![conversation_id, if is_private { 1 } else { 0 }, burn_duration],
        )?;
        Ok(())
    }

    /// 获取本地所有可见会话的总未读数
    pub fn get_total_unread_msg_count(&self) -> Result<i64> {
        let conn = self.lock_conn()?;
        let total: i64 = conn.query_row(
            "SELECT COALESCE(SUM(unread_count), 0) FROM local_conversations WHERE is_hidden = 0 AND recv_msg_opt = 0",
            [],
            |r| r.get(0),
        )?;
        Ok(total)
    }

    /// 同步服务端会话属性到本地（不存在时插入空摘要会话）
    #[allow(clippy::too_many_arguments)]
    pub fn sync_conversation_settings(
        &self,
        conversation_id: &str,
        conversation_type: i32,
        peer_id: &str,
        is_pinned: bool,
        recv_msg_opt: i32,
        is_private_chat: bool,
        burn_duration: i32,
    ) -> Result<()> {
        let conn = self.lock_conn()?;
        conn.execute(
            "INSERT INTO local_conversations
             (conversation_id, conversation_type, peer_id, latest_msg, latest_msg_content_type,
              latest_msg_send_time, unread_count, is_pinned, recv_msg_opt, is_private_chat, burn_duration)
             VALUES (?1, ?2, ?3, '', 0, 0, 0, ?4, ?5, ?6, ?7)
             ON CONFLICT(conversation_id) DO UPDATE SET
               is_pinned = excluded.is_pinned,
               recv_msg_opt = excluded.recv_msg_opt,
               is_private_chat = excluded.is_private_chat,
               burn_duration = excluded.burn_duration",
            params![
                conversation_id,
                conversation_type,
                peer_id,
                if is_pinned { 1 } else { 0 },
                recv_msg_opt,
                if is_private_chat { 1 } else { 0 },
                burn_duration,
            ],
        )?;
        Ok(())
    }

    /// 分页查询本地会话列表
    pub fn list_conversations_split(
        &self,
        offset: i64,
        count: i64,
    ) -> Result<Vec<StoredConversation>> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT conversation_id, conversation_type, peer_id, latest_msg,
                    latest_msg_content_type, latest_msg_send_time, unread_count,
                    is_pinned, recv_msg_opt, draft_text, draft_text_time,
                    is_private_chat, burn_duration, group_at_type
             FROM local_conversations
             WHERE is_hidden = 0
             ORDER BY is_pinned DESC, latest_msg_send_time DESC
             LIMIT ?1 OFFSET ?2",
        )?;
        let rows = stmt.query_map(
            params![count.max(0), offset.max(0)],
            row_to_stored_conversation,
        )?;
        let mut list = Vec::new();
        for item in rows {
            list.push(item?);
        }
        Ok(list)
    }

    /// 获取或创建单个本地会话
    pub fn get_one_conversation(
        &self,
        conversation_id: &str,
        conversation_type: i32,
        peer_id: &str,
    ) -> Result<StoredConversation> {
        {
            let conn = self.lock_conn()?;
            conn.execute(
                "INSERT OR IGNORE INTO local_conversations
                 (conversation_id, conversation_type, peer_id, latest_msg, latest_msg_content_type, latest_msg_send_time)
                 VALUES (?1, ?2, ?3, '', 0, 0)",
                params![conversation_id, conversation_type, peer_id],
            )?;
        }
        let list = self.get_multiple_conversation(&[conversation_id.to_string()])?;
        list.into_iter()
            .next()
            .ok_or_else(|| anyhow::anyhow!("conversation not found: {conversation_id}"))
    }

    /// 按 conversationIDs 批量获取本地会话
    pub fn get_multiple_conversation(
        &self,
        conversation_ids: &[String],
    ) -> Result<Vec<StoredConversation>> {
        if conversation_ids.is_empty() {
            return Ok(Vec::new());
        }
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT conversation_id, conversation_type, peer_id, latest_msg,
                    latest_msg_content_type, latest_msg_send_time, unread_count,
                    is_pinned, recv_msg_opt, draft_text, draft_text_time,
                    is_private_chat, burn_duration, group_at_type
             FROM local_conversations
             WHERE conversation_id = ?1",
        )?;
        let mut list = Vec::new();
        for cid in conversation_ids {
            let item = stmt
                .query_row(params![cid], row_to_stored_conversation)
                .optional()?;
            if let Some(c) = item {
                list.push(c);
            }
        }
        Ok(list)
    }

    /// 批量查询会话免打扰状态
    pub fn get_conversation_recv_msg_opt(
        &self,
        conversation_ids: &[String],
    ) -> Result<Vec<(String, i32)>> {
        let convs = self.get_multiple_conversation(conversation_ids)?;
        Ok(convs
            .into_iter()
            .map(|c| (c.conversation_id, c.recv_msg_opt))
            .collect())
    }

    /// 按关键词搜索本地会话（匹配 peer_id 或最新消息内容，自动转义 LIKE 通配符）
    pub fn search_conversations(&self, keyword: &str) -> Result<Vec<StoredConversation>> {
        let conn = self.lock_conn()?;
        let pattern = escape_like_pattern(keyword);
        let mut stmt = conn.prepare(
            "SELECT conversation_id, conversation_type, peer_id, latest_msg,
                    latest_msg_content_type, latest_msg_send_time, unread_count,
                    is_pinned, recv_msg_opt, draft_text, draft_text_time,
                    is_private_chat, burn_duration, group_at_type
             FROM local_conversations
             WHERE is_hidden = 0 AND (peer_id LIKE ?1 ESCAPE '\\' OR latest_msg LIKE ?1 ESCAPE '\\')
             ORDER BY is_pinned DESC, latest_msg_send_time DESC",
        )?;
        let rows = stmt.query_map(params![pattern], row_to_stored_conversation)?;
        let mut list = Vec::new();
        for item in rows {
            list.push(item?);
        }
        Ok(list)
    }

    /// 批量删除本地会话（事务原子执行）
    pub fn delete_conversations(&self, conversation_ids: &[String]) -> Result<()> {
        if conversation_ids.is_empty() {
            return Ok(());
        }
        let mut conn = self.lock_conn()?;
        let tx = conn.transaction()?;
        {
            let mut stmt =
                tx.prepare("DELETE FROM local_conversations WHERE conversation_id = ?1")?;
            for cid in conversation_ids {
                stmt.execute(params![cid])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// 清空本地全部会话及消息（事务原子执行）
    pub fn delete_all_conversations(&self) -> Result<()> {
        let mut conn = self.lock_conn()?;
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM local_conversations", [])?;
        tx.execute("DELETE FROM local_messages", [])?;
        tx.commit()?;
        Ok(())
    }

    /// 重置群会话 @ 提醒状态
    pub fn reset_conversation_group_at_type(&self, conversation_id: &str) -> Result<()> {
        let conn = self.lock_conn()?;
        conn.execute(
            "UPDATE local_conversations SET group_at_type = 0 WHERE conversation_id = ?1",
            params![conversation_id],
        )?;
        Ok(())
    }

    /// 撤回消息后根据当前未读范围内剩余的未撤回 @ 消息重算 `group_at_type`
    pub fn recalc_conversation_group_at_type(
        &self,
        conversation_id: &str,
        self_user_id: &str,
    ) -> Result<i32> {
        let conn = self.lock_conn()?;
        let unread_count: i64 = conn
            .query_row(
                "SELECT unread_count FROM local_conversations WHERE conversation_id = ?1",
                params![conversation_id],
                |row| row.get(0),
            )
            .optional()?
            .unwrap_or(0);

        let next_at_type = if unread_count <= 0 || !conversation_id.starts_with("sg_") {
            group_at_type::AT_NORMAL
        } else {
            let mut stmt = conn.prepare(
                "SELECT send_id, content_type, content FROM local_messages
                 WHERE conversation_id = ?1
                   AND (content_type < ?3 OR content_type = ?4)
                 ORDER BY seq DESC LIMIT ?2",
            )?;
            let rows = stmt.query_map(
                params![
                    conversation_id,
                    unread_count,
                    crate::ws::constants::CONTENT_TYPE_NOTIFICATION_MIN,
                    crate::message::content_type::REVOKE_NOTIFICATION,
                ],
                |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i32>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })?;

            let mut has_at_me = false;
            let mut has_at_all = false;
            for item in rows {
                let (send_id, ct, content) = item?;
                if send_id == self_user_id || ct != crate::message::content_type::AT_TEXT {
                    continue;
                }
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(&content)
                    && let Some(arr) = v.get("atUserList").and_then(|a| a.as_array())
                {
                    for uid in arr.iter().filter_map(|x| x.as_str()) {
                        if uid == self_user_id {
                            has_at_me = true;
                        } else if uid.eq_ignore_ascii_case(group_at_type::AT_ALL_TAG) {
                            has_at_all = true;
                        }
                    }
                }
            }
            match (has_at_me, has_at_all) {
                (true, true) => group_at_type::AT_ALL_AT_ME,
                (true, false) => group_at_type::AT_ME,
                (false, true) => group_at_type::AT_ALL,
                (false, false) => group_at_type::AT_NORMAL,
            }
        };

        conn.execute(
            "UPDATE local_conversations SET group_at_type = ?2 WHERE conversation_id = ?1",
            params![conversation_id, next_at_type],
        )?;
        Ok(next_at_type)
    }
}
