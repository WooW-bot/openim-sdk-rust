use anyhow::Result;
use openim_protocol::openim::sdkws::MsgData;
use rusqlite::types::Value as SqlValue;
use rusqlite::{OptionalExtension, params, params_from_iter};

use crate::message::content_type;

use super::{LocalDb, StoredMessage, row_to_stored_message};

pub(super) fn escape_like_pattern(keyword: &str) -> String {
    let mut escaped = String::with_capacity(keyword.len() + 2);
    escaped.push('%');
    for ch in keyword.chars() {
        if matches!(ch, '\\' | '%' | '_') {
            escaped.push('\\');
        }
        escaped.push(ch);
    }
    escaped.push('%');
    escaped
}

impl LocalDb {
    pub fn save_messages(&self, conversation_id: &str, msgs: &[MsgData]) -> Result<()> {
        if msgs.is_empty() {
            return Ok(());
        }
        let mut conn = self.lock_conn()?;
        let tx = conn.transaction()?;
        {
            let mut stmt = tx.prepare(
                "INSERT OR IGNORE INTO local_messages
                 (conversation_id, seq, server_msg_id, client_msg_id, send_id, recv_id, content_type, content, send_time)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)",
            )?;
            for m in msgs {
                let content_str = String::from_utf8_lossy(&m.content);
                stmt.execute(params![
                    conversation_id,
                    m.seq,
                    m.server_msg_id,
                    m.client_msg_id,
                    m.send_id,
                    m.recv_id,
                    m.content_type,
                    content_str.as_ref(),
                    m.send_time,
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// 查询某会话本地最近的 limit 条消息（按 send_time 倒序，兼容本地负 seq 通话记录）
    pub fn list_messages(&self, conversation_id: &str, limit: i64) -> Result<Vec<StoredMessage>> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT conversation_id, seq, server_msg_id, client_msg_id, send_id, content_type, content, send_time, status, local_ex
             FROM local_messages
             WHERE conversation_id = ?1
             ORDER BY send_time DESC, seq DESC
             LIMIT ?2",
        )?;
        let rows = stmt.query_map(
            params![conversation_id, limit.max(0)],
            row_to_stored_message,
        )?;
        let mut list = Vec::new();
        for item in rows {
            list.push(item?);
        }
        Ok(list)
    }

    /// 查询某会话指定 seq 的单条消息
    pub fn get_message_by_seq(
        &self,
        conversation_id: &str,
        seq: i64,
    ) -> Result<Option<StoredMessage>> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT conversation_id, seq, server_msg_id, client_msg_id, send_id, content_type, content, send_time, status, local_ex
             FROM local_messages
             WHERE conversation_id = ?1 AND seq = ?2
             LIMIT 1",
        )?;
        let mut rows = stmt.query_map(params![conversation_id, seq], row_to_stored_message)?;
        match rows.next() {
            Some(row) => Ok(Some(row?)),
            None => Ok(None),
        }
    }

    /// 分页查询历史消息（start_seq == 0 时从最新消息开始；否则按锚点时间与 seq 向前分页）
    pub fn list_messages_before(
        &self,
        conversation_id: &str,
        start_seq: i64,
        limit: i64,
    ) -> Result<Vec<StoredMessage>> {
        if start_seq == 0 {
            return self.list_messages(conversation_id, limit);
        }
        let conn = self.lock_conn()?;
        let anchor_time: Option<i64> = conn
            .query_row(
                "SELECT send_time FROM local_messages WHERE conversation_id = ?1 AND seq = ?2 LIMIT 1",
                params![conversation_id, start_seq],
                |r| r.get(0),
            )
            .optional()?;
        let mut list = Vec::new();
        if let Some(t) = anchor_time {
            let mut stmt = conn.prepare(
                "SELECT conversation_id, seq, server_msg_id, client_msg_id, send_id, content_type, content, send_time, status, local_ex
                 FROM local_messages
                 WHERE conversation_id = ?1 AND (send_time < ?2 OR (send_time = ?2 AND seq < ?3))
                 ORDER BY send_time DESC, seq DESC
                 LIMIT ?4",
            )?;
            let rows = stmt.query_map(
                params![conversation_id, t, start_seq, limit.max(0)],
                row_to_stored_message,
            )?;
            for item in rows {
                list.push(item?);
            }
        } else {
            let mut stmt = conn.prepare(
                "SELECT conversation_id, seq, server_msg_id, client_msg_id, send_id, content_type, content, send_time, status, local_ex
                 FROM local_messages
                 WHERE conversation_id = ?1 AND seq >= 0 AND seq < ?2
                 ORDER BY send_time DESC, seq DESC
                 LIMIT ?3",
            )?;
            let rows = stmt.query_map(
                params![conversation_id, start_seq, limit.max(0)],
                row_to_stored_message,
            )?;
            for item in rows {
                list.push(item?);
            }
        }
        Ok(list)
    }

    /// 标记指定会话的消息为本地已读（写入 local_ex.isRead = true），返回受影响的 client_msg_id 列表
    pub fn mark_messages_read_local(
        &self,
        conversation_id: &str,
        send_id_filter: Option<&str>,
        has_read_seq: i64,
        seqs: &[i64],
    ) -> Result<Vec<String>> {
        self.mark_messages_read_local_filtered(
            conversation_id,
            send_id_filter,
            None,
            has_read_seq,
            seqs,
        )
    }

    /// 标记指定会话中对方发来的消息（`send_id != self_user_id`）为本地已读，避免把自己发的未读消息误标为已读
    pub fn mark_incoming_messages_read_local(
        &self,
        conversation_id: &str,
        self_user_id: &str,
        has_read_seq: i64,
        seqs: &[i64],
    ) -> Result<Vec<String>> {
        self.mark_messages_read_local_filtered(
            conversation_id,
            None,
            Some(self_user_id),
            has_read_seq,
            seqs,
        )
    }

    fn mark_messages_read_local_filtered(
        &self,
        conversation_id: &str,
        include_send_id: Option<&str>,
        exclude_send_id: Option<&str>,
        has_read_seq: i64,
        seqs: &[i64],
    ) -> Result<Vec<String>> {
        if has_read_seq <= 0 && seqs.is_empty() {
            return Ok(Vec::new());
        }
        let mut conn = self.lock_conn()?;
        let tx = conn.transaction()?;

        // Check if this single chat has burn-after-reading enabled so both
        // sender (on receipt of ct=2200) and receiver start the countdown
        // immediately in SQLite even when not inside the chat page.
        let burn_duration_sec: Option<i64> = if conversation_id.starts_with("si_") {
            tx.query_row(
                "SELECT is_private_chat, burn_duration FROM local_conversations WHERE conversation_id = ?1",
                params![conversation_id],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?)),
            )
            .optional()?
            .and_then(|(is_private, dur)| {
                if is_private != 0 {
                    Some(if dur > 0 { dur } else { 30 })
                } else {
                    None
                }
            })
        } else {
            None
        };
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);

        // Load burn-after-reading toggle timeline (seq, is_private, duration_sec)
        // for any single chat so:
        // 1) unread messages sent BEFORE burn mode was enabled do not burn;
        // 2) messages sent WHILE burn mode was enabled still burn even if toggled off before being read.
        let burn_events: Vec<(i64, bool, Option<i64>)> = if conversation_id.starts_with("si_") {
            let mut ev_stmt = tx.prepare(
                "SELECT seq, content FROM local_messages
                 WHERE conversation_id = ?1 AND content_type = ?2
                 ORDER BY seq ASC",
            )?;
            let rows = ev_stmt.query_map(
                params![conversation_id, crate::message::content_type::BURN_AFTER_READING],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)),
            )?;
            let mut events = Vec::new();
            for row in rows {
                let (ev_seq, content) = row?;
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(&content) {
                    let detail_val = v
                        .get("detail")
                        .and_then(|d| d.as_str())
                        .and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok())
                        .unwrap_or(v);
                    if let Some(is_priv) = detail_val.get("isPrivate").and_then(|b| b.as_bool()) {
                        let dur = detail_val
                            .get("burnDuration")
                            .and_then(|d| d.as_i64())
                            .filter(|&d| d > 0);
                        events.push((ev_seq, is_priv, dur));
                    }
                }
            }
            events
        } else {
            Vec::new()
        };

        let burn_duration_for_seq = |msg_seq: i64| -> Option<i64> {
            if burn_events.is_empty() {
                return burn_duration_sec;
            }
            let mut active = false;
            let mut dur = burn_duration_sec.unwrap_or(30);
            for &(ev_seq, is_priv, ev_dur) in &burn_events {
                if ev_seq > msg_seq {
                    break;
                }
                active = is_priv;
                if let Some(d) = ev_dur {
                    dur = d;
                }
            }
            if active { Some(dur) } else { None }
        };

        let mut to_update: Vec<(i64, String, String)> = Vec::new();
        {
            let mut stmt = tx.prepare(
                "SELECT seq, client_msg_id, send_id, content_type, local_ex FROM local_messages WHERE conversation_id = ?1",
            )?;
            let rows = stmt.query_map(params![conversation_id], |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, i32>(3)?,
                    r.get::<_, String>(4)?,
                ))
            })?;

            for row in rows {
                let (seq, client_msg_id, send_id, content_type, local_ex) = row?;
                if let Some(uid) = include_send_id
                    && send_id != uid
                {
                    continue;
                }
                if let Some(uid) = exclude_send_id
                    && send_id == uid
                {
                    continue;
                }
                let matched = (has_read_seq > 0 && seq <= has_read_seq) || seqs.contains(&seq);
                if !matched {
                    continue;
                }
                let mut map =
                    serde_json::from_str::<serde_json::Map<String, serde_json::Value>>(&local_ex)
                        .unwrap_or_default();
                if map.get("isRead").and_then(|v| v.as_bool()) == Some(true) {
                    continue;
                }
                map.insert("isRead".to_string(), serde_json::Value::Bool(true));
                if content_type < crate::message::content_type::NOTIFICATION_BEGIN
                    && !map.contains_key("burnDeadlineMs")
                    && let Some(dur_sec) = burn_duration_for_seq(seq)
                {
                    map.insert(
                        "burnDeadlineMs".to_string(),
                        serde_json::Value::Number((now_ms + dur_sec * 1000).into()),
                    );
                }
                let new_local_ex = serde_json::Value::Object(map).to_string();
                to_update.push((seq, client_msg_id, new_local_ex));
            }
        }

        let mut updated_ids = Vec::with_capacity(to_update.len());
        {
            let mut update_stmt = tx.prepare(
                "UPDATE local_messages SET local_ex = ?3 WHERE conversation_id = ?1 AND seq = ?2",
            )?;
            for (seq, client_msg_id, new_local_ex) in to_update {
                update_stmt.execute(params![conversation_id, seq, new_local_ex])?;
                updated_ids.push(client_msg_id);
            }
        }
        tx.commit()?;
        Ok(updated_ids)
    }

    /// 批量删除本地指定会话的消息（支持单条与批量；同时覆盖 seq != 0 的已落库/本地记录消息与 seq == 0 的发送中/失败消息），
    /// 按 500 条分片执行以规避 SQLite 999 变量上限，并原子重算一次会话最新摘要。
    pub fn delete_messages(
        &self,
        conversation_id: &str,
        seqs: &[i64],
        client_msg_ids: &[String],
    ) -> Result<()> {
        const DELETE_CHUNK_SIZE: usize = 500;

        let nonzero_seqs: Vec<i64> = seqs.iter().copied().filter(|&s| s != 0).collect();
        let non_empty_ids: Vec<&str> = client_msg_ids
            .iter()
            .map(String::as_str)
            .filter(|id| !id.is_empty())
            .collect();
        if nonzero_seqs.is_empty() && non_empty_ids.is_empty() {
            return Ok(());
        }

        let mut conn = self.lock_conn()?;
        let tx = conn.transaction()?;

        for chunk in nonzero_seqs.chunks(DELETE_CHUNK_SIZE) {
            let placeholders = std::iter::repeat_n("?", chunk.len())
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!(
                "DELETE FROM local_messages WHERE conversation_id = ? AND seq IN ({placeholders})"
            );
            let mut args: Vec<SqlValue> = Vec::with_capacity(chunk.len() + 1);
            args.push(SqlValue::Text(conversation_id.to_string()));
            for seq in chunk {
                args.push(SqlValue::Integer(*seq));
            }
            tx.execute(&sql, params_from_iter(args))?;
        }

        for chunk in non_empty_ids.chunks(DELETE_CHUNK_SIZE) {
            let placeholders = std::iter::repeat_n("?", chunk.len())
                .collect::<Vec<_>>()
                .join(", ");
            let mut args: Vec<SqlValue> = Vec::with_capacity(chunk.len() + 1);
            args.push(SqlValue::Text(conversation_id.to_string()));
            for id in chunk {
                args.push(SqlValue::Text((*id).to_string()));
            }
            let sending_sql = format!(
                "DELETE FROM local_sending_messages WHERE conversation_id = ? AND client_msg_id IN ({placeholders})"
            );
            tx.execute(&sending_sql, params_from_iter(args.clone()))?;

            let local_sql = format!(
                "DELETE FROM local_messages WHERE conversation_id = ? AND client_msg_id IN ({placeholders})"
            );
            tx.execute(&local_sql, params_from_iter(args))?;
        }

        refresh_conversation_latest_tx(&tx, conversation_id)?;
        tx.commit()?;
        Ok(())
    }

    /// 清空指定会话的本地消息并原子重置会话摘要
    pub fn clear_conversation_messages(&self, conversation_id: &str) -> Result<()> {
        let mut conn = self.lock_conn()?;
        let tx = conn.transaction()?;
        tx.execute(
            "DELETE FROM local_messages WHERE conversation_id = ?1",
            params![conversation_id],
        )?;
        tx.execute(
            "UPDATE local_conversations
             SET latest_msg = '', latest_msg_content_type = 0, latest_msg_send_time = 0, unread_count = 0, group_at_type = 0
             WHERE conversation_id = ?1",
            params![conversation_id],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// 按关键词搜索本地消息（conversation_id 为 None 时搜索全部会话，自动转义 LIKE 通配符）
    pub fn search_messages(
        &self,
        conversation_id: Option<&str>,
        keyword: &str,
        limit: i64,
    ) -> Result<Vec<StoredMessage>> {
        let conn = self.lock_conn()?;
        let pattern = escape_like_pattern(keyword);
        let mut list = Vec::new();
        if let Some(conv_id) = conversation_id {
            let mut stmt = conn.prepare(
                "SELECT conversation_id, seq, server_msg_id, client_msg_id, send_id, content_type, content, send_time, status, local_ex
                 FROM local_messages
                 WHERE conversation_id = ?1 AND content LIKE ?2 ESCAPE '\\'
                 ORDER BY send_time DESC
                 LIMIT ?3",
            )?;
            let rows = stmt.query_map(
                params![conv_id, pattern, limit.max(0)],
                row_to_stored_message,
            )?;
            for item in rows {
                list.push(item?);
            }
        } else {
            let mut stmt = conn.prepare(
                "SELECT conversation_id, seq, server_msg_id, client_msg_id, send_id, content_type, content, send_time, status, local_ex
                 FROM local_messages
                 WHERE content LIKE ?1 ESCAPE '\\'
                 ORDER BY send_time DESC
                 LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![pattern, limit.max(0)], row_to_stored_message)?;
            for item in rows {
                list.push(item?);
            }
        }
        Ok(list)
    }

    /// 写入发送中消息队列（两段式发送第 1 步）
    pub fn insert_sending_message(
        &self,
        msg: &StoredMessage,
        recv_id: &str,
        group_id: &str,
        session_type: i32,
    ) -> Result<()> {
        let conn = self.lock_conn()?;
        conn.execute(
            "INSERT OR REPLACE INTO local_sending_messages
             (client_msg_id, conversation_id, send_id, recv_id, group_id, session_type,
              content_type, content, status, send_time, local_ex)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                msg.client_msg_id,
                msg.conversation_id,
                msg.send_id,
                recv_id,
                group_id,
                session_type,
                msg.content_type,
                msg.content,
                msg.status,
                msg.send_time,
                msg.local_ex,
            ],
        )?;
        Ok(())
    }

    /// 更新发送中消息状态（1=Sending, 2=Succeeded, 3=Failed）
    pub fn update_sending_message_status(&self, client_msg_id: &str, status: i32) -> Result<()> {
        let conn = self.lock_conn()?;
        conn.execute(
            "UPDATE local_sending_messages SET status = ?2 WHERE client_msg_id = ?1",
            params![client_msg_id, status],
        )?;
        Ok(())
    }

    /// 从发送中队列移除已成功发送的消息
    pub fn remove_sending_message(&self, client_msg_id: &str) -> Result<()> {
        let conn = self.lock_conn()?;
        conn.execute(
            "DELETE FROM local_sending_messages WHERE client_msg_id = ?1",
            params![client_msg_id],
        )?;
        Ok(())
    }

    /// 查询指定会话中尚未发送成功的消息（发送中 / 发送失败），按发送时间倒序返回
    pub fn list_sending_messages(&self, conversation_id: &str) -> Result<Vec<StoredMessage>> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT conversation_id, 0, '', client_msg_id, send_id, content_type, content, send_time, status, local_ex
             FROM local_sending_messages
             WHERE conversation_id = ?1
             ORDER BY send_time DESC",
        )?;
        let rows = stmt.query_map(params![conversation_id], row_to_stored_message)?;
        let mut list = Vec::new();
        for item in rows {
            list.push(item?);
        }
        Ok(list)
    }

    /// 插入本地消息并原子更新会话摘要
    pub fn insert_local_message(&self, msg: &StoredMessage, recv_id: &str) -> Result<()> {
        let mut conn = self.lock_conn()?;
        let tx = conn.transaction()?;
        tx.execute(
            "INSERT OR REPLACE INTO local_messages
             (conversation_id, seq, server_msg_id, client_msg_id, send_id, recv_id, content_type, content, send_time, status, local_ex)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            params![
                msg.conversation_id,
                msg.seq,
                msg.server_msg_id,
                msg.client_msg_id,
                msg.send_id,
                recv_id,
                msg.content_type,
                msg.content,
                msg.send_time,
                msg.status,
                msg.local_ex,
            ],
        )?;
        tx.execute(
            "UPDATE local_conversations
             SET latest_msg = ?2,
                 latest_msg_content_type = ?3,
                 latest_msg_send_time = ?4,
                 is_hidden = 0
             WHERE conversation_id = ?1 AND latest_msg_send_time <= ?4",
            params![
                msg.conversation_id,
                msg.content,
                msg.content_type,
                msg.send_time,
            ],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// 设置指定消息的本地扩展字段 localEx
    pub fn set_message_local_ex(
        &self,
        conversation_id: &str,
        seq: i64,
        local_ex: &str,
    ) -> Result<()> {
        let conn = self.lock_conn()?;
        conn.execute(
            "UPDATE local_messages SET local_ex = ?3 WHERE conversation_id = ?1 AND seq = ?2",
            params![conversation_id, seq, local_ex],
        )?;
        Ok(())
    }

    /// 反向分页查询历史消息（seq > start_seq 按时间正序）
    pub fn list_messages_reverse(
        &self,
        conversation_id: &str,
        start_seq: i64,
        count: i64,
    ) -> Result<Vec<StoredMessage>> {
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT conversation_id, seq, server_msg_id, client_msg_id, send_id, content_type, content, send_time, status, local_ex
             FROM local_messages
             WHERE conversation_id = ?1 AND seq > ?2
             ORDER BY seq ASC
             LIMIT ?3",
        )?;
        let rows = stmt.query_map(
            params![conversation_id, start_seq, count.max(0)],
            row_to_stored_message,
        )?;
        let mut list = Vec::new();
        for item in rows {
            list.push(item?);
        }
        Ok(list)
    }

    /// 按 clientMsgID 列表查找本地消息
    pub fn find_message_list(
        &self,
        conversation_id: &str,
        client_msg_ids: &[String],
    ) -> Result<Vec<StoredMessage>> {
        if client_msg_ids.is_empty() {
            return Ok(Vec::new());
        }
        let conn = self.lock_conn()?;
        let mut stmt = conn.prepare(
            "SELECT conversation_id, seq, server_msg_id, client_msg_id, send_id, content_type, content, send_time, status, local_ex
             FROM local_messages
             WHERE conversation_id = ?1 AND client_msg_id = ?2
             LIMIT 1",
        )?;
        let mut list = Vec::new();
        for cid in client_msg_ids {
            if let Some(m) = stmt
                .query_row(params![conversation_id, cid], row_to_stored_message)
                .optional()?
            {
                list.push(m);
            }
        }
        Ok(list)
    }

    /// 高级本地消息搜索（全部过滤条件与分页均下推到 SQL，避免全表加载进内存）
    #[allow(clippy::too_many_arguments)]
    pub fn search_local_messages_advanced(
        &self,
        conversation_id: Option<&str>,
        keywords: &[String],
        content_types: &[i32],
        start_time: i64,
        end_time: i64,
        offset: i64,
        count: i64,
    ) -> Result<Vec<StoredMessage>> {
        let conn = self.lock_conn()?;
        let end = if end_time <= 0 { i64::MAX } else { end_time };

        let mut sql = String::from(
            "SELECT conversation_id, seq, server_msg_id, client_msg_id, send_id, content_type, content, send_time, status, local_ex
             FROM local_messages
             WHERE send_time >= ? AND send_time <= ?",
        );
        let mut args: Vec<SqlValue> = vec![SqlValue::Integer(start_time), SqlValue::Integer(end)];

        if let Some(cid) = conversation_id {
            sql.push_str(" AND conversation_id = ?");
            args.push(SqlValue::Text(cid.to_string()));
        }
        if !content_types.is_empty() {
            let placeholders = std::iter::repeat_n("?", content_types.len())
                .collect::<Vec<_>>()
                .join(", ");
            sql.push_str(&format!(" AND content_type IN ({placeholders})"));
            for &ct in content_types {
                args.push(SqlValue::Integer(ct as i64));
            }
        } else {
            sql.push_str(" AND content_type < ?");
            args.push(SqlValue::Integer(
                crate::ws::constants::CONTENT_TYPE_NOTIFICATION_MIN as i64,
            ));
        }
        if !keywords.is_empty() {
            let clauses = std::iter::repeat_n("content LIKE ? ESCAPE '\\'", keywords.len())
                .collect::<Vec<_>>()
                .join(" OR ");
            sql.push_str(&format!(" AND ({clauses})"));
            for k in keywords {
                args.push(SqlValue::Text(escape_like_pattern(k)));
            }
        }

        sql.push_str(" ORDER BY send_time DESC, seq DESC LIMIT ? OFFSET ?");
        args.push(SqlValue::Integer(count.max(0)));
        args.push(SqlValue::Integer(offset.max(0)));

        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map(params_from_iter(args), row_to_stored_message)?;
        let mut list = Vec::new();
        for item in rows {
            list.push(item?);
        }
        Ok(list)
    }

    /// 将本地指定消息标记为已撤回，若为会话最新消息（按 send_time, seq 排序）则原子同步更新会话摘要
    pub fn mark_message_revoked(
        &self,
        conversation_id: &str,
        seq: i64,
        revoker_id: &str,
    ) -> Result<()> {
        let mut conn = self.lock_conn()?;
        let tx = conn.transaction()?;
        let content = serde_json::json!({ "revokerUserID": revoker_id }).to_string();
        tx.execute(
            "UPDATE local_messages
             SET content_type = ?3, content = ?4
             WHERE conversation_id = ?1 AND seq = ?2",
            params![
                conversation_id,
                seq,
                content_type::REVOKE_NOTIFICATION,
                content
            ],
        )?;

        let latest_seq: Option<i64> = tx
            .query_row(
                "SELECT seq FROM local_messages
                 WHERE conversation_id = ?1
                 ORDER BY send_time DESC, seq DESC
                 LIMIT 1",
                params![conversation_id],
                |r| r.get(0),
            )
            .optional()?;
        if latest_seq == Some(seq) {
            tx.execute(
                "UPDATE local_conversations
                 SET latest_msg = ?2, latest_msg_content_type = ?3
                 WHERE conversation_id = ?1",
                params![conversation_id, content, content_type::REVOKE_NOTIFICATION],
            )?;
        }
        tx.commit()?;
        Ok(())
    }

    /// 清理所有 `local_ex.burnDeadlineMs <= now_ms` 的过期阅后即焚消息，
    /// 并原子重算受影响会话的最新消息摘要（使用毫秒时间戳，避免秒/毫秒混用）。
    pub fn cleanup_expired_burn_messages(&self, now_ms: i64) -> Result<usize> {
        Ok(self.cleanup_expired_burn_messages_with_cids(now_ms)?.len())
    }

    /// 清理所有过期阅后即焚消息，返回受影响的 `conversation_id` 列表。
    pub fn cleanup_expired_burn_messages_with_cids(&self, now_ms: i64) -> Result<Vec<String>> {
        let mut conn = self.lock_conn()?;
        let tx = conn.transaction()?;

        let mut expired: Vec<(String, i64)> = Vec::new();
        {
            let mut stmt = tx.prepare(
                "SELECT conversation_id, seq, local_ex
                 FROM local_messages
                 WHERE local_ex LIKE '%burnDeadlineMs%'",
            )?;
            let rows = stmt.query_map([], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, String>(2)?,
                ))
            })?;
            for item in rows {
                let (cid, seq, local_ex) = item?;
                let deadline = serde_json::from_str::<serde_json::Value>(&local_ex)
                    .ok()
                    .and_then(|v| v.get("burnDeadlineMs").cloned())
                    .and_then(|v| match v {
                        serde_json::Value::Number(n) => n.as_i64(),
                        serde_json::Value::String(s) => s.parse::<i64>().ok(),
                        _ => None,
                    });
                if let Some(d) = deadline
                    && d <= now_ms
                {
                    expired.push((cid, seq));
                }
            }
        }

        if expired.is_empty() {
            return Ok(Vec::new());
        }

        let mut affected_cids = std::collections::HashSet::new();
        for (cid, seq) in &expired {
            tx.execute(
                "DELETE FROM local_messages WHERE conversation_id = ?1 AND seq = ?2",
                params![cid, seq],
            )?;
            affected_cids.insert(cid.clone());
        }

        for cid in &affected_cids {
            refresh_conversation_latest_tx(&tx, cid)?;
        }

        tx.commit()?;
        Ok(affected_cids.into_iter().collect())
    }
}

fn refresh_conversation_latest_tx(
    tx: &rusqlite::Transaction<'_>,
    conversation_id: &str,
) -> Result<()> {
    let latest: Option<(String, i32, i64)> = tx
        .query_row(
            "SELECT content, content_type, send_time FROM local_messages
             WHERE conversation_id = ?1
             ORDER BY send_time DESC, seq DESC
             LIMIT 1",
            params![conversation_id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    match latest {
        Some((content, content_type, send_time)) => {
            tx.execute(
                "UPDATE local_conversations
                 SET latest_msg = ?2, latest_msg_content_type = ?3, latest_msg_send_time = ?4
                 WHERE conversation_id = ?1",
                params![conversation_id, content, content_type, send_time],
            )?;
        }
        None => {
            tx.execute(
                "UPDATE local_conversations
                 SET latest_msg = '', latest_msg_content_type = 0, latest_msg_send_time = 0, group_at_type = 0
                 WHERE conversation_id = ?1",
                params![conversation_id],
            )?;
        }
    }
    Ok(())
}
