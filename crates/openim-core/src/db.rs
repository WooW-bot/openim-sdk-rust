use std::sync::Mutex;

use anyhow::Result;
use openim_protocol::openim::sdkws::MsgData;
use rusqlite::{Connection, OptionalExtension, params};

use crate::message::group_at_type;

/// 本地 SQLite 存储封装（用 Mutex 包装以支持多线程安全访问）
pub struct LocalDb {
    conn: Mutex<Connection>,
}

/// 从本地库查出来的消息结构（用于打印或返回给上层 UI）
#[derive(Debug, Clone, Default)]
pub struct StoredMessage {
    pub conversation_id: String,
    pub seq: i64,
    pub server_msg_id: String,
    pub client_msg_id: String,
    pub send_id: String,
    pub content_type: i32,
    pub content: String,
    pub send_time: i64,
    pub status: i32, // 1=Sending, 2=Succeeded, 3=Failed
    pub local_ex: String,
}

fn row_to_stored_message(row: &rusqlite::Row<'_>) -> rusqlite::Result<StoredMessage> {
    Ok(StoredMessage {
        conversation_id: row.get(0)?,
        seq: row.get(1)?,
        server_msg_id: row.get(2)?,
        client_msg_id: row.get(3)?,
        send_id: row.get(4)?,
        content_type: row.get(5)?,
        content: row.get(6)?,
        send_time: row.get(7)?,
        status: row.get(8)?,
        local_ex: row.get(9)?,
    })
}

/// 本地会话列表项
#[derive(Debug, Clone, Default)]
pub struct StoredConversation {
    pub conversation_id: String,
    pub conversation_type: i32, // 1 = 单聊, 3 = 群聊
    pub peer_id: String,        // 对方 userID 或群 ID（方便点击进入聊天时直接拿到接收方）
    pub latest_msg: String,
    pub latest_msg_content_type: i32,
    pub latest_msg_send_time: i64,
    pub unread_count: i64,
    pub is_pinned: bool,
    pub recv_msg_opt: i32, // 0 = 正常接收, 1 = 接收但不提醒, 2 = 屏蔽
    pub draft_text: String,
    pub draft_text_time: i64,
    pub is_private_chat: bool,
    pub burn_duration: i32,
    pub group_at_type: i32,
}

/// 本地缓存的用户资料结构
#[derive(Debug, Clone)]
pub struct StoredUser {
    pub user_id: String,
    pub nickname: String,
    pub face_url: String,
    pub ex: String,
    pub global_recv_msg_opt: i32,
}

/// 本地缓存的好友结构
#[derive(Debug, Clone)]
pub struct StoredFriend {
    pub user_id: String,
    pub nickname: String,
    pub face_url: String,
    pub remark: String,
}

/// 本地缓存的群组结构
#[derive(Debug, Clone)]
pub struct StoredGroup {
    pub group_id: String,
    pub group_name: String,
    pub face_url: String,
    pub member_count: u32,
    pub owner_user_id: String,
    pub notification: String,
}

/// 本地缓存的黑名单结构
#[derive(Debug, Clone)]
pub struct StoredBlack {
    pub user_id: String,
    pub nickname: String,
    pub face_url: String,
    pub create_time: i64,
}

/// 本地缓存的群成员结构
#[derive(Debug, Clone)]
pub struct StoredGroupMember {
    pub group_id: String,
    pub user_id: String,
    pub role_level: i32,
    pub join_time: i64,
    pub nickname: String,
    pub face_url: String,
    pub mute_end_time: i64,
}

/// 本地增量同步版本号记录
#[derive(Debug, Clone, Default)]
pub struct VersionSyncRecord {
    pub version_id: String,
    pub version: u64,
}

/// 本地缓存的好友申请记录
#[derive(Debug, Clone)]
pub struct StoredFriendRequest {
    pub from_user_id: String,
    pub from_nickname: String,
    pub from_face_url: String,
    pub to_user_id: String,
    pub to_nickname: String,
    pub to_face_url: String,
    pub handle_result: i32,
    pub req_msg: String,
    pub create_time: i64,
    pub handle_msg: String,
    pub handle_time: i64,
}

/// 本地缓存的进群申请记录
#[derive(Debug, Clone)]
pub struct StoredGroupRequest {
    pub group_id: String,
    pub group_name: String,
    pub group_face_url: String,
    pub user_id: String,
    pub nickname: String,
    pub user_face_url: String,
    pub handle_result: i32,
    pub req_msg: String,
    pub handle_msg: String,
    pub req_time: i64,
    pub handle_time: i64,
}

impl LocalDb {
    /// 打开数据库并初始化表结构
    pub fn open(path: &str) -> Result<Self> {
        let conn = Connection::open(path)?;
        conn.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS local_conv_seqs (
                conversation_id TEXT PRIMARY KEY,
                max_seq INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS local_messages (
                conversation_id TEXT NOT NULL,
                seq INTEGER NOT NULL,
                server_msg_id TEXT NOT NULL,
                client_msg_id TEXT NOT NULL,
                send_id TEXT NOT NULL,
                recv_id TEXT NOT NULL,
                content_type INTEGER NOT NULL,
                content TEXT NOT NULL,
                send_time INTEGER NOT NULL,
                status INTEGER NOT NULL DEFAULT 2,
                local_ex TEXT NOT NULL DEFAULT '',
                PRIMARY KEY (conversation_id, seq)
            );
            CREATE TABLE IF NOT EXISTS local_sending_messages (
                client_msg_id TEXT PRIMARY KEY,
                conversation_id TEXT NOT NULL,
                send_id TEXT NOT NULL,
                recv_id TEXT NOT NULL,
                group_id TEXT NOT NULL,
                session_type INTEGER NOT NULL,
                content_type INTEGER NOT NULL,
                content TEXT NOT NULL,
                status INTEGER NOT NULL DEFAULT 1,
                send_time INTEGER NOT NULL,
                local_ex TEXT NOT NULL DEFAULT ''
            );
            CREATE TABLE IF NOT EXISTS local_conversations (
                conversation_id TEXT PRIMARY KEY,
                conversation_type INTEGER NOT NULL,
                peer_id TEXT NOT NULL,
                latest_msg TEXT NOT NULL,
                latest_msg_content_type INTEGER NOT NULL DEFAULT 0,
                latest_msg_send_time INTEGER NOT NULL,
                unread_count INTEGER NOT NULL DEFAULT 0,
                is_pinned INTEGER NOT NULL DEFAULT 0,
                recv_msg_opt INTEGER NOT NULL DEFAULT 0,
                draft_text TEXT NOT NULL DEFAULT '',
                draft_text_time INTEGER NOT NULL DEFAULT 0,
                is_hidden INTEGER NOT NULL DEFAULT 0,
                is_private_chat INTEGER NOT NULL DEFAULT 0,
                burn_duration INTEGER NOT NULL DEFAULT 30,
                group_at_type INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS local_users (
                user_id TEXT PRIMARY KEY,
                nickname TEXT NOT NULL,
                face_url TEXT NOT NULL,
                ex TEXT NOT NULL DEFAULT '',
                global_recv_msg_opt INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS local_friends (
                user_id TEXT PRIMARY KEY,
                nickname TEXT NOT NULL,
                face_url TEXT NOT NULL,
                remark TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS local_groups (
                group_id TEXT PRIMARY KEY,
                group_name TEXT NOT NULL,
                face_url TEXT NOT NULL,
                member_count INTEGER NOT NULL DEFAULT 0,
                owner_user_id TEXT NOT NULL DEFAULT '',
                notification TEXT NOT NULL DEFAULT ''
            );
            CREATE TABLE IF NOT EXISTS local_blacks (
                user_id TEXT PRIMARY KEY,
                nickname TEXT NOT NULL,
                face_url TEXT NOT NULL,
                create_time INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS local_group_members (
                group_id TEXT NOT NULL,
                user_id TEXT NOT NULL,
                role_level INTEGER NOT NULL DEFAULT 20,
                join_time INTEGER NOT NULL DEFAULT 0,
                nickname TEXT NOT NULL,
                face_url TEXT NOT NULL,
                mute_end_time INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (group_id, user_id)
            );
            CREATE TABLE IF NOT EXISTS local_version_sync (
                table_name TEXT NOT NULL,
                entity_id TEXT NOT NULL,
                version_id TEXT NOT NULL DEFAULT '',
                version INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (table_name, entity_id)
            );
            CREATE TABLE IF NOT EXISTS local_friend_requests (
                from_user_id TEXT NOT NULL,
                from_nickname TEXT NOT NULL,
                from_face_url TEXT NOT NULL,
                to_user_id TEXT NOT NULL,
                to_nickname TEXT NOT NULL,
                to_face_url TEXT NOT NULL,
                handle_result INTEGER NOT NULL DEFAULT 0,
                req_msg TEXT NOT NULL,
                create_time INTEGER NOT NULL DEFAULT 0,
                handle_msg TEXT NOT NULL,
                handle_time INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (from_user_id, to_user_id)
            );
            CREATE TABLE IF NOT EXISTS local_group_requests (
                group_id TEXT NOT NULL,
                group_name TEXT NOT NULL,
                group_face_url TEXT NOT NULL,
                user_id TEXT NOT NULL,
                nickname TEXT NOT NULL,
                user_face_url TEXT NOT NULL,
                handle_result INTEGER NOT NULL DEFAULT 0,
                req_msg TEXT NOT NULL,
                handle_msg TEXT NOT NULL,
                req_time INTEGER NOT NULL DEFAULT 0,
                handle_time INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (group_id, user_id)
            );
            ",
        )?;
        let _ = conn.execute(
            "ALTER TABLE local_conversations ADD COLUMN latest_msg_content_type INTEGER NOT NULL DEFAULT 0",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE local_conversations ADD COLUMN is_pinned INTEGER NOT NULL DEFAULT 0",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE local_conversations ADD COLUMN recv_msg_opt INTEGER NOT NULL DEFAULT 0",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE local_conversations ADD COLUMN draft_text TEXT NOT NULL DEFAULT ''",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE local_conversations ADD COLUMN draft_text_time INTEGER NOT NULL DEFAULT 0",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE local_conversations ADD COLUMN is_hidden INTEGER NOT NULL DEFAULT 0",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE local_conversations ADD COLUMN is_private_chat INTEGER NOT NULL DEFAULT 0",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE local_conversations ADD COLUMN burn_duration INTEGER NOT NULL DEFAULT 30",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE local_conversations ADD COLUMN group_at_type INTEGER NOT NULL DEFAULT 0",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE local_messages ADD COLUMN status INTEGER NOT NULL DEFAULT 2",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE local_messages ADD COLUMN local_ex TEXT NOT NULL DEFAULT ''",
            [],
        );
        if conn
            .execute(
                "ALTER TABLE local_groups ADD COLUMN owner_user_id TEXT NOT NULL DEFAULT ''",
                [],
            )
            .is_ok()
        {
            let _ = conn.execute(
                "DELETE FROM local_version_sync WHERE table_name = 'groups'",
                [],
            );
        }
        if conn
            .execute(
                "ALTER TABLE local_groups ADD COLUMN notification TEXT NOT NULL DEFAULT ''",
                [],
            )
            .is_ok()
        {
            let _ = conn.execute(
                "DELETE FROM local_version_sync WHERE table_name = 'groups'",
                [],
            );
        }
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    /// 更新或插入会话摘要，并累加未读数（只在新消息时间戳 >= 当前记录时更新摘要）
    pub fn upsert_conversation(&self, conv: &StoredConversation, unread_delta: i64) -> Result<()> {
        let conn = self.conn.lock().unwrap();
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
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT conversation_id, conversation_type, peer_id, latest_msg,
                    latest_msg_content_type, latest_msg_send_time, unread_count,
                    is_pinned, recv_msg_opt, draft_text, draft_text_time,
                    is_private_chat, burn_duration, group_at_type
             FROM local_conversations
             WHERE is_hidden = 0
             ORDER BY is_pinned DESC, latest_msg_send_time DESC",
        )?;
        let rows = stmt.query_map([], |row| {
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
        })?;
        let mut list = Vec::new();
        for item in rows {
            list.push(item?);
        }
        Ok(list)
    }

    /// 清零指定会话的未读数
    pub fn clear_unread(&self, conversation_id: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE local_conversations SET unread_count = 0 WHERE conversation_id = ?1",
            params![conversation_id],
        )?;
        Ok(())
    }

    /// 读取某会话本地已同步到的最大 seq（不存在则返回 0）
    pub fn get_conv_seq(&self, conversation_id: &str) -> Result<i64> {
        let conn = self.conn.lock().unwrap();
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
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO local_conv_seqs (conversation_id, max_seq)
             VALUES (?1, ?2)
             ON CONFLICT(conversation_id) DO UPDATE SET max_seq = excluded.max_seq",
            params![conversation_id, max_seq],
        )?;
        Ok(())
    }

    /// 用事务批量保存消息（主键冲突时自动忽略，保证幂等）
    pub fn save_messages(&self, conversation_id: &str, msgs: &[MsgData]) -> Result<()> {
        let mut conn = self.conn.lock().unwrap();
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
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT conversation_id, seq, server_msg_id, client_msg_id, send_id, content_type, content, send_time, status, local_ex
             FROM local_messages
             WHERE conversation_id = ?1
             ORDER BY send_time DESC, seq DESC
             LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![conversation_id, limit], row_to_stored_message)?;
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
        let conn = self.conn.lock().unwrap();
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
        let conn = self.conn.lock().unwrap();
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
                params![conversation_id, t, start_seq, limit],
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
                params![conversation_id, start_seq, limit],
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
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT seq, client_msg_id, send_id, local_ex FROM local_messages WHERE conversation_id = ?1",
        )?;
        let rows = stmt.query_map(params![conversation_id], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
            ))
        })?;

        let mut to_update: Vec<(i64, String, String)> = Vec::new();
        for row in rows {
            let (seq, client_msg_id, send_id, local_ex) = row?;
            if let Some(uid) = send_id_filter
                && send_id != uid {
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
            let new_local_ex = serde_json::Value::Object(map).to_string();
            to_update.push((seq, client_msg_id, new_local_ex));
        }
        drop(stmt);

        let mut updated_ids = Vec::with_capacity(to_update.len());
        for (seq, client_msg_id, new_local_ex) in to_update {
            conn.execute(
                "UPDATE local_messages SET local_ex = ?3 WHERE conversation_id = ?1 AND seq = ?2",
                params![conversation_id, seq, new_local_ex],
            )?;
            updated_ids.push(client_msg_id);
        }
        Ok(updated_ids)
    }

    /// 删除本地指定会话的单条消息
    pub fn delete_message(&self, conversation_id: &str, seq: i64) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM local_messages WHERE conversation_id = ?1 AND seq = ?2",
            params![conversation_id, seq],
        )?;
        let latest: Option<(String, i32, i64)> = conn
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
                conn.execute(
                    "UPDATE local_conversations
                     SET latest_msg = ?2, latest_msg_content_type = ?3, latest_msg_send_time = ?4
                     WHERE conversation_id = ?1",
                    params![conversation_id, content, content_type, send_time],
                )?;
            }
            None => {
                conn.execute(
                    "UPDATE local_conversations
                     SET latest_msg = '', latest_msg_content_type = 0
                     WHERE conversation_id = ?1",
                    params![conversation_id],
                )?;
            }
        }
        Ok(())
    }

    /// 清空指定会话的本地消息并重置会话摘要
    pub fn clear_conversation_messages(&self, conversation_id: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM local_messages WHERE conversation_id = ?1",
            params![conversation_id],
        )?;
        conn.execute(
            "UPDATE local_conversations
             SET latest_msg = '', latest_msg_content_type = 0, unread_count = 0
             WHERE conversation_id = ?1",
            params![conversation_id],
        )?;
        Ok(())
    }

    /// 按关键词搜索本地消息（conversation_id 为 None 时搜索全部会话）
    pub fn search_messages(
        &self,
        conversation_id: Option<&str>,
        keyword: &str,
        limit: i64,
    ) -> Result<Vec<StoredMessage>> {
        let conn = self.conn.lock().unwrap();
        let pattern = format!("%{keyword}%");
        let mut list = Vec::new();
        if let Some(conv_id) = conversation_id {
            let mut stmt = conn.prepare(
                "SELECT conversation_id, seq, server_msg_id, client_msg_id, send_id, content_type, content, send_time, status, local_ex
                 FROM local_messages
                 WHERE conversation_id = ?1 AND content LIKE ?2
                 ORDER BY send_time DESC
                 LIMIT ?3",
            )?;
            let rows = stmt.query_map(params![conv_id, pattern, limit], row_to_stored_message)?;
            for item in rows {
                list.push(item?);
            }
        } else {
            let mut stmt = conn.prepare(
                "SELECT conversation_id, seq, server_msg_id, client_msg_id, send_id, content_type, content, send_time, status, local_ex
                 FROM local_messages
                 WHERE content LIKE ?1
                 ORDER BY send_time DESC
                 LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![pattern, limit], row_to_stored_message)?;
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
        let conn = self.conn.lock().unwrap();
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
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE local_sending_messages SET status = ?2 WHERE client_msg_id = ?1",
            params![client_msg_id, status],
        )?;
        Ok(())
    }

    /// 从发送中队列移除已成功发送的消息
    pub fn remove_sending_message(&self, client_msg_id: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM local_sending_messages WHERE client_msg_id = ?1",
            params![client_msg_id],
        )?;
        Ok(())
    }

    /// 插入本地消息（用于 insertSingleMessageToLocalStorage / insertGroupMessageToLocalStorage）
    pub fn insert_local_message(&self, msg: &StoredMessage, recv_id: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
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
        conn.execute(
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
        Ok(())
    }

    /// 设置指定消息的本地扩展字段 localEx
    pub fn set_message_local_ex(
        &self,
        conversation_id: &str,
        seq: i64,
        local_ex: &str,
    ) -> Result<()> {
        let conn = self.conn.lock().unwrap();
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
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT conversation_id, seq, server_msg_id, client_msg_id, send_id, content_type, content, send_time, status, local_ex
             FROM local_messages
             WHERE conversation_id = ?1 AND seq > ?2
             ORDER BY seq ASC
             LIMIT ?3",
        )?;
        let rows = stmt.query_map(
            params![conversation_id, start_seq, count],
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
        let conn = self.conn.lock().unwrap();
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

    /// 高级本地消息搜索（支持按会话、多关键词、多消息类型、时间范围与分页过滤）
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
        let conn = self.conn.lock().unwrap();
        let end = if end_time <= 0 { i64::MAX } else { end_time };
        let mut stmt = conn.prepare(
            "SELECT conversation_id, seq, server_msg_id, client_msg_id, send_id, content_type, content, send_time, status, local_ex
             FROM local_messages
             WHERE send_time >= ?1 AND send_time <= ?2
             ORDER BY send_time DESC",
        )?;
        let rows = stmt.query_map(params![start_time, end], row_to_stored_message)?;
        let mut matched = Vec::new();
        for item in rows {
            let m = item?;
            if let Some(cid) = conversation_id
                && m.conversation_id != cid {
                    continue;
                }
            if !content_types.is_empty() && !content_types.contains(&m.content_type) {
                continue;
            }
            if !keywords.is_empty() && !keywords.iter().any(|k| m.content.contains(k)) {
                continue;
            }
            matched.push(m);
        }
        let start_idx = offset.max(0) as usize;
        let take_n = count.max(0) as usize;
        Ok(matched.into_iter().skip(start_idx).take(take_n).collect())
    }

    /// 将本地指定消息标记为已撤回（content_type = 2101），若为会话最新消息则同步更新会话摘要
    pub fn mark_message_revoked(
        &self,
        conversation_id: &str,
        seq: i64,
        revoker_id: &str,
    ) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        let content = serde_json::json!({ "revokerUserID": revoker_id }).to_string();
        conn.execute(
            "UPDATE local_messages
             SET content_type = 2101, content = ?3
             WHERE conversation_id = ?1 AND seq = ?2",
            params![conversation_id, seq, content],
        )?;

        let latest_seq: Option<i64> = conn
            .query_row(
                "SELECT MAX(seq) FROM local_messages WHERE conversation_id = ?1",
                params![conversation_id],
                |r| r.get(0),
            )
            .optional()?
            .flatten();
        if latest_seq == Some(seq) {
            conn.execute(
                "UPDATE local_conversations
                 SET latest_msg = ?2, latest_msg_content_type = 2101
                 WHERE conversation_id = ?1",
                params![conversation_id, content],
            )?;
        }
        Ok(())
    }

    /// 设置本地会话置顶状态
    pub fn set_conversation_pinned(&self, conversation_id: &str, is_pinned: bool) -> Result<()> {
        let conn = self.conn.lock().unwrap();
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
        let conn = self.conn.lock().unwrap();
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
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE local_conversations SET draft_text = ?2, draft_text_time = ?3 WHERE conversation_id = ?1",
            params![conversation_id, draft_text, now_ms],
        )?;
        Ok(())
    }

    /// 全量替换本地好友缓存
    pub fn replace_friends(&self, friends: &[StoredFriend]) -> Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM local_friends", [])?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO local_friends (user_id, nickname, face_url, remark)
                 VALUES (?1, ?2, ?3, ?4)",
            )?;
            for f in friends {
                stmt.execute(params![f.user_id, f.nickname, f.face_url, f.remark])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// 查询本地缓存的好友列表
    pub fn list_friends(&self) -> Result<Vec<StoredFriend>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT user_id, nickname, face_url, remark FROM local_friends ORDER BY user_id ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(StoredFriend {
                user_id: row.get(0)?,
                nickname: row.get(1)?,
                face_url: row.get(2)?,
                remark: row.get(3)?,
            })
        })?;
        let mut list = Vec::new();
        for item in rows {
            list.push(item?);
        }
        Ok(list)
    }

    /// 全量替换本地已加入群组缓存
    pub fn replace_groups(&self, groups: &[StoredGroup]) -> Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM local_groups", [])?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO local_groups (group_id, group_name, face_url, member_count, owner_user_id, notification)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            )?;
            for g in groups {
                stmt.execute(params![
                    g.group_id,
                    g.group_name,
                    g.face_url,
                    g.member_count as i64,
                    g.owner_user_id,
                    g.notification
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// 查询本地缓存的群组列表
    pub fn list_groups(&self) -> Result<Vec<StoredGroup>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT group_id, group_name, face_url, member_count, owner_user_id, notification FROM local_groups ORDER BY group_id ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            let count: i64 = row.get(3)?;
            Ok(StoredGroup {
                group_id: row.get(0)?,
                group_name: row.get(1)?,
                face_url: row.get(2)?,
                member_count: count.max(0) as u32,
                owner_user_id: row.get(4)?,
                notification: row.get(5)?,
            })
        })?;
        let mut list = Vec::new();
        for item in rows {
            list.push(item?);
        }
        Ok(list)
    }

    /// 全量替换本地黑名单缓存
    pub fn replace_blacks(&self, blacks: &[StoredBlack]) -> Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM local_blacks", [])?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO local_blacks (user_id, nickname, face_url, create_time)
                 VALUES (?1, ?2, ?3, ?4)",
            )?;
            for b in blacks {
                stmt.execute(params![b.user_id, b.nickname, b.face_url, b.create_time])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// 查询本地缓存的黑名单列表
    pub fn list_blacks(&self) -> Result<Vec<StoredBlack>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT user_id, nickname, face_url, create_time FROM local_blacks ORDER BY create_time DESC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(StoredBlack {
                user_id: row.get(0)?,
                nickname: row.get(1)?,
                face_url: row.get(2)?,
                create_time: row.get(3)?,
            })
        })?;
        let mut list = Vec::new();
        for item in rows {
            list.push(item?);
        }
        Ok(list)
    }

    /// 增量插入或更新本地好友缓存
    pub fn upsert_friends(&self, friends: &[StoredFriend]) -> Result<()> {
        if friends.is_empty() {
            return Ok(());
        }
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO local_friends (user_id, nickname, face_url, remark)
                 VALUES (?1, ?2, ?3, ?4)
                 ON CONFLICT(user_id) DO UPDATE SET
                   nickname = excluded.nickname,
                   face_url = excluded.face_url,
                   remark = excluded.remark",
            )?;
            for f in friends {
                stmt.execute(params![f.user_id, f.nickname, f.face_url, f.remark])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// 增量删除本地好友缓存
    pub fn delete_friends(&self, user_ids: &[String]) -> Result<()> {
        if user_ids.is_empty() {
            return Ok(());
        }
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        {
            let mut stmt = tx.prepare("DELETE FROM local_friends WHERE user_id = ?1")?;
            for uid in user_ids {
                stmt.execute(params![uid])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// 增量插入或更新本地群组缓存
    pub fn upsert_groups(&self, groups: &[StoredGroup]) -> Result<()> {
        if groups.is_empty() {
            return Ok(());
        }
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO local_groups (group_id, group_name, face_url, member_count, owner_user_id, notification)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)
                 ON CONFLICT(group_id) DO UPDATE SET
                   group_name = excluded.group_name,
                   face_url = excluded.face_url,
                   member_count = excluded.member_count,
                   owner_user_id = excluded.owner_user_id,
                   notification = excluded.notification",
            )?;
            for g in groups {
                stmt.execute(params![
                    g.group_id,
                    g.group_name,
                    g.face_url,
                    g.member_count as i64,
                    g.owner_user_id,
                    g.notification
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// 增量删除本地群组缓存
    pub fn delete_groups(&self, group_ids: &[String]) -> Result<()> {
        if group_ids.is_empty() {
            return Ok(());
        }
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        {
            let mut stmt = tx.prepare("DELETE FROM local_groups WHERE group_id = ?1")?;
            for gid in group_ids {
                stmt.execute(params![gid])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// 全量替换指定群组的本地群成员缓存
    pub fn replace_group_members(
        &self,
        group_id: &str,
        members: &[StoredGroupMember],
    ) -> Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        tx.execute(
            "DELETE FROM local_group_members WHERE group_id = ?1",
            params![group_id],
        )?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO local_group_members
                 (group_id, user_id, role_level, join_time, nickname, face_url, mute_end_time)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            )?;
            for m in members {
                stmt.execute(params![
                    m.group_id,
                    m.user_id,
                    m.role_level,
                    m.join_time,
                    m.nickname,
                    m.face_url,
                    m.mute_end_time
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// 查询本地缓存的群成员列表
    pub fn list_group_members(&self, group_id: &str) -> Result<Vec<StoredGroupMember>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT group_id, user_id, role_level, join_time, nickname, face_url, mute_end_time
             FROM local_group_members
             WHERE group_id = ?1
             ORDER BY role_level DESC, join_time ASC",
        )?;
        let rows = stmt.query_map(params![group_id], |row| {
            Ok(StoredGroupMember {
                group_id: row.get(0)?,
                user_id: row.get(1)?,
                role_level: row.get(2)?,
                join_time: row.get(3)?,
                nickname: row.get(4)?,
                face_url: row.get(5)?,
                mute_end_time: row.get(6)?,
            })
        })?;
        let mut list = Vec::new();
        for item in rows {
            list.push(item?);
        }
        Ok(list)
    }

    /// 读取指定表与实体的增量同步版本号
    pub fn get_version_sync(&self, table_name: &str, entity_id: &str) -> Result<VersionSyncRecord> {
        let conn = self.conn.lock().unwrap();
        let row: Option<(String, i64)> = conn
            .query_row(
                "SELECT version_id, version FROM local_version_sync WHERE table_name = ?1 AND entity_id = ?2",
                params![table_name, entity_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        Ok(match row {
            Some((version_id, version)) => VersionSyncRecord {
                version_id,
                version: version.max(0) as u64,
            },
            None => VersionSyncRecord::default(),
        })
    }

    /// 保存增量同步版本号
    pub fn upsert_version_sync(
        &self,
        table_name: &str,
        entity_id: &str,
        version_id: &str,
        version: u64,
    ) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO local_version_sync (table_name, entity_id, version_id, version)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(table_name, entity_id) DO UPDATE SET
               version_id = excluded.version_id,
               version = excluded.version",
            params![table_name, entity_id, version_id, version as i64],
        )?;
        Ok(())
    }

    /// 增量插入或更新本地群成员缓存
    pub fn upsert_group_members(&self, members: &[StoredGroupMember]) -> Result<()> {
        if members.is_empty() {
            return Ok(());
        }
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO local_group_members
                 (group_id, user_id, role_level, join_time, nickname, face_url, mute_end_time)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
                 ON CONFLICT(group_id, user_id) DO UPDATE SET
                   role_level = excluded.role_level,
                   nickname = excluded.nickname,
                   face_url = excluded.face_url,
                   mute_end_time = excluded.mute_end_time",
            )?;
            for m in members {
                stmt.execute(params![
                    m.group_id,
                    m.user_id,
                    m.role_level,
                    m.join_time,
                    m.nickname,
                    m.face_url,
                    m.mute_end_time
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// 增量删除指定群的群成员缓存
    pub fn delete_group_members(&self, group_id: &str, user_ids: &[String]) -> Result<()> {
        if user_ids.is_empty() {
            return Ok(());
        }
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        {
            let mut stmt =
                tx.prepare("DELETE FROM local_group_members WHERE group_id = ?1 AND user_id = ?2")?;
            for uid in user_ids {
                stmt.execute(params![group_id, uid])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// 全量替换本地收到的好友申请缓存
    pub fn replace_friend_requests(&self, reqs: &[StoredFriendRequest]) -> Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM local_friend_requests", [])?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO local_friend_requests
                 (from_user_id, from_nickname, from_face_url, to_user_id, to_nickname, to_face_url,
                  handle_result, req_msg, create_time, handle_msg, handle_time)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            )?;
            for r in reqs {
                stmt.execute(params![
                    r.from_user_id,
                    r.from_nickname,
                    r.from_face_url,
                    r.to_user_id,
                    r.to_nickname,
                    r.to_face_url,
                    r.handle_result,
                    r.req_msg,
                    r.create_time,
                    r.handle_msg,
                    r.handle_time
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// 查询本地缓存的好友申请列表
    pub fn list_friend_requests(&self) -> Result<Vec<StoredFriendRequest>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT from_user_id, from_nickname, from_face_url, to_user_id, to_nickname, to_face_url,
                    handle_result, req_msg, create_time, handle_msg, handle_time
             FROM local_friend_requests
             ORDER BY create_time DESC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(StoredFriendRequest {
                from_user_id: row.get(0)?,
                from_nickname: row.get(1)?,
                from_face_url: row.get(2)?,
                to_user_id: row.get(3)?,
                to_nickname: row.get(4)?,
                to_face_url: row.get(5)?,
                handle_result: row.get(6)?,
                req_msg: row.get(7)?,
                create_time: row.get(8)?,
                handle_msg: row.get(9)?,
                handle_time: row.get(10)?,
            })
        })?;
        let mut list = Vec::new();
        for item in rows {
            list.push(item?);
        }
        Ok(list)
    }

    /// 全量替换本地收到的进群申请缓存
    pub fn replace_group_requests(&self, reqs: &[StoredGroupRequest]) -> Result<()> {
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        tx.execute("DELETE FROM local_group_requests", [])?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO local_group_requests
                 (group_id, group_name, group_face_url, user_id, nickname, user_face_url,
                  handle_result, req_msg, handle_msg, req_time, handle_time)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
            )?;
            for r in reqs {
                stmt.execute(params![
                    r.group_id,
                    r.group_name,
                    r.group_face_url,
                    r.user_id,
                    r.nickname,
                    r.user_face_url,
                    r.handle_result,
                    r.req_msg,
                    r.handle_msg,
                    r.req_time,
                    r.handle_time
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// 隐藏本地会话（不删除消息，新消息到达时自动重新显示）
    pub fn hide_conversation(&self, conversation_id: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE local_conversations SET is_hidden = 1, unread_count = 0 WHERE conversation_id = ?1",
            params![conversation_id],
        )?;
        Ok(())
    }

    /// 彻底删除本地会话及其消息
    pub fn delete_conversation(&self, conversation_id: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM local_conversations WHERE conversation_id = ?1",
            params![conversation_id],
        )?;
        conn.execute(
            "DELETE FROM local_messages WHERE conversation_id = ?1",
            params![conversation_id],
        )?;
        Ok(())
    }

    /// 设置阅后即焚状态与焚毁时长（秒）
    pub fn set_conversation_private_chat(
        &self,
        conversation_id: &str,
        is_private: bool,
        burn_duration: i32,
    ) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE local_conversations SET is_private_chat = ?2, burn_duration = ?3 WHERE conversation_id = ?1",
            params![conversation_id, if is_private { 1 } else { 0 }, burn_duration],
        )?;
        Ok(())
    }

    /// 获取本地所有可见会话的总未读数
    pub fn get_total_unread_msg_count(&self) -> Result<i64> {
        let conn = self.conn.lock().unwrap();
        let total: i64 = conn.query_row(
            "SELECT COALESCE(SUM(unread_count), 0) FROM local_conversations WHERE is_hidden = 0 AND recv_msg_opt = 0",
            [],
            |r| r.get(0),
        )?;
        Ok(total)
    }

    /// 同步服务端会话属性到本地（不存在时插入空摘要会话）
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
        let conn = self.conn.lock().unwrap();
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
        let conn = self.conn.lock().unwrap();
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
        let rows = stmt.query_map(params![count, offset], |row| {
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
        })?;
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
            let conn = self.conn.lock().unwrap();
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
        let conn = self.conn.lock().unwrap();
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
                .query_row(params![cid], |row| {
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
                })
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

    /// 按关键词搜索本地会话（匹配 peer_id 或最新消息内容）
    pub fn search_conversations(&self, keyword: &str) -> Result<Vec<StoredConversation>> {
        let conn = self.conn.lock().unwrap();
        let pattern = format!("%{keyword}%");
        let mut stmt = conn.prepare(
            "SELECT conversation_id, conversation_type, peer_id, latest_msg,
                    latest_msg_content_type, latest_msg_send_time, unread_count,
                    is_pinned, recv_msg_opt, draft_text, draft_text_time,
                    is_private_chat, burn_duration, group_at_type
             FROM local_conversations
             WHERE is_hidden = 0 AND (peer_id LIKE ?1 OR latest_msg LIKE ?1)
             ORDER BY is_pinned DESC, latest_msg_send_time DESC",
        )?;
        let rows = stmt.query_map(params![pattern], |row| {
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
        })?;
        let mut list = Vec::new();
        for item in rows {
            list.push(item?);
        }
        Ok(list)
    }

    /// 清空本地全部会话及消息
    pub fn delete_all_conversations(&self) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute("DELETE FROM local_conversations", [])?;
        conn.execute("DELETE FROM local_messages", [])?;
        Ok(())
    }

    /// 重置群会话 @ 提醒状态
    pub fn reset_conversation_group_at_type(&self, conversation_id: &str) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE local_conversations SET group_at_type = 0 WHERE conversation_id = ?1",
            params![conversation_id],
        )?;
        Ok(())
    }

    /// 批量缓存用户资料到本地
    pub fn upsert_users_cache(&self, users: &[StoredUser]) -> Result<()> {
        if users.is_empty() {
            return Ok(());
        }
        let mut conn = self.conn.lock().unwrap();
        let tx = conn.transaction()?;
        {
            let mut stmt = tx.prepare(
                "INSERT INTO local_users (user_id, nickname, face_url, ex, global_recv_msg_opt)
                 VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT(user_id) DO UPDATE SET
                   nickname = excluded.nickname,
                   face_url = excluded.face_url,
                   ex = excluded.ex,
                   global_recv_msg_opt = excluded.global_recv_msg_opt",
            )?;
            for u in users {
                stmt.execute(params![
                    u.user_id,
                    u.nickname,
                    u.face_url,
                    u.ex,
                    u.global_recv_msg_opt
                ])?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// 从本地缓存批量读取用户资料
    pub fn get_users_cache(&self, user_ids: &[String]) -> Result<Vec<StoredUser>> {
        if user_ids.is_empty() {
            return Ok(Vec::new());
        }
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT user_id, nickname, face_url, ex, global_recv_msg_opt
             FROM local_users WHERE user_id = ?1",
        )?;
        let mut list = Vec::new();
        for uid in user_ids {
            let item = stmt
                .query_row(params![uid], |row| {
                    Ok(StoredUser {
                        user_id: row.get(0)?,
                        nickname: row.get(1)?,
                        face_url: row.get(2)?,
                        ex: row.get(3)?,
                        global_recv_msg_opt: row.get(4)?,
                    })
                })
                .optional()?;
            if let Some(u) = item {
                list.push(u);
            }
        }
        Ok(list)
    }

    /// 分页查询本地好友缓存
    pub fn list_friends_page(&self, offset: i64, count: i64) -> Result<Vec<StoredFriend>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT user_id, nickname, face_url, remark
             FROM local_friends ORDER BY user_id ASC LIMIT ?1 OFFSET ?2",
        )?;
        let rows = stmt.query_map(params![count, offset], |row| {
            Ok(StoredFriend {
                user_id: row.get(0)?,
                nickname: row.get(1)?,
                face_url: row.get(2)?,
                remark: row.get(3)?,
            })
        })?;
        let mut list = Vec::new();
        for item in rows {
            list.push(item?);
        }
        Ok(list)
    }

    /// 按关键词搜索本地好友（匹配 user_id / nickname / remark）
    pub fn search_friends(&self, keyword: &str) -> Result<Vec<StoredFriend>> {
        let conn = self.conn.lock().unwrap();
        let pattern = format!("%{keyword}%");
        let mut stmt = conn.prepare(
            "SELECT user_id, nickname, face_url, remark
             FROM local_friends
             WHERE user_id LIKE ?1 OR nickname LIKE ?1 OR remark LIKE ?1
             ORDER BY user_id ASC",
        )?;
        let rows = stmt.query_map(params![pattern], |row| {
            Ok(StoredFriend {
                user_id: row.get(0)?,
                nickname: row.get(1)?,
                face_url: row.get(2)?,
                remark: row.get(3)?,
            })
        })?;
        let mut list = Vec::new();
        for item in rows {
            list.push(item?);
        }
        Ok(list)
    }

    /// 分页查询本地已加入群组
    pub fn list_groups_page(&self, offset: i64, count: i64) -> Result<Vec<StoredGroup>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT group_id, group_name, face_url, member_count, owner_user_id, notification
             FROM local_groups ORDER BY group_id ASC LIMIT ?1 OFFSET ?2",
        )?;
        let rows = stmt.query_map(params![count, offset], |row| {
            let count_val: i64 = row.get(3)?;
            Ok(StoredGroup {
                group_id: row.get(0)?,
                group_name: row.get(1)?,
                face_url: row.get(2)?,
                member_count: count_val.max(0) as u32,
                owner_user_id: row.get(4)?,
                notification: row.get(5)?,
            })
        })?;
        let mut list = Vec::new();
        for item in rows {
            list.push(item?);
        }
        Ok(list)
    }

    /// 判断当前是否已加入指定群组
    pub fn is_joined_group(&self, group_id: &str) -> Result<bool> {
        let conn = self.conn.lock().unwrap();
        let exists: i64 = conn.query_row(
            "SELECT COUNT(1) FROM local_groups WHERE group_id = ?1",
            params![group_id],
            |r| r.get(0),
        )?;
        Ok(exists > 0)
    }

    /// 按关键词搜索本地群组（匹配 group_id / group_name）
    pub fn search_groups(&self, keyword: &str) -> Result<Vec<StoredGroup>> {
        let conn = self.conn.lock().unwrap();
        let pattern = format!("%{keyword}%");
        let mut stmt = conn.prepare(
            "SELECT group_id, group_name, face_url, member_count, owner_user_id, notification
             FROM local_groups
             WHERE group_id LIKE ?1 OR group_name LIKE ?1
             ORDER BY group_id ASC",
        )?;
        let rows = stmt.query_map(params![pattern], |row| {
            let count_val: i64 = row.get(3)?;
            Ok(StoredGroup {
                group_id: row.get(0)?,
                group_name: row.get(1)?,
                face_url: row.get(2)?,
                member_count: count_val.max(0) as u32,
                owner_user_id: row.get(4)?,
                notification: row.get(5)?,
            })
        })?;
        let mut list = Vec::new();
        for item in rows {
            list.push(item?);
        }
        Ok(list)
    }

    /// 搜索指定群的群成员（匹配 user_id / nickname）
    pub fn search_group_members(
        &self,
        group_id: &str,
        keyword: &str,
        offset: i64,
        count: i64,
    ) -> Result<Vec<StoredGroupMember>> {
        let conn = self.conn.lock().unwrap();
        let pattern = format!("%{keyword}%");
        let mut stmt = conn.prepare(
            "SELECT group_id, user_id, role_level, join_time, nickname, face_url, mute_end_time
             FROM local_group_members
             WHERE group_id = ?1 AND (user_id LIKE ?2 OR nickname LIKE ?2)
             ORDER BY role_level DESC, join_time ASC
             LIMIT ?3 OFFSET ?4",
        )?;
        let rows = stmt.query_map(params![group_id, pattern, count, offset], |row| {
            Ok(StoredGroupMember {
                group_id: row.get(0)?,
                user_id: row.get(1)?,
                role_level: row.get(2)?,
                join_time: row.get(3)?,
                nickname: row.get(4)?,
                face_url: row.get(5)?,
                mute_end_time: row.get(6)?,
            })
        })?;
        let mut list = Vec::new();
        for item in rows {
            list.push(item?);
        }
        Ok(list)
    }

    /// 查询指定群的群主和管理员（role_level >= 60）
    pub fn list_group_owner_and_admin(&self, group_id: &str) -> Result<Vec<StoredGroupMember>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT group_id, user_id, role_level, join_time, nickname, face_url, mute_end_time
             FROM local_group_members
             WHERE group_id = ?1 AND role_level >= 60
             ORDER BY role_level DESC, join_time ASC",
        )?;
        let rows = stmt.query_map(params![group_id], |row| {
            Ok(StoredGroupMember {
                group_id: row.get(0)?,
                user_id: row.get(1)?,
                role_level: row.get(2)?,
                join_time: row.get(3)?,
                nickname: row.get(4)?,
                face_url: row.get(5)?,
                mute_end_time: row.get(6)?,
            })
        })?;
        let mut list = Vec::new();
        for item in rows {
            list.push(item?);
        }
        Ok(list)
    }

    /// 按入群时间范围分页查询群成员
    pub fn list_group_members_by_join_time(
        &self,
        group_id: &str,
        join_time_begin: i64,
        join_time_end: i64,
        offset: i64,
        count: i64,
    ) -> Result<Vec<StoredGroupMember>> {
        let conn = self.conn.lock().unwrap();
        let end = if join_time_end <= 0 {
            i64::MAX
        } else {
            join_time_end
        };
        let mut stmt = conn.prepare(
            "SELECT group_id, user_id, role_level, join_time, nickname, face_url, mute_end_time
             FROM local_group_members
             WHERE group_id = ?1 AND join_time >= ?2 AND join_time <= ?3
             ORDER BY join_time ASC
             LIMIT ?4 OFFSET ?5",
        )?;
        let rows = stmt.query_map(
            params![group_id, join_time_begin, end, count, offset],
            |row| {
                Ok(StoredGroupMember {
                    group_id: row.get(0)?,
                    user_id: row.get(1)?,
                    role_level: row.get(2)?,
                    join_time: row.get(3)?,
                    nickname: row.get(4)?,
                    face_url: row.get(5)?,
                    mute_end_time: row.get(6)?,
                })
            },
        )?;
        let mut list = Vec::new();
        for item in rows {
            list.push(item?);
        }
        Ok(list)
    }

    /// 检查给定 user_ids 中哪些在指定群内
    pub fn get_users_in_group(&self, group_id: &str, user_ids: &[String]) -> Result<Vec<String>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT 1 FROM local_group_members WHERE group_id = ?1 AND user_id = ?2 LIMIT 1",
        )?;
        let mut res = Vec::new();
        for uid in user_ids {
            if stmt
                .query_row(params![group_id, uid], |_| Ok(()))
                .optional()?
                .is_some()
            {
                res.push(uid.clone());
            }
        }
        Ok(res)
    }

    /// 查询本地缓存的进群申请列表
    pub fn list_group_requests(&self) -> Result<Vec<StoredGroupRequest>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT group_id, group_name, group_face_url, user_id, nickname, user_face_url,
                    handle_result, req_msg, handle_msg, req_time, handle_time
             FROM local_group_requests
             ORDER BY req_time DESC",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok(StoredGroupRequest {
                group_id: row.get(0)?,
                group_name: row.get(1)?,
                group_face_url: row.get(2)?,
                user_id: row.get(3)?,
                nickname: row.get(4)?,
                user_face_url: row.get(5)?,
                handle_result: row.get(6)?,
                req_msg: row.get(7)?,
                handle_msg: row.get(8)?,
                req_time: row.get(9)?,
                handle_time: row.get(10)?,
            })
        })?;
        let mut list = Vec::new();
        for item in rows {
            list.push(item?);
        }
        Ok(list)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_msg(seq: i64, send_id: &str, text: &str, send_time: i64) -> MsgData {
        MsgData {
            send_id: send_id.to_string(),
            recv_id: "u2".to_string(),
            client_msg_id: format!("c_{seq}"),
            server_msg_id: format!("s_{seq}"),
            seq,
            content_type: 101,
            content: format!(r#"{{"content":"{text}"}}"#).into_bytes(),
            send_time,
            create_time: send_time,
            ..Default::default()
        }
    }

    #[test]
    fn conv_seq_upsert_and_get() {
        let db = LocalDb::open(":memory:").unwrap();
        assert_eq!(db.get_conv_seq("si_u1_u2").unwrap(), 0);
        db.upsert_conv_seq("si_u1_u2", 15).unwrap();
        assert_eq!(db.get_conv_seq("si_u1_u2").unwrap(), 15);
        db.upsert_conv_seq("si_u1_u2", 42).unwrap();
        assert_eq!(db.get_conv_seq("si_u1_u2").unwrap(), 42);
    }

    #[test]
    fn conversation_pin_mute_and_ordering() {
        let db = LocalDb::open(":memory:").unwrap();
        db.upsert_conversation(
            &StoredConversation {
                conversation_id: "c1".into(),
                conversation_type: 1,
                peer_id: "u1".into(),
                latest_msg: "old".into(),
                latest_msg_content_type: 101,
                latest_msg_send_time: 100,
                ..Default::default()
            },
            2,
        )
        .unwrap();
        db.upsert_conversation(
            &StoredConversation {
                conversation_id: "c2".into(),
                conversation_type: 1,
                peer_id: "u2".into(),
                latest_msg: "new".into(),
                latest_msg_content_type: 101,
                latest_msg_send_time: 200,
                ..Default::default()
            },
            1,
        )
        .unwrap();

        // 默认按 latest_msg_send_time DESC 排序：c2 在前
        let list = db.list_conversations().unwrap();
        assert_eq!(list[0].conversation_id, "c2");
        assert_eq!(list[1].conversation_id, "c1");
        assert_eq!(list[1].unread_count, 2);

        // 置顶 c1 并设置免打扰，c1 应排到最前
        db.set_conversation_pinned("c1", true).unwrap();
        db.set_conversation_recv_msg_opt("c1", 1).unwrap();
        db.clear_unread("c1").unwrap();

        let list2 = db.list_conversations().unwrap();
        assert_eq!(list2[0].conversation_id, "c1");
        assert!(list2[0].is_pinned);
        assert_eq!(list2[0].recv_msg_opt, 1);
        assert_eq!(list2[0].unread_count, 0);
    }

    #[test]
    fn messages_save_paginate_search_revoke_delete_clear() {
        let db = LocalDb::open(":memory:").unwrap();
        let msgs = vec![
            make_msg(1, "u1", "hello rust", 1000),
            make_msg(2, "u2", "hi openim", 2000),
            make_msg(3, "u1", "rust sdk test", 3000),
            make_msg(4, "u2", "bye", 4000),
        ];
        db.save_messages("c1", &msgs).unwrap();

        // 最新 2 条（DESC）
        let latest = db.list_messages_before("c1", 0, 2).unwrap();
        assert_eq!(latest.len(), 2);
        assert_eq!(latest[0].seq, 4);
        assert_eq!(latest[1].seq, 3);

        // 翻页查询 seq < 3
        let older = db.list_messages_before("c1", 3, 10).unwrap();
        assert_eq!(older.len(), 2);
        assert_eq!(older[0].seq, 2);
        assert_eq!(older[1].seq, 1);

        // 单条查询与撤回（并验证会话最新消息摘要同步变为 2101）
        db.upsert_conversation(
            &StoredConversation {
                conversation_id: "c1".into(),
                conversation_type: 1,
                peer_id: "u2".into(),
                latest_msg: r#"{"content":"bye"}"#.into(),
                latest_msg_content_type: 101,
                latest_msg_send_time: 4000,
                ..Default::default()
            },
            0,
        )
        .unwrap();
        assert!(db.get_message_by_seq("c1", 2).unwrap().is_some());
        db.mark_message_revoked("c1", 2, "u2").unwrap();
        let revoked = db.get_message_by_seq("c1", 2).unwrap().unwrap();
        assert_eq!(revoked.content_type, 2101);
        // 撤回非最新消息（seq=2 < max=4），会话摘要保持不变
        assert_eq!(
            db.list_conversations().unwrap()[0].latest_msg_content_type,
            101
        );
        // 撤回最新消息（seq=4），会话摘要应同步更新为 2101
        db.mark_message_revoked("c1", 4, "u2").unwrap();
        assert_eq!(
            db.list_conversations().unwrap()[0].latest_msg_content_type,
            2101
        );

        // 关键词搜索（指定会话与全局）
        let hits = db.search_messages(Some("c1"), "rust", 10).unwrap();
        assert_eq!(hits.len(), 2);
        let global_hits = db.search_messages(None, "rust", 10).unwrap();
        assert_eq!(global_hits.len(), 2);

        // 删除单条消息
        db.delete_message("c1", 4).unwrap();
        assert!(db.get_message_by_seq("c1", 4).unwrap().is_none());

        // 清空会话消息
        db.clear_conversation_messages("c1").unwrap();
        assert!(db.list_messages("c1", 10).unwrap().is_empty());
    }

    #[test]
    fn friends_groups_blacks_replace_and_list() {
        let db = LocalDb::open(":memory:").unwrap();

        db.replace_friends(&[
            StoredFriend {
                user_id: "u2".into(),
                nickname: "Bob".into(),
                face_url: "".into(),
                remark: "bestie".into(),
            },
            StoredFriend {
                user_id: "u1".into(),
                nickname: "Alice".into(),
                face_url: "".into(),
                remark: "".into(),
            },
        ])
        .unwrap();
        let friends = db.list_friends().unwrap();
        assert_eq!(friends.len(), 2);
        assert_eq!(friends[0].user_id, "u1");

        // 全量替换应覆盖旧数据
        db.replace_friends(&[StoredFriend {
            user_id: "u3".into(),
            nickname: "Carol".into(),
            face_url: "".into(),
            remark: "".into(),
        }])
        .unwrap();
        let friends2 = db.list_friends().unwrap();
        assert_eq!(friends2.len(), 1);
        assert_eq!(friends2[0].user_id, "u3");

        db.replace_groups(&[StoredGroup {
            group_id: "g1".into(),
            group_name: "Rust Team".into(),
            face_url: "".into(),
            member_count: 12,
            owner_user_id: "u1".into(),
            notification: "".into(),
        }])
        .unwrap();
        let groups = db.list_groups().unwrap();
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].member_count, 12);

        db.replace_blacks(&[StoredBlack {
            user_id: "u9".into(),
            nickname: "Spam".into(),
            face_url: "".into(),
            create_time: 999,
        }])
        .unwrap();
        let blacks = db.list_blacks().unwrap();
        assert_eq!(blacks.len(), 1);
        assert_eq!(blacks[0].user_id, "u9");
    }

    #[test]
    fn incremental_sync_and_group_members() {
        let db = LocalDb::open(":memory:").unwrap();

        let ver = db.get_version_sync("friends", "u1").unwrap();
        assert_eq!(ver.version, 0);
        assert!(ver.version_id.is_empty());

        db.upsert_version_sync("friends", "u1", "v_abc", 10)
            .unwrap();
        let ver2 = db.get_version_sync("friends", "u1").unwrap();
        assert_eq!(ver2.version_id, "v_abc");
        assert_eq!(ver2.version, 10);

        db.upsert_friends(&[
            StoredFriend {
                user_id: "f1".into(),
                nickname: "A".into(),
                face_url: "".into(),
                remark: "".into(),
            },
            StoredFriend {
                user_id: "f2".into(),
                nickname: "B".into(),
                face_url: "".into(),
                remark: "".into(),
            },
        ])
        .unwrap();
        db.delete_friends(&["f1".into()]).unwrap();
        let friends = db.list_friends().unwrap();
        assert_eq!(friends.len(), 1);
        assert_eq!(friends[0].user_id, "f2");

        db.replace_group_members(
            "g1",
            &[
                StoredGroupMember {
                    group_id: "g1".into(),
                    user_id: "u1".into(),
                    role_level: 100,
                    join_time: 10,
                    nickname: "Owner".into(),
                    face_url: "".into(),
                    mute_end_time: 0,
                },
                StoredGroupMember {
                    group_id: "g1".into(),
                    user_id: "u2".into(),
                    role_level: 20,
                    join_time: 20,
                    nickname: "Member".into(),
                    face_url: "".into(),
                    mute_end_time: 0,
                },
            ],
        )
        .unwrap();
        let members = db.list_group_members("g1").unwrap();
        assert_eq!(members.len(), 2);
        assert_eq!(members[0].user_id, "u1");
    }

    #[test]
    fn friend_and_group_requests_and_member_incremental() {
        let db = LocalDb::open(":memory:").unwrap();

        db.upsert_group_members(&[StoredGroupMember {
            group_id: "g1".into(),
            user_id: "u1".into(),
            role_level: 60,
            join_time: 100,
            nickname: "Admin".into(),
            face_url: "".into(),
            mute_end_time: 0,
        }])
        .unwrap();
        db.upsert_group_members(&[StoredGroupMember {
            group_id: "g1".into(),
            user_id: "u2".into(),
            role_level: 20,
            join_time: 200,
            nickname: "User2".into(),
            face_url: "".into(),
            mute_end_time: 0,
        }])
        .unwrap();
        db.delete_group_members("g1", &["u2".into()]).unwrap();
        let members = db.list_group_members("g1").unwrap();
        assert_eq!(members.len(), 1);
        assert_eq!(members[0].user_id, "u1");

        db.replace_friend_requests(&[StoredFriendRequest {
            from_user_id: "u2".into(),
            from_nickname: "Bob".into(),
            from_face_url: "".into(),
            to_user_id: "u1".into(),
            to_nickname: "Alice".into(),
            to_face_url: "".into(),
            handle_result: 0,
            req_msg: "hi".into(),
            create_time: 500,
            handle_msg: "".into(),
            handle_time: 0,
        }])
        .unwrap();
        let f_reqs = db.list_friend_requests().unwrap();
        assert_eq!(f_reqs.len(), 1);
        assert_eq!(f_reqs[0].req_msg, "hi");

        db.replace_group_requests(&[StoredGroupRequest {
            group_id: "g1".into(),
            group_name: "Rust".into(),
            group_face_url: "".into(),
            user_id: "u3".into(),
            nickname: "Carol".into(),
            user_face_url: "".into(),
            handle_result: 0,
            req_msg: "join".into(),
            handle_msg: "".into(),
            req_time: 600,
            handle_time: 0,
        }])
        .unwrap();
        let g_reqs = db.list_group_requests().unwrap();
        assert_eq!(g_reqs.len(), 1);
        assert_eq!(g_reqs[0].user_id, "u3");
    }

    #[test]
    fn hide_delete_private_and_total_unread() {
        let db = LocalDb::open(":memory:").unwrap();
        db.upsert_conversation(
            &StoredConversation {
                conversation_id: "c1".into(),
                conversation_type: 1,
                peer_id: "u1".into(),
                latest_msg: "hi".into(),
                latest_msg_content_type: 101,
                latest_msg_send_time: 100,
                ..Default::default()
            },
            3,
        )
        .unwrap();
        db.upsert_conversation(
            &StoredConversation {
                conversation_id: "c2".into(),
                conversation_type: 1,
                peer_id: "u2".into(),
                latest_msg: "yo".into(),
                latest_msg_content_type: 101,
                latest_msg_send_time: 200,
                ..Default::default()
            },
            5,
        )
        .unwrap();

        assert_eq!(db.get_total_unread_msg_count().unwrap(), 8);

        // 隐藏 c1 后列表只剩 c2，总未读数只算 c2
        db.hide_conversation("c1").unwrap();
        assert_eq!(db.list_conversations().unwrap().len(), 1);
        assert_eq!(db.get_total_unread_msg_count().unwrap(), 5);

        // 阅后即焚设置
        db.set_conversation_private_chat("c2", true, 60).unwrap();
        let c2 = &db.list_conversations().unwrap()[0];
        assert!(c2.is_private_chat);
        assert_eq!(c2.burn_duration, 60);

        // 彻底删除 c2
        db.delete_conversation("c2").unwrap();
        assert!(db.list_conversations().unwrap().is_empty());
        assert_eq!(db.get_total_unread_msg_count().unwrap(), 0);
    }

    #[test]
    fn users_cache_and_conversation_split_search_reset() {
        let db = LocalDb::open(":memory:").unwrap();

        db.upsert_users_cache(&[StoredUser {
            user_id: "u1".into(),
            nickname: "Alice".into(),
            face_url: "https://a.png".into(),
            ex: "".into(),
            global_recv_msg_opt: 0,
        }])
        .unwrap();
        let cached = db.get_users_cache(&["u1".into(), "u2".into()]).unwrap();
        assert_eq!(cached.len(), 1);
        assert_eq!(cached[0].nickname, "Alice");

        let c1 = db.get_one_conversation("si_u1_u2", 1, "u2").unwrap();
        assert_eq!(c1.peer_id, "u2");
        db.get_one_conversation("sg_g1", 3, "g1").unwrap();

        let split = db.list_conversations_split(0, 1).unwrap();
        assert_eq!(split.len(), 1);

        let hits = db.search_conversations("g1").unwrap();
        assert_eq!(hits.len(), 1);

        db.reset_conversation_group_at_type("sg_g1").unwrap();
        db.delete_all_conversations().unwrap();
        assert!(db.list_conversations().unwrap().is_empty());
    }

    #[test]
    fn friend_and_group_page_search_and_member_filters() {
        let db = LocalDb::open(":memory:").unwrap();
        db.replace_friends(&[
            StoredFriend {
                user_id: "u1".into(),
                nickname: "Alice".into(),
                face_url: "".into(),
                remark: "boss".into(),
            },
            StoredFriend {
                user_id: "u2".into(),
                nickname: "Bob".into(),
                face_url: "".into(),
                remark: "".into(),
            },
        ])
        .unwrap();
        assert_eq!(db.list_friends_page(0, 1).unwrap().len(), 1);
        assert_eq!(db.search_friends("boss").unwrap().len(), 1);

        db.replace_groups(&[StoredGroup {
            group_id: "g1".into(),
            group_name: "OpenIM Rust".into(),
            face_url: "".into(),
            member_count: 5,
            owner_user_id: "u1".into(),
            notification: "".into(),
        }])
        .unwrap();
        assert!(db.is_joined_group("g1").unwrap());
        assert!(!db.is_joined_group("g2").unwrap());
        assert_eq!(db.list_groups_page(0, 10).unwrap().len(), 1);
        assert_eq!(db.search_groups("Rust").unwrap().len(), 1);

        db.replace_group_members(
            "g1",
            &[
                StoredGroupMember {
                    group_id: "g1".into(),
                    user_id: "u1".into(),
                    role_level: 100,
                    join_time: 100,
                    nickname: "Owner".into(),
                    face_url: "".into(),
                    mute_end_time: 0,
                },
                StoredGroupMember {
                    group_id: "g1".into(),
                    user_id: "u2".into(),
                    role_level: 20,
                    join_time: 200,
                    nickname: "Member".into(),
                    face_url: "".into(),
                    mute_end_time: 0,
                },
            ],
        )
        .unwrap();
        assert_eq!(db.list_group_owner_and_admin("g1").unwrap().len(), 1);
        assert_eq!(
            db.search_group_members("g1", "Mem", 0, 10).unwrap().len(),
            1
        );
        assert_eq!(
            db.list_group_members_by_join_time("g1", 150, 250, 0, 10)
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            db.get_users_in_group("g1", &["u1".into(), "u9".into()])
                .unwrap(),
            vec!["u1".to_string()]
        );
    }

    #[test]
    fn sending_messages_advanced_search_and_local_ex() {
        let db = LocalDb::open(":memory:").unwrap();

        let draft = StoredMessage {
            conversation_id: "si_u1_u2".into(),
            seq: 0,
            server_msg_id: "".into(),
            client_msg_id: "cm_1".into(),
            send_id: "u1".into(),
            content_type: 101,
            content: r#"{"content":"hello"}"#.into(),
            send_time: 1000,
            status: 1,
            local_ex: "".into(),
        };
        db.insert_sending_message(&draft, "u2", "", 1).unwrap();
        db.update_sending_message_status("cm_1", 3).unwrap();
        db.remove_sending_message("cm_1").unwrap();

        db.insert_local_message(
            &StoredMessage {
                conversation_id: "si_u1_u2".into(),
                seq: 1,
                server_msg_id: "srv_1".into(),
                client_msg_id: "cm_1".into(),
                send_id: "u1".into(),
                content_type: 101,
                content: r#"{"content":"hello world"}"#.into(),
                send_time: 1000,
                status: 2,
                local_ex: "".into(),
            },
            "u2",
        )
        .unwrap();
        db.set_message_local_ex("si_u1_u2", 1, r#"{"pinned":true}"#)
            .unwrap();

        let found = db.find_message_list("si_u1_u2", &["cm_1".into()]).unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].local_ex, r#"{"pinned":true}"#);

        let rev = db.list_messages_reverse("si_u1_u2", 0, 10).unwrap();
        assert_eq!(rev.len(), 1);

        let adv = db
            .search_local_messages_advanced(
                Some("si_u1_u2"),
                &["hello".into()],
                &[101],
                500,
                1500,
                0,
                10,
            )
            .unwrap();
        assert_eq!(adv.len(), 1);
    }
}
