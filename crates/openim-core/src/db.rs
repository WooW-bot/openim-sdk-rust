use std::sync::Mutex;

use anyhow::Result;
use openim_protocol::openim::sdkws::MsgData;
use rusqlite::{Connection, OptionalExtension, params};

/// 本地 SQLite 存储封装（用 Mutex 包装以支持多线程安全访问）
pub struct LocalDb {
    conn: Mutex<Connection>,
}

/// 从本地库查出来的消息结构（用于打印或返回给上层 UI）
#[derive(Debug, Clone)]
pub struct StoredMessage {
    pub conversation_id: String,
    pub seq: i64,
    pub server_msg_id: String,
    pub send_id: String,
    pub content_type: i32,
    pub content: String,
    pub send_time: i64,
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
}

/// 本地缓存的黑名单结构
#[derive(Debug, Clone)]
pub struct StoredBlack {
    pub user_id: String,
    pub nickname: String,
    pub face_url: String,
    pub create_time: i64,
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
                PRIMARY KEY (conversation_id, seq)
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
                recv_msg_opt INTEGER NOT NULL DEFAULT 0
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
                member_count INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS local_blacks (
                user_id TEXT PRIMARY KEY,
                nickname TEXT NOT NULL,
                face_url TEXT NOT NULL,
                create_time INTEGER NOT NULL DEFAULT 0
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
        Ok(Self {
            conn: Mutex::new(conn),
        })
    }

    /// 更新或插入会话摘要，并累加未读数（只在新消息时间戳 >= 当前记录时更新摘要）
    pub fn upsert_conversation(&self, conv: &StoredConversation, unread_delta: i64) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO local_conversations
             (conversation_id, conversation_type, peer_id, latest_msg, latest_msg_content_type, latest_msg_send_time, unread_count)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(conversation_id) DO UPDATE SET
               latest_msg = CASE
                 WHEN excluded.latest_msg_send_time >= local_conversations.latest_msg_send_time
                 THEN excluded.latest_msg ELSE local_conversations.latest_msg END,
               latest_msg_content_type = CASE
                 WHEN excluded.latest_msg_send_time >= local_conversations.latest_msg_send_time
                 THEN excluded.latest_msg_content_type ELSE local_conversations.latest_msg_content_type END,
               latest_msg_send_time = MAX(local_conversations.latest_msg_send_time, excluded.latest_msg_send_time),
               unread_count = local_conversations.unread_count + excluded.unread_count",
            params![
                conv.conversation_id,
                conv.conversation_type,
                conv.peer_id,
                conv.latest_msg,
                conv.latest_msg_content_type,
                conv.latest_msg_send_time,
                unread_delta,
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
                    is_pinned, recv_msg_opt
             FROM local_conversations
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

    /// 查询某会话本地最近的 limit 条消息
    pub fn list_messages(&self, conversation_id: &str, limit: i64) -> Result<Vec<StoredMessage>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT conversation_id, seq, server_msg_id, send_id, content_type, content, send_time
             FROM local_messages
             WHERE conversation_id = ?1
             ORDER BY seq DESC
             LIMIT ?2",
        )?;
        let rows = stmt.query_map(params![conversation_id, limit], |row| {
            Ok(StoredMessage {
                conversation_id: row.get(0)?,
                seq: row.get(1)?,
                server_msg_id: row.get(2)?,
                send_id: row.get(3)?,
                content_type: row.get(4)?,
                content: row.get(5)?,
                send_time: row.get(6)?,
            })
        })?;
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
            "SELECT conversation_id, seq, server_msg_id, send_id, content_type, content, send_time
             FROM local_messages
             WHERE conversation_id = ?1 AND seq = ?2
             LIMIT 1",
        )?;
        let mut rows = stmt.query_map(params![conversation_id, seq], |row| {
            Ok(StoredMessage {
                conversation_id: row.get(0)?,
                seq: row.get(1)?,
                server_msg_id: row.get(2)?,
                send_id: row.get(3)?,
                content_type: row.get(4)?,
                content: row.get(5)?,
                send_time: row.get(6)?,
            })
        })?;
        match rows.next() {
            Some(row) => Ok(Some(row?)),
            None => Ok(None),
        }
    }

    /// 分页查询历史消息（start_seq <= 0 时从最新消息开始；否则查 seq < start_seq 的消息）
    pub fn list_messages_before(
        &self,
        conversation_id: &str,
        start_seq: i64,
        limit: i64,
    ) -> Result<Vec<StoredMessage>> {
        if start_seq <= 0 {
            return self.list_messages(conversation_id, limit);
        }
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn.prepare(
            "SELECT conversation_id, seq, server_msg_id, send_id, content_type, content, send_time
             FROM local_messages
             WHERE conversation_id = ?1 AND seq < ?2
             ORDER BY seq DESC
             LIMIT ?3",
        )?;
        let rows = stmt.query_map(params![conversation_id, start_seq, limit], |row| {
            Ok(StoredMessage {
                conversation_id: row.get(0)?,
                seq: row.get(1)?,
                server_msg_id: row.get(2)?,
                send_id: row.get(3)?,
                content_type: row.get(4)?,
                content: row.get(5)?,
                send_time: row.get(6)?,
            })
        })?;
        let mut list = Vec::new();
        for item in rows {
            list.push(item?);
        }
        Ok(list)
    }

    /// 删除本地指定会话的单条消息
    pub fn delete_message(&self, conversation_id: &str, seq: i64) -> Result<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM local_messages WHERE conversation_id = ?1 AND seq = ?2",
            params![conversation_id, seq],
        )?;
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
        let map_row = |row: &rusqlite::Row<'_>| {
            Ok(StoredMessage {
                conversation_id: row.get(0)?,
                seq: row.get(1)?,
                server_msg_id: row.get(2)?,
                send_id: row.get(3)?,
                content_type: row.get(4)?,
                content: row.get(5)?,
                send_time: row.get(6)?,
            })
        };

        let mut list = Vec::new();
        if let Some(conv_id) = conversation_id {
            let mut stmt = conn.prepare(
                "SELECT conversation_id, seq, server_msg_id, send_id, content_type, content, send_time
                 FROM local_messages
                 WHERE conversation_id = ?1 AND content LIKE ?2
                 ORDER BY send_time DESC
                 LIMIT ?3",
            )?;
            let rows = stmt.query_map(params![conv_id, pattern, limit], map_row)?;
            for item in rows {
                list.push(item?);
            }
        } else {
            let mut stmt = conn.prepare(
                "SELECT conversation_id, seq, server_msg_id, send_id, content_type, content, send_time
                 FROM local_messages
                 WHERE content LIKE ?1
                 ORDER BY send_time DESC
                 LIMIT ?2",
            )?;
            let rows = stmt.query_map(params![pattern, limit], map_row)?;
            for item in rows {
                list.push(item?);
            }
        }
        Ok(list)
    }

    /// 将本地指定消息标记为已撤回（content_type = 2101）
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
                "INSERT INTO local_groups (group_id, group_name, face_url, member_count)
                 VALUES (?1, ?2, ?3, ?4)",
            )?;
            for g in groups {
                stmt.execute(params![
                    g.group_id,
                    g.group_name,
                    g.face_url,
                    g.member_count as i64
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
            "SELECT group_id, group_name, face_url, member_count FROM local_groups ORDER BY group_id ASC",
        )?;
        let rows = stmt.query_map([], |row| {
            let count: i64 = row.get(3)?;
            Ok(StoredGroup {
                group_id: row.get(0)?,
                group_name: row.get(1)?,
                face_url: row.get(2)?,
                member_count: count.max(0) as u32,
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
}
