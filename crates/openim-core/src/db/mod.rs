pub mod contact;
pub mod conversation;
pub mod message;

use std::sync::Mutex;

use anyhow::Result;
use rusqlite::{params, Connection, OptionalExtension};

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

pub(super) fn row_to_stored_message(row: &rusqlite::Row<'_>) -> rusqlite::Result<StoredMessage> {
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
    fn lock_conn(&self) -> Result<std::sync::MutexGuard<'_, Connection>> {
        self.conn
            .lock()
            .map_err(|e| anyhow::anyhow!("sqlite mutex poisoned: {e}"))
    }

    /// 打开数据库并初始化表结构、索引与增量列迁移
    pub fn open(path: &str) -> Result<Self> {
        let mut conn = Connection::open(path)?;
        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            PRAGMA busy_timeout = 5000;
            ",
        )?;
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
            CREATE INDEX IF NOT EXISTS idx_local_messages_client_msg_id
                ON local_messages(client_msg_id);
            CREATE INDEX IF NOT EXISTS idx_local_messages_burn_deadline
                ON local_messages(conversation_id, seq)
                WHERE local_ex LIKE '%burnDeadlineMs%';
            CREATE INDEX IF NOT EXISTS idx_local_conversations_sort
                ON local_conversations(is_pinned, latest_msg_send_time);
            ",
        )?;

        run_migrations(&mut conn)?;
        let db = Self {
            conn: Mutex::new(conn),
        };
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        if now_ms > 0 {
            let _ = db.cleanup_expired_burn_messages(now_ms);
        }
        Ok(db)
    }

    /// 读取指定文件哈希的分片上传断点（复用 local_version_sync，零 schema 变更）
    pub fn get_upload_checkpoint(
        &self,
        file_hash: &str,
    ) -> Result<Option<(String, u64, String, Vec<i32>)>> {
        let conn = self.lock_conn()?;
        let row: Option<String> = conn
            .query_row(
                "SELECT version_id FROM local_version_sync
                 WHERE table_name = 'upload_resume' AND entity_id = ?1",
                params![file_hash],
                |r| r.get(0),
            )
            .optional()?;
        let Some(raw) = row else {
            return Ok(None);
        };
        let Ok(v) = serde_json::from_str::<serde_json::Value>(&raw) else {
            return Ok(None);
        };
        let upload_id = v
            .get("uploadID")
            .and_then(|x| x.as_str())
            .unwrap_or_default()
            .to_string();
        let part_size = v.get("partSize").and_then(|x| x.as_u64()).unwrap_or(0);
        let obj_name = v
            .get("objName")
            .and_then(|x| x.as_str())
            .unwrap_or_default()
            .to_string();
        let done_parts = v
            .get("doneParts")
            .and_then(|x| x.as_array())
            .map(|arr| {
                arr.iter()
                    .filter_map(|i| i.as_i64().map(|n| n as i32))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        if upload_id.is_empty() || part_size == 0 {
            return Ok(None);
        }
        Ok(Some((upload_id, part_size, obj_name, done_parts)))
    }

    /// 保存指定文件哈希的分片上传断点
    pub fn save_upload_checkpoint(
        &self,
        file_hash: &str,
        upload_id: &str,
        part_size: u64,
        obj_name: &str,
        done_parts: &[i32],
    ) -> Result<()> {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as i64)
            .unwrap_or(0);
        let payload = serde_json::json!({
            "uploadID": upload_id,
            "partSize": part_size,
            "objName": obj_name,
            "doneParts": done_parts,
        })
        .to_string();
        let conn = self.lock_conn()?;
        conn.execute(
            "INSERT INTO local_version_sync (table_name, entity_id, version_id, version)
             VALUES ('upload_resume', ?1, ?2, ?3)
             ON CONFLICT(table_name, entity_id)
             DO UPDATE SET version_id = excluded.version_id, version = excluded.version",
            params![file_hash, payload, now_ms],
        )?;
        Ok(())
    }

    /// 清理指定文件哈希的分片上传断点
    pub fn delete_upload_checkpoint(&self, file_hash: &str) -> Result<()> {
        let conn = self.lock_conn()?;
        conn.execute(
            "DELETE FROM local_version_sync
             WHERE table_name = 'upload_resume' AND entity_id = ?1",
            params![file_hash],
        )?;
        Ok(())
    }
}

const DB_SCHEMA_VERSION: i64 = 1;

/// 基于 `PRAGMA user_version` 管理数据库版本迁移（未上线前以 v1 作为初始基线）
fn run_migrations(conn: &mut Connection) -> Result<()> {
    let current_version: i64 = conn.query_row("PRAGMA user_version", [], |row| row.get(0))?;
    if current_version >= DB_SCHEMA_VERSION {
        return Ok(());
    }

    let tx = conn.transaction()?;
    if current_version < 1 {
        // v1 基线表结构已由上方 CREATE TABLE IF NOT EXISTS 创建；
        // 后续上线后的表结构变更请递增 DB_SCHEMA_VERSION 并追加 `if current_version < N { ... }`。
    }
    tx.execute_batch(&format!("PRAGMA user_version = {DB_SCHEMA_VERSION};"))?;
    tx.commit()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use openim_protocol::openim::sdkws::MsgData;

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
        let user_ver: i64 = db
            .lock_conn()
            .unwrap()
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(user_ver, DB_SCHEMA_VERSION);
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

        // 删除单条消息（通过统一 delete_messages 接口）
        db.delete_messages("c1", &[4], &[]).unwrap();
        assert!(db.get_message_by_seq("c1", 4).unwrap().is_none());
        // 批量删除多条消息，验证不影响其余消息
        db.delete_messages("c1", &[1, 3], &[]).unwrap();
        assert!(db.get_message_by_seq("c1", 1).unwrap().is_none());
        assert!(db.get_message_by_seq("c1", 3).unwrap().is_none());
        assert!(db.get_message_by_seq("c1", 2).unwrap().is_some());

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

        // 验证按 client_msg_id 删除 seq == 0 的发送失败消息与本地消息
        let failed_a = StoredMessage {
            conversation_id: "si_u1_u2".into(),
            seq: 0,
            server_msg_id: "".into(),
            client_msg_id: "cm_fail_a".into(),
            send_id: "u1".into(),
            content_type: 101,
            content: r#"{"content":"fail a"}"#.into(),
            send_time: 1010,
            status: 3,
            local_ex: "".into(),
        };
        let failed_b = StoredMessage {
            client_msg_id: "cm_fail_b".into(),
            content: r#"{"content":"fail b"}"#.into(),
            send_time: 1020,
            ..failed_a.clone()
        };
        db.insert_sending_message(&failed_a, "u2", "", 1).unwrap();
        db.insert_sending_message(&failed_b, "u2", "", 1).unwrap();
        db.insert_local_message(&failed_a, "u2").unwrap();
        db.delete_messages("si_u1_u2", &[], &["cm_fail_a".into()])
            .unwrap();
        let remaining_sending = db.list_sending_messages("si_u1_u2").unwrap();
        assert_eq!(remaining_sending.len(), 1);
        assert_eq!(remaining_sending[0].client_msg_id, "cm_fail_b");
        assert!(db
            .list_messages("si_u1_u2", 10)
            .unwrap()
            .into_iter()
            .all(|m| m.client_msg_id != "cm_fail_a"));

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

    #[test]
    fn test_upload_checkpoint_crud() {
        let db = LocalDb::open(":memory:").unwrap();
        assert!(db.get_upload_checkpoint("hash_1").unwrap().is_none());

        db.save_upload_checkpoint("hash_1", "uid_a", 5 * 1024 * 1024, "u1/a.mp4", &[1, 2])
            .unwrap();
        let cp = db.get_upload_checkpoint("hash_1").unwrap().unwrap();
        assert_eq!(cp.0, "uid_a");
        assert_eq!(cp.1, 5 * 1024 * 1024);
        assert_eq!(cp.2, "u1/a.mp4");
        assert_eq!(cp.3, vec![1, 2]);

        db.save_upload_checkpoint("hash_1", "uid_a", 5 * 1024 * 1024, "u1/a.mp4", &[1, 2, 3])
            .unwrap();
        let cp = db.get_upload_checkpoint("hash_1").unwrap().unwrap();
        assert_eq!(cp.3, vec![1, 2, 3]);

        db.delete_upload_checkpoint("hash_1").unwrap();
        assert!(db.get_upload_checkpoint("hash_1").unwrap().is_none());
    }
}
