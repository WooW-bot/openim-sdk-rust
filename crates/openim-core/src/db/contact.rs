use anyhow::Result;
use rusqlite::{OptionalExtension, params};

use super::{
    LocalDb, StoredBlack, StoredFriend, StoredFriendRequest, StoredGroup, StoredGroupMember,
    StoredGroupRequest, StoredUser, VersionSyncRecord,
};

impl LocalDb {
    pub fn replace_friends(&self, friends: &[StoredFriend]) -> Result<()> {
        let mut conn = self.lock_conn()?;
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
        let conn = self.lock_conn()?;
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
        let mut conn = self.lock_conn()?;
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
        let conn = self.lock_conn()?;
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
        let mut conn = self.lock_conn()?;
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
        let conn = self.lock_conn()?;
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
        let mut conn = self.lock_conn()?;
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
        let mut conn = self.lock_conn()?;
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
        let mut conn = self.lock_conn()?;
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
        let mut conn = self.lock_conn()?;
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
        let mut conn = self.lock_conn()?;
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
        let conn = self.lock_conn()?;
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
        let conn = self.lock_conn()?;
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
        let conn = self.lock_conn()?;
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
        let mut conn = self.lock_conn()?;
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
        let mut conn = self.lock_conn()?;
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
        let mut conn = self.lock_conn()?;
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
        let conn = self.lock_conn()?;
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
        let mut conn = self.lock_conn()?;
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


    pub fn upsert_users_cache(&self, users: &[StoredUser]) -> Result<()> {
        if users.is_empty() {
            return Ok(());
        }
        let mut conn = self.lock_conn()?;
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
        let conn = self.lock_conn()?;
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
        let conn = self.lock_conn()?;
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
        let conn = self.lock_conn()?;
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
        let conn = self.lock_conn()?;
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
        let conn = self.lock_conn()?;
        let exists: i64 = conn.query_row(
            "SELECT COUNT(1) FROM local_groups WHERE group_id = ?1",
            params![group_id],
            |r| r.get(0),
        )?;
        Ok(exists > 0)
    }

    /// 按关键词搜索本地群组（匹配 group_id / group_name）
    pub fn search_groups(&self, keyword: &str) -> Result<Vec<StoredGroup>> {
        let conn = self.lock_conn()?;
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
        let conn = self.lock_conn()?;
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
        let conn = self.lock_conn()?;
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
        let conn = self.lock_conn()?;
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
        let conn = self.lock_conn()?;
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
        let conn = self.lock_conn()?;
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
