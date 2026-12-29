use openim_core::db::{
    StoredConversation, StoredFriend, StoredGroup, StoredGroupMember, StoredMessage,
};
use openim_core::http::{
    FriendRequestInfo, GroupMemberProfile, GroupProfile, GroupRequestInfo, UserProfile,
};

/// 暴露给 Flutter 的消息结构（纯值类型，FRB 会自动生成对应的 Dart class）
pub struct FfiMessage {
    pub conversation_id: String,
    pub seq: i64,
    pub server_msg_id: String,
    pub client_msg_id: String,
    pub send_id: String,
    pub content_type: i32,
    pub content: String,
    pub send_time: i64,
    pub status: i32,
    pub local_ex: String,
}

impl From<StoredMessage> for FfiMessage {
    fn from(m: StoredMessage) -> Self {
        Self {
            conversation_id: m.conversation_id,
            seq: m.seq,
            server_msg_id: m.server_msg_id,
            client_msg_id: m.client_msg_id,
            send_id: m.send_id,
            content_type: m.content_type,
            content: m.content,
            send_time: m.send_time,
            status: m.status,
            local_ex: m.local_ex,
        }
    }
}

/// 两段式发送：Create*Message 返回的草稿消息
pub struct FfiDraftMessage {
    pub client_msg_id: String,
    pub content_type: i32,
    pub content: String,
    pub send_time: i64,
}

/// 离线推送参数
pub struct FfiOfflinePushInfo {
    pub title: String,
    pub desc: String,
    pub ex: String,
    pub ios_push_sound: String,
    pub ios_badge_count: bool,
    pub signal_info: String,
}

/// 高级历史消息查询结果
pub struct FfiAdvancedHistoryResult {
    pub message_list: Vec<FfiMessage>,
    pub last_min_seq: i64,
    pub is_end: bool,
}

pub struct FfiConversation {
    pub conversation_id: String,
    pub conversation_type: i32,
    pub peer_id: String,
    pub peer_nickname: String,
    pub peer_face_url: String,
    pub latest_msg: String,
    pub latest_msg_content_type: i32,
    pub latest_msg_send_time: i64,
    pub unread_count: i64,
    pub is_pinned: bool,
    pub recv_msg_opt: i32,
    pub draft_text: String,
    pub draft_text_time: i64,
    pub is_private_chat: bool,
    pub burn_duration: i32,
    pub group_at_type: i32,
}

/// 暴露给 Flutter 的用户在线状态
pub struct FfiUserStatus {
    pub user_id: String,
    pub status: i32, // 0=离线, 1=在线
    pub platform_ids: Vec<i32>,
}

/// 暴露给 Flutter 的会话免打扰状态项
pub struct FfiConvRecvOpt {
    pub conversation_id: String,
    pub recv_msg_opt: i32,
}

pub struct FfiFriend {
    pub user_id: String,
    pub nickname: String,
    pub face_url: String,
    pub remark: String,
}

/// 暴露给 Flutter 的用户资料
pub struct FfiUserProfile {
    pub user_id: String,
    pub nickname: String,
    pub face_url: String,
    pub ex: String,
    pub global_recv_msg_opt: i32,
}

impl From<UserProfile> for FfiUserProfile {
    fn from(u: UserProfile) -> Self {
        Self {
            user_id: u.user_id,
            nickname: u.nickname,
            face_url: u.face_url,
            ex: u.ex,
            global_recv_msg_opt: u.global_recv_msg_opt,
        }
    }
}

/// 暴露给 Flutter 的好友申请记录
pub struct FfiFriendApplication {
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

impl From<FriendRequestInfo> for FfiFriendApplication {
    fn from(r: FriendRequestInfo) -> Self {
        Self {
            from_user_id: r.from_user_id,
            from_nickname: r.from_nickname,
            from_face_url: r.from_face_url,
            to_user_id: r.to_user_id,
            to_nickname: r.to_nickname,
            to_face_url: r.to_face_url,
            handle_result: r.handle_result,
            req_msg: r.req_msg,
            create_time: r.create_time,
            handle_msg: r.handle_msg,
            handle_time: r.handle_time,
        }
    }
}

/// 暴露给 Flutter 的黑名单用户信息
pub struct FfiBlackInfo {
    pub user_id: String,
    pub nickname: String,
    pub face_url: String,
    pub create_time: i64,
}

/// 暴露给 Flutter 的群组信息
pub struct FfiGroup {
    pub group_id: String,
    pub group_name: String,
    pub face_url: String,
    pub member_count: u32,
    pub owner_user_id: String,
    pub notification: String,
    pub status: i32,
}

impl From<GroupProfile> for FfiGroup {
    fn from(g: GroupProfile) -> Self {
        Self {
            group_id: g.group_id,
            group_name: g.group_name,
            face_url: g.face_url,
            member_count: g.member_count,
            owner_user_id: g.owner_user_id,
            notification: g.notification,
            status: g.status,
        }
    }
}

/// 暴露给 Flutter 的群成员信息
pub struct FfiGroupMember {
    pub group_id: String,
    pub user_id: String,
    pub role_level: i32,
    pub join_time: i64,
    pub nickname: String,
    pub face_url: String,
    pub mute_end_time: i64,
    pub join_source: i32,
    pub inviter_user_id: String,
}

impl From<GroupMemberProfile> for FfiGroupMember {
    fn from(m: GroupMemberProfile) -> Self {
        Self {
            group_id: m.group_id,
            user_id: m.user_id,
            role_level: m.role_level,
            join_time: m.join_time,
            nickname: m.nickname,
            face_url: m.face_url,
            mute_end_time: m.mute_end_time,
            join_source: m.join_source,
            inviter_user_id: m.inviter_user_id,
        }
    }
}

/// 暴露给 Flutter 的进群申请记录
pub struct FfiGroupApplication {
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

impl From<GroupRequestInfo> for FfiGroupApplication {
    fn from(r: GroupRequestInfo) -> Self {
        Self {
            group_id: r.group_id,
            group_name: r.group_name,
            group_face_url: r.group_face_url,
            user_id: r.user_id,
            nickname: r.nickname,
            user_face_url: r.user_face_url,
            handle_result: r.handle_result,
            req_msg: r.req_msg,
            handle_msg: r.handle_msg,
            req_time: r.req_time,
            handle_time: r.handle_time,
        }
    }
}

impl From<StoredConversation> for FfiConversation {
    fn from(c: StoredConversation) -> Self {
        Self {
            conversation_id: c.conversation_id,
            conversation_type: c.conversation_type,
            peer_id: c.peer_id,
            peer_nickname: String::new(),
            peer_face_url: String::new(),
            latest_msg: c.latest_msg,
            latest_msg_content_type: c.latest_msg_content_type,
            latest_msg_send_time: c.latest_msg_send_time,
            unread_count: c.unread_count,
            is_pinned: c.is_pinned,
            recv_msg_opt: c.recv_msg_opt,
            draft_text: c.draft_text,
            draft_text_time: c.draft_text_time,
            is_private_chat: c.is_private_chat,
            burn_duration: c.burn_duration,
            group_at_type: c.group_at_type,
        }
    }
}

/// 暴露给 Flutter 的事件枚举（FRB 会自动生成 Dart sealed class）
pub enum FfiEvent {
    Connected,
    Disconnected { reason: String },
    KickedOffline,
    UserTokenExpired,
    NewMessage { msg: FfiMessage },
    MsgRevoked { conversation_id: String, seq: i64 },
    FriendChanged { content_type: i32, detail: String },
    GroupChanged { content_type: i32, detail: String },
    Notification { content_type: i32, detail: String },
    UserOnlineStatusChanged { user_id: String, platform_ids: Vec<i32> },
    UploadProgress { client_msg_id: String, progress: i32 },
    StreamMsg {
        conversation_id: String,
        client_msg_id: String,
        start_index: i64,
        packets: Vec<String>,
        end: bool,
    },
}


pub(crate) fn stored_friend_to_ffi(f: StoredFriend) -> FfiFriend {
    FfiFriend {
        user_id: f.user_id,
        nickname: f.nickname,
        face_url: f.face_url,
        remark: f.remark,
    }
}

pub(crate) fn stored_group_to_ffi(g: StoredGroup) -> FfiGroup {
    FfiGroup {
        group_id: g.group_id,
        group_name: g.group_name,
        face_url: g.face_url,
        member_count: g.member_count,
        owner_user_id: g.owner_user_id,
        notification: g.notification,
        status: 0,
    }
}

pub(crate) fn stored_member_to_ffi(m: StoredGroupMember) -> FfiGroupMember {
    FfiGroupMember {
        group_id: m.group_id,
        user_id: m.user_id,
        role_level: m.role_level,
        join_time: m.join_time,
        nickname: m.nickname,
        face_url: m.face_url,
        mute_end_time: m.mute_end_time,
        join_source: 0,
        inviter_user_id: String::new(),
    }
}
