use serde::{Deserialize, Serialize};

use crate::http::null_vec;

/// OpenIM 消息内容类型常量（与 openim-sdk-core/pkg/constant/constant.go 对齐）
pub mod content_type {
    pub const TEXT: i32 = 101;
    pub const PICTURE: i32 = 102;
    pub const SOUND: i32 = 103;
    pub const VIDEO: i32 = 104;
    pub const FILE: i32 = 105;
    pub const AT_TEXT: i32 = 106;
    pub const MERGER: i32 = 107;
    pub const CARD: i32 = 108;
    pub const LOCATION: i32 = 109;
    pub const CUSTOM: i32 = 110;
    pub const TYPING: i32 = 113;
    pub const QUOTE: i32 = 114;
    pub const FACE: i32 = 115;
    pub const ADVANCED_TEXT: i32 = 117;
    pub const MARKDOWN_TEXT: i32 = 118;
    pub const STREAM: i32 = 143;
    pub const NOTIFICATION_BEGIN: i32 = 1000;

    // 好友通知 (1201-1210)
    pub const FRIEND_APPLICATION_APPROVED: i32 = 1201;
    pub const FRIEND_APPLICATION_REJECTED: i32 = 1202;
    pub const FRIEND_APPLICATION: i32 = 1203;
    pub const FRIEND_ADDED: i32 = 1204;
    pub const FRIEND_DELETED: i32 = 1205;
    pub const FRIEND_REMARK_SET: i32 = 1206;
    pub const BLACK_ADDED: i32 = 1207;
    pub const BLACK_DELETED: i32 = 1208;
    pub const FRIEND_INFO_UPDATED: i32 = 1209;
    pub const FRIENDS_INFO_UPDATE: i32 = 1210;

    // 会话与用户通知 (1300-1399)
    pub const CONVERSATION_CHANGE: i32 = 1300;
    pub const USER_INFO_UPDATED: i32 = 1303;

    // 群通知 (1501-1520)
    pub const GROUP_CREATED: i32 = 1501;
    pub const GROUP_INFO_SET: i32 = 1502;
    pub const JOIN_GROUP_APPLICATION: i32 = 1503;
    pub const MEMBER_QUIT: i32 = 1504;
    pub const GROUP_APPLICATION_ACCEPTED: i32 = 1505;
    pub const GROUP_APPLICATION_REJECTED: i32 = 1506;
    pub const GROUP_OWNER_TRANSFERRED: i32 = 1507;
    pub const MEMBER_KICKED: i32 = 1508;
    pub const MEMBER_INVITED: i32 = 1509;
    pub const MEMBER_ENTER: i32 = 1510;
    pub const GROUP_DISMISSED: i32 = 1511;
    pub const GROUP_MEMBER_MUTED: i32 = 1512;
    pub const GROUP_MEMBER_CANCEL_MUTED: i32 = 1513;
    pub const GROUP_MUTED: i32 = 1514;
    pub const GROUP_CANCEL_MUTED: i32 = 1515;
    pub const GROUP_MEMBER_INFO_SET: i32 = 1516;
    pub const GROUP_MEMBER_SET_TO_ADMIN: i32 = 1517;
    pub const GROUP_MEMBER_SET_TO_ORDINARY: i32 = 1518;
    pub const GROUP_INFO_SET_ANNOUNCEMENT: i32 = 1519;
    pub const GROUP_INFO_SET_NAME: i32 = 1520;

    // 其他系统通知
    pub const CLEAR_CONVERSATION: i32 = 1703;
    pub const REVOKE_NOTIFICATION: i32 = 2101;
    pub const DELETE_MSGS_NOTIFICATION: i32 = 2102;
    pub const BURN_AFTER_READING: i32 = 1701;
    pub const SIGNAL_HAS_READ_RECEIPT: i32 = 2150;
    pub const HAS_READ_RECEIPT: i32 = 2200;

    pub const fn is_friend_notification(ct: i32) -> bool {
        ct >= FRIEND_APPLICATION_APPROVED && ct <= FRIENDS_INFO_UPDATE
    }

    pub const fn is_group_notification(ct: i32) -> bool {
        ct >= GROUP_CREATED && ct <= GROUP_INFO_SET_NAME
    }
    pub const STREAM_MSG_NOTIFICATION: i32 = 2500;
}

/// OpenIM 会话类型常量
pub mod session_type {
    pub const SINGLE: i32 = 1;
    pub const GROUP: i32 = 2;
    pub const SUPER_GROUP: i32 = 3;
    pub const NOTIFICATION: i32 = 4;
}

/// OpenIM 消息发送状态常量
pub mod msg_status {
    pub const SENDING: i32 = 1;
    pub const SUCCEEDED: i32 = 2;
    pub const FAILED: i32 = 3;
}

pub mod group_at_type {
    pub const AT_NORMAL: i32 = 0;
    pub const AT_ME: i32 = 1;
    pub const AT_ALL: i32 = 2;
    pub const AT_ALL_AT_ME: i32 = 3;
    pub const GROUP_NOTIFICATION: i32 = 4;
    pub const AT_ALL_TAG: &str = "AtAllTag";
}

/// 文本消息（101）
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct TextElem {
    #[serde(default)]
    pub content: String,
}

/// 图片基本信息
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct PictureBaseInfo {
    #[serde(default)]
    pub uuid: String,
    #[serde(rename = "type", default)]
    pub img_type: String,
    #[serde(default)]
    pub size: i64,
    #[serde(default)]
    pub width: i32,
    #[serde(default)]
    pub height: i32,
    #[serde(default)]
    pub url: String,
}

/// 图片消息（102）
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct PictureElem {
    #[serde(default)]
    pub source_path: String,
    #[serde(default)]
    pub source_picture: Option<PictureBaseInfo>,
    #[serde(default)]
    pub big_picture: Option<PictureBaseInfo>,
    #[serde(default)]
    pub snapshot_picture: Option<PictureBaseInfo>,
}

/// 语音消息（103）
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct SoundElem {
    #[serde(default)]
    pub uuid: String,
    #[serde(default)]
    pub sound_path: String,
    #[serde(rename = "sourceUrl", default)]
    pub source_url: String,
    #[serde(default)]
    pub data_size: i64,
    #[serde(default)]
    pub duration: i64,
    #[serde(default)]
    pub sound_type: String,
}

/// 视频消息（104）
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct VideoElem {
    #[serde(default)]
    pub video_path: String,
    #[serde(rename = "videoUUID", default)]
    pub video_uuid: String,
    #[serde(rename = "videoUrl", default)]
    pub video_url: String,
    #[serde(default)]
    pub video_type: String,
    #[serde(default)]
    pub video_size: i64,
    #[serde(default)]
    pub duration: i64,
    #[serde(default)]
    pub snapshot_path: String,
    #[serde(rename = "snapshotUUID", default)]
    pub snapshot_uuid: String,
    #[serde(default)]
    pub snapshot_size: i64,
    #[serde(rename = "snapshotUrl", default)]
    pub snapshot_url: String,
    #[serde(default)]
    pub snapshot_width: i32,
    #[serde(default)]
    pub snapshot_height: i32,
    #[serde(default)]
    pub snapshot_type: String,
}

/// 文件消息（105）
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct FileElem {
    #[serde(default)]
    pub file_path: String,
    #[serde(default)]
    pub uuid: String,
    #[serde(rename = "sourceUrl", default)]
    pub source_url: String,
    #[serde(default)]
    pub file_name: String,
    #[serde(default)]
    pub file_size: i64,
    #[serde(default)]
    pub file_type: String,
}

/// @ 用户信息
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct AtInfo {
    #[serde(rename = "atUserID", default)]
    pub at_user_id: String,
    #[serde(default)]
    pub group_nickname: String,
}

/// @ 文本消息（106）
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct AtTextElem {
    #[serde(default)]
    pub text: String,
    #[serde(default = "Vec::new", deserialize_with = "null_vec")]
    pub at_user_list: Vec<String>,
    #[serde(default = "Vec::new", deserialize_with = "null_vec")]
    pub at_users_info: Vec<AtInfo>,
    #[serde(default)]
    pub quote_message: Option<serde_json::Value>,
    #[serde(default)]
    pub is_at_self: bool,
}

/// 名片消息（108）
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct CardElem {
    #[serde(rename = "userID", default)]
    pub user_id: String,
    #[serde(default)]
    pub nickname: String,
    #[serde(rename = "faceURL", default)]
    pub face_url: String,
    #[serde(default)]
    pub ex: String,
}

/// 位置消息（109）
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct LocationElem {
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub longitude: f64,
    #[serde(default)]
    pub latitude: f64,
}

/// 自定义消息（110）
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct CustomElem {
    #[serde(default)]
    pub data: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub extension: String,
}

/// 正在输入提示（113）
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct TypingElem {
    #[serde(default)]
    pub msg_tips: String,
}

/// 引用回复中被引用消息的结构体（兼容 openim-sdk-core MsgStruct 的核心字段）
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct QuotedMsg {
    #[serde(rename = "clientMsgID", default)]
    pub client_msg_id: String,
    #[serde(rename = "serverMsgID", default)]
    pub server_msg_id: String,
    #[serde(default)]
    pub create_time: i64,
    #[serde(default)]
    pub send_time: i64,
    #[serde(default)]
    pub session_type: i32,
    #[serde(rename = "sendID", default)]
    pub send_id: String,
    #[serde(rename = "recvID", default)]
    pub recv_id: String,
    #[serde(default)]
    pub msg_from: i32,
    #[serde(default)]
    pub content_type: i32,
    #[serde(rename = "groupID", default)]
    pub group_id: String,
    #[serde(default)]
    pub content: String,
    #[serde(default)]
    pub seq: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text_elem: Option<TextElem>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub picture_elem: Option<PictureElem>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sound_elem: Option<SoundElem>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub video_elem: Option<VideoElem>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_elem: Option<FileElem>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub card_elem: Option<CardElem>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location_elem: Option<LocationElem>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom_elem: Option<CustomElem>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at_text_elem: Option<AtTextElem>,
}

/// 引用回复消息（114）
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct QuoteElem {
    #[serde(default)]
    pub text: String,
    #[serde(default)]
    pub quote_message: Option<QuotedMsg>,
}

/// 表情消息（115）
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct FaceElem {
    #[serde(default)]
    pub index: i32,
    #[serde(default)]
    pub data: String,
}

/// 合并转发消息（107）
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
#[serde(rename_all = "camelCase")]
pub struct MergeElem {
    #[serde(default)]
    pub title: String,
    #[serde(default = "Vec::new", deserialize_with = "null_vec")]
    pub abstract_list: Vec<String>,
    #[serde(default = "Vec::new", deserialize_with = "null_vec")]
    pub multi_message: Vec<QuotedMsg>,
}

/// 富文本实体（117）
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct MessageEntity {
    #[serde(rename = "type", default)]
    pub entity_type: String,
    #[serde(default)]
    pub offset: i32,
    #[serde(default)]
    pub length: i32,
    #[serde(default)]
    pub url: String,
    #[serde(default)]
    pub ex: String,
}

/// 高级文本消息（117）
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct AdvancedTextElem {
    #[serde(default)]
    pub text: String,
    #[serde(default = "Vec::new", deserialize_with = "null_vec")]
    pub message_entity_list: Vec<MessageEntity>,
}

/// 流式消息（143）
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "camelCase")]
pub struct StreamElem {
    #[serde(default)]
    pub r#type: String,
    #[serde(default)]
    pub content: String,
    #[serde(default = "Vec::new", deserialize_with = "null_vec")]
    pub packets: Vec<String>,
    #[serde(default)]
    pub end: bool,
}

/// 解析后的强类型消息内容
#[derive(Debug, Clone, PartialEq)]
pub enum MessageContent {
    Text(TextElem),
    Picture(PictureElem),
    Sound(SoundElem),
    Video(VideoElem),
    File(FileElem),
    AtText(AtTextElem),
    Merger(MergeElem),
    Card(CardElem),
    Location(LocationElem),
    Custom(CustomElem),
    Typing(TypingElem),
    Quote(Box<QuoteElem>),
    Face(FaceElem),
    AdvancedText(AdvancedTextElem),
    MarkdownText(TextElem),
    Stream(StreamElem),
    Unknown { content_type: i32, raw: String },
}

/// 根据 content_type 解析原始 JSON 字符串为强类型 `MessageContent`
pub fn parse_message_content(ct: i32, raw: &str) -> MessageContent {
    match ct {
        content_type::TEXT => serde_json::from_str::<TextElem>(raw)
            .map(MessageContent::Text)
            .unwrap_or_else(|_| MessageContent::Unknown {
                content_type: ct,
                raw: raw.to_string(),
            }),
        content_type::PICTURE => serde_json::from_str::<PictureElem>(raw)
            .map(MessageContent::Picture)
            .unwrap_or_else(|_| MessageContent::Unknown {
                content_type: ct,
                raw: raw.to_string(),
            }),
        content_type::SOUND => serde_json::from_str::<SoundElem>(raw)
            .map(MessageContent::Sound)
            .unwrap_or_else(|_| MessageContent::Unknown {
                content_type: ct,
                raw: raw.to_string(),
            }),
        content_type::VIDEO => serde_json::from_str::<VideoElem>(raw)
            .map(MessageContent::Video)
            .unwrap_or_else(|_| MessageContent::Unknown {
                content_type: ct,
                raw: raw.to_string(),
            }),
        content_type::FILE => serde_json::from_str::<FileElem>(raw)
            .map(MessageContent::File)
            .unwrap_or_else(|_| MessageContent::Unknown {
                content_type: ct,
                raw: raw.to_string(),
            }),
        content_type::AT_TEXT => serde_json::from_str::<AtTextElem>(raw)
            .map(MessageContent::AtText)
            .unwrap_or_else(|_| MessageContent::Unknown {
                content_type: ct,
                raw: raw.to_string(),
            }),
        content_type::MERGER => serde_json::from_str::<MergeElem>(raw)
            .map(MessageContent::Merger)
            .unwrap_or_else(|_| MessageContent::Unknown {
                content_type: ct,
                raw: raw.to_string(),
            }),
        content_type::CARD => serde_json::from_str::<CardElem>(raw)
            .map(MessageContent::Card)
            .unwrap_or_else(|_| MessageContent::Unknown {
                content_type: ct,
                raw: raw.to_string(),
            }),
        content_type::LOCATION => serde_json::from_str::<LocationElem>(raw)
            .map(MessageContent::Location)
            .unwrap_or_else(|_| MessageContent::Unknown {
                content_type: ct,
                raw: raw.to_string(),
            }),
        content_type::CUSTOM => serde_json::from_str::<CustomElem>(raw)
            .map(MessageContent::Custom)
            .unwrap_or_else(|_| MessageContent::Unknown {
                content_type: ct,
                raw: raw.to_string(),
            }),
        content_type::TYPING => serde_json::from_str::<TypingElem>(raw)
            .map(MessageContent::Typing)
            .unwrap_or_else(|_| MessageContent::Unknown {
                content_type: ct,
                raw: raw.to_string(),
            }),
        content_type::QUOTE => serde_json::from_str::<QuoteElem>(raw)
            .map(|e| MessageContent::Quote(Box::new(e)))
            .unwrap_or_else(|_| MessageContent::Unknown {
                content_type: ct,
                raw: raw.to_string(),
            }),
        content_type::FACE => serde_json::from_str::<FaceElem>(raw)
            .map(MessageContent::Face)
            .unwrap_or_else(|_| MessageContent::Unknown {
                content_type: ct,
                raw: raw.to_string(),
            }),
        content_type::ADVANCED_TEXT => serde_json::from_str::<AdvancedTextElem>(raw)
            .map(MessageContent::AdvancedText)
            .unwrap_or_else(|_| MessageContent::Unknown {
                content_type: ct,
                raw: raw.to_string(),
            }),
        content_type::MARKDOWN_TEXT => serde_json::from_str::<TextElem>(raw)
            .map(MessageContent::MarkdownText)
            .unwrap_or_else(|_| MessageContent::Unknown {
                content_type: ct,
                raw: raw.to_string(),
            }),
        content_type::STREAM => serde_json::from_str::<StreamElem>(raw)
            .map(MessageContent::Stream)
            .unwrap_or_else(|_| MessageContent::Unknown {
                content_type: ct,
                raw: raw.to_string(),
            }),
        _ => MessageContent::Unknown {
            content_type: ct,
            raw: raw.to_string(),
        },
    }
}

/// 将原始消息内容填充到 `QuotedMsg`（用于构造引用消息，且自动拍平嵌套引用以对齐 openim-sdk-core）
pub fn build_quoted_msg(
    conversation_id: &str,
    seq: i64,
    server_msg_id: &str,
    send_id: &str,
    content_type_val: i32,
    raw_content: &str,
    send_time: i64,
) -> QuotedMsg {
    let (session_type, recv_id, group_id) = if let Some(rest) = conversation_id.strip_prefix("sg_")
    {
        (session_type::SUPER_GROUP, String::new(), rest.to_string())
    } else if let Some(rest) = conversation_id.strip_prefix("g_") {
        (session_type::GROUP, String::new(), rest.to_string())
    } else {
        (session_type::SINGLE, String::new(), String::new())
    };

    let mut q = QuotedMsg {
        server_msg_id: server_msg_id.to_string(),
        send_time,
        create_time: send_time,
        session_type,
        send_id: send_id.to_string(),
        recv_id,
        group_id,
        msg_from: crate::ws::MSG_FROM_USER,
        content_type: content_type_val,
        content: raw_content.to_string(),
        seq,
        ..Default::default()
    };

    match parse_message_content(content_type_val, raw_content) {
        MessageContent::Text(e) => q.text_elem = Some(e),
        MessageContent::Picture(e) => q.picture_elem = Some(e),
        MessageContent::Sound(e) => q.sound_elem = Some(e),
        MessageContent::Video(e) => q.video_elem = Some(e),
        MessageContent::File(e) => q.file_elem = Some(e),
        MessageContent::AtText(e) => q.at_text_elem = Some(e),
        MessageContent::Card(e) => q.card_elem = Some(e),
        MessageContent::Location(e) => q.location_elem = Some(e),
        MessageContent::Custom(e) => q.custom_elem = Some(e),
        MessageContent::Quote(e) => {
            // 对齐 openim-sdk-core CreateQuoteMessage：避免嵌套引用
            let text_elem = TextElem { content: e.text };
            q.content_type = content_type::TEXT;
            if let Ok(json) = serde_json::to_string(&text_elem) {
                q.content = json;
            }
            q.text_elem = Some(text_elem);
        }
        _ => {}
    }

    q
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sound_elem_json_roundtrip() {
        let json = r#"{"uuid":"u1","soundPath":"/tmp/a.m4a","sourceUrl":"https://cdn/a.m4a","dataSize":2048,"duration":5,"soundType":"m4a"}"#;
        let parsed = parse_message_content(content_type::SOUND, json);
        assert_eq!(
            parsed,
            MessageContent::Sound(SoundElem {
                uuid: "u1".into(),
                sound_path: "/tmp/a.m4a".into(),
                source_url: "https://cdn/a.m4a".into(),
                data_size: 2048,
                duration: 5,
                sound_type: "m4a".into(),
            })
        );
    }

    #[test]
    fn video_elem_json_roundtrip() {
        let json = r#"{"videoUrl":"https://cdn/v.mp4","videoType":"video/mp4","videoSize":102400,"duration":12,"snapshotUrl":"https://cdn/v.jpg","snapshotWidth":1280,"snapshotHeight":720}"#;
        let parsed = parse_message_content(content_type::VIDEO, json);
        match parsed {
            MessageContent::Video(v) => {
                assert_eq!(v.video_url, "https://cdn/v.mp4");
                assert_eq!(v.duration, 12);
                assert_eq!(v.snapshot_width, 1280);
                assert_eq!(v.snapshot_height, 720);
            }
            other => panic!("unexpected variant: {other:?}"),
        }
    }

    #[test]
    fn file_card_location_custom_parse() {
        let file_json = r#"{"sourceUrl":"https://cdn/doc.pdf","fileName":"doc.pdf","fileSize":4096,"fileType":"pdf"}"#;
        assert!(matches!(
            parse_message_content(content_type::FILE, file_json),
            MessageContent::File(f) if f.file_name == "doc.pdf" && f.file_size == 4096
        ));

        let card_json =
            r#"{"userID":"u2","nickname":"Bob","faceURL":"https://cdn/bob.png","ex":""}"#;
        assert!(matches!(
            parse_message_content(content_type::CARD, card_json),
            MessageContent::Card(c) if c.user_id == "u2" && c.nickname == "Bob"
        ));

        let loc_json = r#"{"description":"Beijing","longitude":116.4,"latitude":39.9}"#;
        assert!(matches!(
            parse_message_content(content_type::LOCATION, loc_json),
            MessageContent::Location(l) if l.description == "Beijing"
        ));

        let custom_json = r#"{"data":"{\"k\":1}","description":"custom","extension":"ext"}"#;
        assert!(matches!(
            parse_message_content(content_type::CUSTOM, custom_json),
            MessageContent::Custom(c) if c.description == "custom"
        ));
    }

    #[test]
    fn quote_flattens_nested_quote() {
        let nested = r#"{"text":"inner reply","quoteMessage":{"contentType":101}}"#;
        let q = build_quoted_msg("sg_g1", 42, "srv1", "u1", content_type::QUOTE, nested, 1000);
        assert_eq!(q.session_type, session_type::SUPER_GROUP);
        assert_eq!(q.content_type, content_type::TEXT);
        assert_eq!(q.content, r#"{"content":"inner reply"}"#);
        assert_eq!(
            q.text_elem,
            Some(TextElem {
                content: "inner reply".into()
            })
        );
    }

    #[test]
    fn null_slices_in_message_elems_parse_safely() {
        let at = parse_message_content(
            content_type::AT_TEXT,
            r#"{"text":"hi","atUserList":null,"atUsersInfo":null}"#,
        );
        assert!(matches!(at, MessageContent::AtText(e) if e.at_user_list.is_empty() && e.at_users_info.is_empty()));

        let merge = parse_message_content(
            content_type::MERGER,
            r#"{"title":"t","abstractList":null,"multiMessage":null}"#,
        );
        assert!(matches!(merge, MessageContent::Merger(e) if e.abstract_list.is_empty() && e.multi_message.is_empty()));

        let adv = parse_message_content(
            content_type::ADVANCED_TEXT,
            r#"{"text":"t","messageEntityList":null}"#,
        );
        assert!(matches!(adv, MessageContent::AdvancedText(e) if e.message_entity_list.is_empty()));

        let stream = parse_message_content(
            content_type::STREAM,
            r#"{"type":"t","content":"c","packets":null,"end":true}"#,
        );
        assert!(matches!(stream, MessageContent::Stream(e) if e.packets.is_empty() && e.end));
    }
}
