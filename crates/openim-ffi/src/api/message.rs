use anyhow::Result;
use openim_core::db::StoredMessage;
use openim_core::message::{
    AdvancedTextElem, AtTextElem, CardElem, CustomElem, FaceElem, FileElem, LocationElem,
    MergeElem, PictureBaseInfo, PictureElem, QuoteElem, SoundElem, TextElem, VideoElem,
    build_quoted_msg, content_type, msg_status, session_type,
};
use openim_core::ws::OfflinePushParam;
use super::conversation::get_conversation_id_by_session_type;
use super::types::{FfiAdvancedHistoryResult, FfiDraftMessage, FfiMessage, FfiOfflinePushInfo};
use super::{get_db, get_http_and_user, read_image_dimensions, state, upload_local_file};

pub async fn send_text(recv_id: String, text: String) -> Result<String> {
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client.send_text_message(&recv_id, &text).await?;
    Ok(resp.server_msg_id)
}

pub async fn sync_and_list(conversation_id: String, limit: i64) -> Result<Vec<FfiMessage>> {
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let db = guard
        .db
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("db not initialized"))?;

    client.sync_messages().await?;
    let list = db.list_messages(&conversation_id, limit)?;
    Ok(list.into_iter().map(FfiMessage::from).collect())
}


pub async fn send_group_text(group_id: String, text: String) -> Result<String> {
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client.send_group_text_message(&group_id, &text).await?;
    Ok(resp.server_msg_id)
}


pub async fn revoke_message(conversation_id: String, seq: i64) -> Result<()> {
    let (http, db, user_id) = {
        let guard = state().read().await;
        let http = guard
            .http
            .clone()
            .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
        let db = guard
            .db
            .clone()
            .ok_or_else(|| anyhow::anyhow!("db not initialized"))?;
        let user_id = guard
            .user_id
            .clone()
            .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
        (http, db, user_id)
    };

    http.revoke_msg(&user_id, &conversation_id, seq).await?;
    db.mark_message_revoked(&conversation_id, seq, &user_id)?;
    Ok(())
}

/// 11. 上传本地图片并发送图片消息（支持单聊 1 和群聊 3）
pub async fn send_picture(
    conversation_type: i32,
    target_id: String,
    file_path: String,
) -> Result<String> {
    let (width, height) = read_image_dimensions(&file_path);
    let (http, user_id) = get_http_and_user().await?;
    let (url, _, size, _, mime) =
        upload_local_file(&http, &user_id, &file_path, "image.png", None).await?;

    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client
        .send_picture_message(
            conversation_type,
            &target_id,
            &url,
            size,
            &mime,
            width,
            height,
        )
        .await?;
    Ok(resp.server_msg_id)
}

/// 12. 上传本地语音并发送语音消息（content_type = 103）
pub async fn send_sound(
    conversation_type: i32,
    target_id: String,
    file_path: String,
    duration: i64,
) -> Result<String> {
    let (http, user_id) = get_http_and_user().await?;
    let (url, _, size, ext, _) =
        upload_local_file(&http, &user_id, &file_path, "sound.m4a", None).await?;

    let elem = SoundElem {
        sound_path: file_path,
        source_url: url,
        data_size: size,
        duration,
        sound_type: ext,
        ..Default::default()
    };

    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client
        .send_sound_message(conversation_type, &target_id, &elem)
        .await?;
    Ok(resp.server_msg_id)
}

/// 13. 上传本地视频（及可选封面）并发送视频消息（content_type = 104）
pub async fn send_video(
    conversation_type: i32,
    target_id: String,
    video_path: String,
    duration: i64,
    snapshot_path: Option<String>,
) -> Result<String> {
    let (http, user_id) = get_http_and_user().await?;
    let (video_url, _, video_size, video_ext, _) =
        upload_local_file(&http, &user_id, &video_path, "video.mp4", None).await?;

    let (snapshot_url, snapshot_size, snapshot_ext, snap_path_str, snap_w, snap_h) =
        if let Some(ref snap) = snapshot_path {
            if !snap.is_empty() {
                let (w, h) = read_image_dimensions(snap);
                let (s_url, _, s_size, s_ext, _) =
                    upload_local_file(&http, &user_id, snap, "snapshot.jpg", None).await?;
                (s_url, s_size, s_ext, snap.clone(), w, h)
            } else {
                (String::new(), 0, String::new(), String::new(), 0, 0)
            }
        } else {
            (String::new(), 0, String::new(), String::new(), 0, 0)
        };

    let elem = VideoElem {
        video_path,
        video_url,
        video_type: video_ext,
        video_size,
        duration,
        snapshot_path: snap_path_str,
        snapshot_url,
        snapshot_size,
        snapshot_type: snapshot_ext,
        snapshot_width: snap_w,
        snapshot_height: snap_h,
        ..Default::default()
    };

    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client
        .send_video_message(conversation_type, &target_id, &elem)
        .await?;
    Ok(resp.server_msg_id)
}

/// 14. 上传本地文件并发送文件消息（content_type = 105）
pub async fn send_file(
    conversation_type: i32,
    target_id: String,
    file_path: String,
    file_name: Option<String>,
) -> Result<String> {
    let (http, user_id) = get_http_and_user().await?;
    let (url, resolved_name, size, ext, _) = upload_local_file(
        &http,
        &user_id,
        &file_path,
        "file.bin",
        file_name.as_deref(),
    )
    .await?;

    let elem = FileElem {
        file_path,
        source_url: url,
        file_name: resolved_name,
        file_size: size,
        file_type: ext,
        ..Default::default()
    };

    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client
        .send_file_message(conversation_type, &target_id, &elem)
        .await?;
    Ok(resp.server_msg_id)
}

/// 15. 发送群聊 @ 文本消息（content_type = 106）
pub async fn send_at_text(
    group_id: String,
    text: String,
    at_user_ids: Vec<String>,
) -> Result<String> {
    let elem = AtTextElem {
        text,
        at_user_list: at_user_ids,
        ..Default::default()
    };
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client.send_at_text_message(&group_id, &elem).await?;
    Ok(resp.server_msg_id)
}

/// 16. 发送名片消息（content_type = 108）
pub async fn send_card(
    conversation_type: i32,
    target_id: String,
    user_id: String,
    nickname: String,
    face_url: String,
    ex: String,
) -> Result<String> {
    let elem = CardElem {
        user_id,
        nickname,
        face_url,
        ex,
    };
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client
        .send_card_message(conversation_type, &target_id, &elem)
        .await?;
    Ok(resp.server_msg_id)
}

/// 17. 发送位置消息（content_type = 109）
pub async fn send_location(
    conversation_type: i32,
    target_id: String,
    description: String,
    longitude: f64,
    latitude: f64,
) -> Result<String> {
    let elem = LocationElem {
        description,
        longitude,
        latitude,
    };
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client
        .send_location_message(conversation_type, &target_id, &elem)
        .await?;
    Ok(resp.server_msg_id)
}

/// 18. 发送自定义消息（content_type = 110）
pub async fn send_custom(
    conversation_type: i32,
    target_id: String,
    data: String,
    description: String,
    extension: String,
) -> Result<String> {
    let elem = CustomElem {
        data,
        description,
        extension,
    };
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client
        .send_custom_message(conversation_type, &target_id, &elem)
        .await?;
    Ok(resp.server_msg_id)
}

/// 19. 发送正在输入提示（content_type = 113，单聊）
pub async fn send_typing(recv_id: String, msg_tips: String) -> Result<String> {
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client.send_typing_message(&recv_id, &msg_tips).await?;
    Ok(resp.server_msg_id)
}

/// 20. 发送引用回复消息（content_type = 114）
pub async fn send_quote(
    conversation_type: i32,
    target_id: String,
    conversation_id: String,
    quoted_seq: i64,
    text: String,
) -> Result<String> {
    let quoted_opt = {
        let guard = state().read().await;
        let db = guard
            .db
            .clone()
            .ok_or_else(|| anyhow::anyhow!("db not initialized"))?;
        db.get_message_by_seq(&conversation_id, quoted_seq)?
    };

    let quoted = quoted_opt.ok_or_else(|| {
        anyhow::anyhow!("quoted message not found: conv={conversation_id}, seq={quoted_seq}")
    })?;

    let quoted_msg = build_quoted_msg(
        &quoted.conversation_id,
        quoted.seq,
        &quoted.server_msg_id,
        &quoted.send_id,
        quoted.content_type,
        &quoted.content,
        quoted.send_time,
    );
    let elem = QuoteElem {
        text,
        quote_message: Some(quoted_msg),
    };

    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client
        .send_quote_message(conversation_type, &target_id, &elem)
        .await?;
    Ok(resp.server_msg_id)
}


pub async fn get_history_messages(
    conversation_id: String,
    start_seq: i64,
    count: i64,
) -> Result<Vec<FfiMessage>> {
    let guard = state().read().await;
    if let Some(client) = guard.client.as_ref() {
        let msgs = client
            .get_history_messages_with_pull(&conversation_id, start_seq, count)
            .await?;
        return Ok(msgs.into_iter().map(FfiMessage::from).collect());
    }
    let db = guard
        .db
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("db not initialized"))?;
    let msgs = db.list_messages_before(&conversation_id, start_seq, count)?;
    Ok(msgs.into_iter().map(FfiMessage::from).collect())
}

/// 22. 删除本地及服务端指定消息（仅当前用户视角）
pub async fn delete_message(conversation_id: String, seq: i64) -> Result<()> {
    let (http, db, user_id) = {
        let guard = state().read().await;
        let db = guard
            .db
            .clone()
            .ok_or_else(|| anyhow::anyhow!("db not initialized"))?;
        (guard.http.clone(), db, guard.user_id.clone())
    };
    if seq > 0
        && let (Some(http), Some(user_id)) = (http, user_id) {
            http.delete_msgs(&user_id, &conversation_id, &[seq]).await?;
        }
    db.delete_message(&conversation_id, seq)
}

/// 23. 清空会话消息（同时清空服务端与本地）
pub async fn clear_conversation_messages(conversation_id: String) -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    let db = get_db().await?;
    http.clear_conversation_msg(&user_id, &conversation_id)
        .await?;
    db.clear_conversation_messages(&conversation_id)
}

/// 24. 本地搜索消息（conversation_id 为 None 时搜索全部会话）
pub async fn search_local_messages(
    conversation_id: Option<String>,
    keyword: String,
    limit: i64,
) -> Result<Vec<FfiMessage>> {
    let db = get_db().await?;
    let msgs = db.search_messages(conversation_id.as_deref(), &keyword, limit)?;
    Ok(msgs.into_iter().map(FfiMessage::from).collect())
}

/// 25. 发送已读回执并清零本地未读数
pub async fn mark_messages_read(
    conversation_id: String,
    has_read_seq: i64,
    seqs: Vec<i64>,
) -> Result<()> {
    let (http, user_id) = get_http_and_user().await?;
    let db = get_db().await?;
    http.mark_conversation_as_read(&user_id, &conversation_id, has_read_seq, &seqs)
        .await?;
    db.clear_unread(&conversation_id)
}


pub async fn send_merge(
    conversation_type: i32,
    target_id: String,
    conversation_id: String,
    title: String,
    seqs: Vec<i64>,
) -> Result<String> {
    let db = get_db().await?;
    let mut multi_message = Vec::with_capacity(seqs.len());
    let mut abstract_list = Vec::with_capacity(seqs.len().min(4));
    for seq in seqs {
        if let Some(m) = db.get_message_by_seq(&conversation_id, seq)? {
            if abstract_list.len() < 4 {
                abstract_list.push(format!("{}: {}", m.send_id, m.content));
            }
            multi_message.push(build_quoted_msg(
                &m.conversation_id,
                m.seq,
                &m.server_msg_id,
                &m.send_id,
                m.content_type,
                &m.content,
                m.send_time,
            ));
        }
    }
    if multi_message.is_empty() {
        anyhow::bail!("no valid messages found for merge");
    }

    let elem = MergeElem {
        title,
        abstract_list,
        multi_message,
    };
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client
        .send_merge_message(conversation_type, &target_id, &elem)
        .await?;
    Ok(resp.server_msg_id)
}


pub async fn send_advanced_text(
    conversation_type: i32,
    target_id: String,
    text: String,
) -> Result<String> {
    let elem = AdvancedTextElem {
        text,
        message_entity_list: Vec::new(),
    };
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client
        .send_advanced_text_message(conversation_type, &target_id, &elem)
        .await?;
    Ok(resp.server_msg_id)
}

/// 72. 发送 Markdown 消息（content_type = 118）
pub async fn send_markdown(
    conversation_type: i32,
    target_id: String,
    content: String,
) -> Result<String> {
    let guard = state().read().await;
    let client = guard
        .client
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let resp = client
        .send_markdown_message(conversation_type, &target_id, &content)
        .await?;
    Ok(resp.server_msg_id)
}


fn new_draft_message<T: serde::Serialize>(ct: i32, elem: &T) -> Result<FfiDraftMessage> {
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_millis() as i64;
    Ok(FfiDraftMessage {
        client_msg_id: openim_core::ws::next_client_msg_id("draft"),
        content_type: ct,
        content: serde_json::to_string(elem)?,
        send_time: now_ms,
    })
}

/// 117. 创建文本消息（两段式发送第 1 步）
pub fn create_text_message(text: String) -> Result<FfiDraftMessage> {
    new_draft_message(content_type::TEXT, &TextElem { content: text })
}

/// 118. 创建表情消息
pub fn create_face_message(index: i32, data: String) -> Result<FfiDraftMessage> {
    new_draft_message(content_type::FACE, &FaceElem { index, data })
}

/// 119. 创建位置消息
pub fn create_location_message(
    description: String,
    longitude: f64,
    latitude: f64,
) -> Result<FfiDraftMessage> {
    new_draft_message(
        content_type::LOCATION,
        &LocationElem {
            description,
            longitude,
            latitude,
        },
    )
}

/// 120. 创建自定义消息
pub fn create_custom_message(
    data: String,
    description: String,
    extension: String,
) -> Result<FfiDraftMessage> {
    new_draft_message(
        content_type::CUSTOM,
        &CustomElem {
            data,
            description,
            extension,
        },
    )
}

/// 121. 创建名片消息
pub fn create_card_message(
    user_id: String,
    nickname: String,
    face_url: String,
    ex: String,
) -> Result<FfiDraftMessage> {
    new_draft_message(
        content_type::CARD,
        &CardElem {
            user_id,
            nickname,
            face_url,
            ex,
        },
    )
}

/// 122. 创建引用消息
pub async fn create_quote_message(
    conversation_id: String,
    quoted_seq: i64,
    text: String,
) -> Result<FfiDraftMessage> {
    let db = get_db().await?;
    let quoted = db
        .get_message_by_seq(&conversation_id, quoted_seq)?
        .ok_or_else(|| anyhow::anyhow!("quoted message not found: seq={quoted_seq}"))?;
    let qm = build_quoted_msg(
        &quoted.conversation_id,
        quoted.seq,
        &quoted.server_msg_id,
        &quoted.send_id,
        quoted.content_type,
        &quoted.content,
        quoted.send_time,
    );
    new_draft_message(
        content_type::QUOTE,
        &QuoteElem {
            text,
            quote_message: Some(qm),
        },
    )
}

/// 123. 创建单条转发消息
pub async fn create_forward_message(
    conversation_id: String,
    seq: i64,
) -> Result<FfiDraftMessage> {
    let db = get_db().await?;
    let orig = db
        .get_message_by_seq(&conversation_id, seq)?
        .ok_or_else(|| anyhow::anyhow!("forward message not found: seq={seq}"))?;
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_millis() as i64;
    Ok(FfiDraftMessage {
        client_msg_id: openim_core::ws::next_client_msg_id(&orig.send_id),
        content_type: orig.content_type,
        content: orig.content,
        send_time: now_ms,
    })
}

/// 124. 通过 URL 创建图片消息
pub fn create_image_message_by_url(
    url: String,
    size: i64,
    mime: String,
) -> Result<FfiDraftMessage> {
    let pic = PictureBaseInfo {
        url,
        size,
        img_type: mime,
        ..Default::default()
    };
    new_draft_message(
        content_type::PICTURE,
        &PictureElem {
            source_picture: Some(pic.clone()),
            big_picture: Some(pic.clone()),
            snapshot_picture: Some(pic),
            ..Default::default()
        },
    )
}

/// 125. 通过 URL 创建语音消息
pub fn create_sound_message_by_url(
    url: String,
    size: i64,
    duration: i64,
    sound_type: String,
) -> Result<FfiDraftMessage> {
    new_draft_message(
        content_type::SOUND,
        &SoundElem {
            source_url: url,
            data_size: size,
            duration,
            sound_type,
            ..Default::default()
        },
    )
}

/// 126. 通过 URL 创建视频消息
pub fn create_video_message_by_url(
    video_url: String,
    video_size: i64,
    duration: i64,
    video_type: String,
    snapshot_url: String,
) -> Result<FfiDraftMessage> {
    new_draft_message(
        content_type::VIDEO,
        &VideoElem {
            video_url,
            video_size,
            duration,
            video_type,
            snapshot_url,
            ..Default::default()
        },
    )
}

/// 127. 通过 URL 创建文件消息
pub fn create_file_message_by_url(
    url: String,
    file_name: String,
    file_size: i64,
    file_type: String,
) -> Result<FfiDraftMessage> {
    new_draft_message(
        content_type::FILE,
        &FileElem {
            source_url: url,
            file_name,
            file_size,
            file_type,
            ..Default::default()
        },
    )
}

/// 128. 两段式发送消息（支持发送中状态队列、失败标记与 OfflinePushInfo）
pub async fn send_message(
    draft: FfiDraftMessage,
    recv_id: String,
    group_id: String,
    offline_push: Option<FfiOfflinePushInfo>,
    is_online_only: bool,
) -> Result<FfiMessage> {
    let (target_session_type, target_id) = if !group_id.is_empty() {
        (session_type::SUPER_GROUP, group_id.clone())
    } else {
        (session_type::SINGLE, recv_id.clone())
    };
    let conv_id = get_conversation_id_by_session_type(target_id.clone(), target_session_type).await?;
    let self_uid = state()
        .read()
        .await
        .user_id
        .clone()
        .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
    let db = get_db().await?;

    let mut stored = StoredMessage {
        conversation_id: conv_id,
        seq: 0,
        server_msg_id: String::new(),
        client_msg_id: draft.client_msg_id.clone(),
        send_id: self_uid,
        content_type: draft.content_type,
        content: draft.content.clone(),
        send_time: draft.send_time,
        status: msg_status::SENDING,
        local_ex: String::new(),
    };
    if !is_online_only {
        let _ = db.insert_sending_message(&stored, &recv_id, &group_id, target_session_type);
    }

    let push_param = offline_push.map(|p| OfflinePushParam {
        title: p.title,
        desc: p.desc,
        ex: p.ex,
        ios_push_sound: p.ios_push_sound,
        ios_badge_count: p.ios_badge_count,
        signal_info: p.signal_info,
    });

    let send_res = {
        let guard = state().read().await;
        let client = guard
            .client
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("not logged in"))?;
        client
            .send_raw_msg(
                target_session_type,
                &target_id,
                &draft.client_msg_id,
                draft.content_type,
                draft.content.into_bytes(),
                push_param,
                is_online_only,
            )
            .await
    };

    match send_res {
        Ok(resp) => {
            let _ = db.remove_sending_message(&draft.client_msg_id);
            stored.server_msg_id = resp.server_msg_id;
            stored.send_time = resp.send_time;
            stored.status = msg_status::SUCCEEDED;
            Ok(FfiMessage::from(stored))
        }
        Err(e) => {
            let _ = db.update_sending_message_status(&draft.client_msg_id, msg_status::FAILED);
            Err(e)
        }
    }
}

/// 129. 高级历史消息查询（带 lastMinSeq 与 isEnd）
pub async fn get_advanced_history_message_list(
    conversation_id: String,
    start_seq: i64,
    count: i64,
) -> Result<FfiAdvancedHistoryResult> {
    let msgs = get_history_messages(conversation_id, start_seq, count).await?;
    let last_min_seq = msgs.last().map(|m| m.seq).unwrap_or(0);
    let is_end = (msgs.len() as i64) < count || last_min_seq <= 1;
    Ok(FfiAdvancedHistoryResult {
        message_list: msgs,
        last_min_seq,
        is_end,
    })
}

/// 130. 高级反向历史消息查询（seq > start_seq 正序）
pub async fn get_advanced_history_message_list_reverse(
    conversation_id: String,
    start_seq: i64,
    count: i64,
) -> Result<FfiAdvancedHistoryResult> {
    let db = get_db().await?;
    let list = db.list_messages_reverse(&conversation_id, start_seq, count)?;
    let msgs: Vec<FfiMessage> = list.into_iter().map(FfiMessage::from).collect();
    let last_min_seq = msgs.last().map(|m| m.seq).unwrap_or(start_seq);
    let is_end = (msgs.len() as i64) < count;
    Ok(FfiAdvancedHistoryResult {
        message_list: msgs,
        last_min_seq,
        is_end,
    })
}

/// 131. 高级本地消息搜索（支持多关键词、多消息类型、时间范围与分页）
pub async fn search_local_messages_advanced(
    conversation_id: Option<String>,
    keywords: Vec<String>,
    content_types: Vec<i32>,
    start_time: i64,
    end_time: i64,
    offset: i64,
    count: i64,
) -> Result<Vec<FfiMessage>> {
    let db = get_db().await?;
    let list = db.search_local_messages_advanced(
        conversation_id.as_deref(),
        &keywords,
        &content_types,
        start_time,
        end_time,
        offset,
        count,
    )?;
    Ok(list.into_iter().map(FfiMessage::from).collect())
}

/// 132. 按 clientMsgID 列表查找本地消息
pub async fn find_message_list(
    conversation_id: String,
    client_msg_ids: Vec<String>,
) -> Result<Vec<FfiMessage>> {
    let db = get_db().await?;
    let list = db.find_message_list(&conversation_id, &client_msg_ids)?;
    Ok(list.into_iter().map(FfiMessage::from).collect())
}

/// 133. 插入单聊消息到本地存储
pub async fn insert_single_message_to_local_storage(
    recv_id: String,
    send_id: String,
    draft: FfiDraftMessage,
) -> Result<FfiMessage> {
    let peer = if send_id == state().read().await.user_id.as_deref().unwrap_or("") {
        recv_id.clone()
    } else {
        send_id.clone()
    };
    let conv_id = get_conversation_id_by_session_type(peer, 1).await?;
    let db = get_db().await?;
    let seq = -(draft.send_time.abs());
    let msg = StoredMessage {
        conversation_id: conv_id,
        seq,
        server_msg_id: String::new(),
        client_msg_id: draft.client_msg_id,
        send_id,
        content_type: draft.content_type,
        content: draft.content,
        send_time: draft.send_time,
        status: 2,
        local_ex: String::new(),
    };
    db.insert_local_message(&msg, &recv_id)?;
    Ok(FfiMessage::from(msg))
}

/// 134. 插入群聊消息到本地存储
pub async fn insert_group_message_to_local_storage(
    group_id: String,
    send_id: String,
    draft: FfiDraftMessage,
) -> Result<FfiMessage> {
    let conv_id = get_conversation_id_by_session_type(group_id, 3).await?;
    let db = get_db().await?;
    let seq = -(draft.send_time.abs());
    let msg = StoredMessage {
        conversation_id: conv_id,
        seq,
        server_msg_id: String::new(),
        client_msg_id: draft.client_msg_id,
        send_id,
        content_type: draft.content_type,
        content: draft.content,
        send_time: draft.send_time,
        status: 2,
        local_ex: String::new(),
    };
    db.insert_local_message(&msg, "")?;
    Ok(FfiMessage::from(msg))
}

/// 135. 设置消息本地扩展字段 localEx
pub async fn set_message_local_ex(
    conversation_id: String,
    seq: i64,
    local_ex: String,
) -> Result<()> {
    let db = get_db().await?;
    db.set_message_local_ex(&conversation_id, seq, &local_ex)
}
