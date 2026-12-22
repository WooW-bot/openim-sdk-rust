use std::time::Duration;

use openim_core::{
    auth::get_user_token,
    ws::{Platform, SdkType, connect, connect_with_sdk_type},
};

#[tokio::test]
async fn test_ws_connect() {
    let api_addr = "http://127.0.0.1:10002";
    let ws_addr = "ws://127.0.0.1:10001";
    let user_id = "8214060752";
    let platform = Platform::Linux; // 用 Linux(7)，避免和浏览器 Web(5) 互踢

    let token = get_user_token(api_addr, "openIM123", "imAdmin", user_id, platform)
        .await
        .expect("get user token failed");

    let db = std::sync::Arc::new(
        openim_core::db::LocalDb::open("openim_test.db").expect("open db failed"),
    );

    let client = connect(
        ws_addr,
        user_id,
        &token,
        platform,
        std::sync::Arc::clone(&db),
    )
    .await
    .expect("ws connect failed");

    let mut events = client.subscribe();
    tokio::spawn(async move {
        while let Ok(ev) = events.recv().await {
            println!("SDK Event: {ev:?}");
        }
    });

    // 先填你自己在 Web 端登录的另一个账号 userID（也可以填自己发给自己试试）
    let resp = client
        .send_text_message("1680356923", "Hello from Rust SDK!")
        .await
        .expect("send text failed");
    println!("Got SendMsgResp directly: {resp:?}");

    let synced = client.sync_messages().await.expect("sync failed");
    println!("Synced {synced} new messages into SQLite");

    let local_msgs = db
        .list_messages("si_1680356923_8214060752", 10)
        .expect("list local msgs failed");
    println!("Local DB latest messages ({}):", local_msgs.len());
    for m in local_msgs {
        println!("  [seq={}] from={} content={}", m.seq, m.send_id, m.content);
    }

    tokio::time::sleep(Duration::from_secs(3)).await;
}

#[tokio::test]
async fn test_ws_dual_protocol_js_and_pb() {
    let api_addr = "http://127.0.0.1:10002";
    let ws_addr = "ws://127.0.0.1:10001";
    let user_id = "8214060752";
    let platform = Platform::Linux;

    let token = get_user_token(api_addr, "openIM123", "imAdmin", user_id, platform)
        .await
        .expect("get user token failed");

    for sdk_type in [SdkType::Js, SdkType::Pb] {
        let db = std::sync::Arc::new(
            openim_core::db::LocalDb::open(":memory:").expect("open in-memory db failed"),
        );
        let client = connect_with_sdk_type(
            ws_addr,
            user_id,
            &token,
            platform,
            std::sync::Arc::clone(&db),
            None,
            sdk_type,
        )
        .await
        .unwrap_or_else(|e| panic!("ws connect failed for {sdk_type:?}: {e}"));

        assert_eq!(client.sdk_type(), sdk_type);

        let resp = client
            .send_text_message(
                "1680356923",
                &format!("Dual protocol test ({})", sdk_type.as_str()),
            )
            .await
            .unwrap_or_else(|e| panic!("send_text_message failed for {sdk_type:?}: {e}"));
        println!("[{sdk_type:?}] SendMsgResp: {resp:?}");
        assert!(!resp.server_msg_id.is_empty());

        let synced = client
            .sync_messages()
            .await
            .unwrap_or_else(|e| panic!("sync_messages failed for {sdk_type:?}: {e}"));
        println!("[{sdk_type:?}] Synced {synced} messages");

        client.close();
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}
