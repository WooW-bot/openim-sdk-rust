use std::time::Duration;

use openim_core::ws::connect;

#[tokio::test]
async fn test_ws_connect() {
    let ws_addr = "ws://127.0.0.1:10001";
    let user_id = "8214060752";
    let token = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJVc2VySUQiOiI4MjE0MDYwNzUyIiwiUGxhdGZvcm1JRCI6NSwiZXhwIjoxODA0NzQ1MTQyLCJpYXQiOjE3OTY5NjkxMzcsImp0aSI6ImRjYmFkNjQ0LWUwZDctNDU0Ni05OTc2LWU3ZWZhNDdkNWU1ZiJ9.hz_ht02KJomlG6OKgCiLPRLuNU7U-Xrfr75bZRgv3oU";

    let client = connect(ws_addr, user_id, token, openim_core::ws::Platform::Web)
        .await
        .expect("ws connect failed");

    // 先填你自己在 Web 端登录的另一个账号 userID（也可以填自己发给自己试试）
    let resp = client
        .send_text_message("1680356923", "Hello from Rust SDK!")
        .await
        .expect("send text failed");
    print!("Got SendMsgResp directly: {resp:?}");

    tokio::time::sleep(Duration::from_secs(15)).await;
}
