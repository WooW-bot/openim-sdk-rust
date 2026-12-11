use std::time::Duration;

use openim_core::ws::connect;

#[tokio::test]
async fn test_ws_connect() {
    let ws_addr = "ws://127.0.0.1:10001";
    let user_id = "8214060752";
    let token = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJVc2VySUQiOiI4MjE0MDYwNzUyIiwiUGxhdGZvcm1JRCI6NSwiZXhwIjoxODA0NzQ1MTQyLCJpYXQiOjE3OTY5NjkxMzcsImp0aSI6ImRjYmFkNjQ0LWUwZDctNDU0Ni05OTc2LWU3ZWZhNDdkNWU1ZiJ9.hz_ht02KJomlG6OKgCiLPRLuNU7U-Xrfr75bZRgv3oU";

    connect(ws_addr, user_id, token, 5)
        .await
        .expect("ws connect failed");

    tokio::time::sleep(Duration::from_secs(3)).await;
}
