use openim_protocol::openim::sdkws::SeqRange;
use std::time::Duration;

use openim_core::{
    auth::get_user_token,
    ws::{Platform, connect},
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

    let client = connect(ws_addr, user_id, &token, platform)
        .await
        .expect("ws connect failed");

    // 先填你自己在 Web 端登录的另一个账号 userID（也可以填自己发给自己试试）
    let resp = client
        .send_text_message("1680356923", "Hello from Rust SDK!")
        .await
        .expect("send text failed");
    print!("Got SendMsgResp directly: {resp:?}");

    // 1. 查询服务端所有会话的最新 seq
    let seq_resp = client
        .get_newest_seq()
        .await
        .expect("get newest seq failed");
    println!("Newest seqs: {:?}", seq_resp.max_seqs);

    // 2. 把所有 max_seq > 0 的会话拼成 SeqRange 列表，批量拉取消息
    let ranges: Vec<SeqRange> = seq_resp
        .max_seqs
        .iter()
        .filter(|(_, max_seq)| **max_seq > 0)
        .map(|(conv_id, max_seq)| SeqRange {
            conversation_id: conv_id.clone(),
            begin: 1,
            end: *max_seq,
            num: 20,
        })
        .collect();

    if !ranges.is_empty() {
        let pulled = client
            .pull_msg_by_seq_list(ranges)
            .await
            .expect("pull msg failed");
        for (conv_id, pull) in &pulled.msgs {
            for m in &pull.msgs {
                println!(
                    "Pulled [conv={conv_id} seq={}] from={} content={}",
                    m.seq,
                    m.send_id,
                    String::from_utf8_lossy(&m.content)
                );
            }
        }
    }

    tokio::time::sleep(Duration::from_secs(25)).await;
}
