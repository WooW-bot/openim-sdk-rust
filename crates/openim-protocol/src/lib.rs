// 生成代码来自上游 OpenIM proto，注释包含制表符
#![allow(clippy::tabs_in_doc_comments)]

pub mod openim {
    pub mod protobuf {
        include!(concat!(env!("OUT_DIR"), "/openim.protobuf.rs"));
    }
    pub mod sdkws {
        include!(concat!(env!("OUT_DIR"), "/openim.sdkws.rs"));
    }
    pub mod msg {
        include!(concat!(env!("OUT_DIR"), "/openim.msg.rs"));
    }
    pub mod auth {
        include!(concat!(env!("OUT_DIR"), "/openim.auth.rs"));
    }
    pub mod user {
        include!(concat!(env!("OUT_DIR"), "/openim.user.rs"));
    }
    pub mod conversation {
        include!(concat!(env!("OUT_DIR"), "/openim.conversation.rs"));
    }
}
