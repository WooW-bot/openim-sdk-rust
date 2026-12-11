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
