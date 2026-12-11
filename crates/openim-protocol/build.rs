fn main() {
    // 告诉 Cargo：只要 protocol 目录有改动，就重新执行 build.rs
    println!("cargo:rerun-if-changed=../../../protocol");
    prost_build::Config::new()
        .compile_protos(
            &[
                "../../../protocol/sdkws/sdkws.proto",
                "../../../protocol/msg/msg.proto",
                "../../../protocol/auth/auth.proto",
                "../../../protocol/user/user.proto",
                "../../../protocol/conversation/conversation.proto",
            ],
            &["../../../protocol"],
        )
        .expect("failed to compile protos");
}
