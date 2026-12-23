fn main() {
    let protos = [
        "../../../protocol/sdkws/sdkws.proto",
        "../../../protocol/msg/msg.proto",
        "../../../protocol/auth/auth.proto",
        "../../../protocol/user/user.proto",
        "../../../protocol/conversation/conversation.proto",
    ];
    for p in &protos {
        println!("cargo:rerun-if-changed={p}");
    }
    println!("cargo:rerun-if-changed=../../../protocol/wrapperspb/wrapperspb.proto");

    prost_build::Config::new()
        .compile_protos(&protos, &["../../../protocol"])
        .expect("failed to compile protos");
}
