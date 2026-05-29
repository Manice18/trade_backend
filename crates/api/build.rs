fn main() {
    std::env::set_var("PROTOC", protobuf_src::protoc());

    tonic_prost_build::configure()
        .build_server(false)
        .compile_protos(
            &[
                "proto/shared.proto",
                "proto/shredstream.proto",
                "proto/triton_deshred.proto",
            ],
            &["proto"],
        )
        .expect("failed to compile ShredStream proto definitions");
}
