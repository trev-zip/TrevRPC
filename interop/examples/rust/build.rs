fn main() -> std::io::Result<()> {
    trevrpc_build::compile_protos(
        &[
            "proto/countdown.proto",
            "proto/parrot.proto",
            "proto/weather.proto",
        ],
        &["proto"],
    )
}
