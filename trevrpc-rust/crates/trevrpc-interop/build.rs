use std::env;
use std::error::Error;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

/// The interop services, shared by every runtime. `interop.proto` has the reliable `Echo`,
/// `unreliable.proto` the `UnreliableEcho` service with datagram messages and the `DroppableEcho`
/// service with message streams, `compressed.proto`
/// the `CompressedEcho` service with stream compression and compression without a dictionary,
/// `validated.proto` the `ValidatedEcho` service, whose requests carry `buf.validate` rules
/// from `buf/validate/validate.proto`, vendored in the same directory, and
/// `validation_bench.proto` the `ValidationBench` service of the validation benchmarks, and
/// `live_bench.proto` the `LiveBench` service of the live frame benchmarks, and
/// `early_data.proto` the `EarlyDataEcho` service whose method takes 0-RTT early data.
const INTEROP_PROTO_DIR: &str = "../../../interop/proto";
const INTEROP_PROTOS: [&str; 7] = [
    "interop.proto",
    "unreliable.proto",
    "compressed.proto",
    "validated.proto",
    "validation_bench.proto",
    "live_bench.proto",
    "early_data.proto",
];
/// The `Echo` service again, carrying the `buffa` messages of `interop.proto`, which the buffa
/// codec tests serve and call, in its own directory under `OUT_DIR`.
const BUFFA_PROTO: &str = "interop.proto";
const BUFFA_DIR: &str = "buffa";
/// The `Echo` service of the buffa messages once more, decoding them as zero-copy views.
const BUFFA_VIEWS_DIR: &str = "buffa-views";
/// The `EditionsEcho` service, in an edition 2024 file, which `protoc` compiles and only `buffa`
/// generates the messages of.
const EDITIONS_PROTO: &str = "editions.proto";
const EDITIONS_DIR: &str = "buffa-editions";
/// The encoded descriptors of the interop protos and their imports, from which the validation
/// microbenchmarks build their validator.
const DESCRIPTOR_SET: &str = "interop.fds";

fn main() -> Result<(), Box<dyn Error>> {
    let manifest_dir =
        PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").ok_or("missing manifest dir")?);
    let out_dir = PathBuf::from(env::var_os("OUT_DIR").ok_or("missing OUT_DIR")?);
    let interop_dir = manifest_dir.join(INTEROP_PROTO_DIR);

    // A live frame's payload is one buffer that every frame of a call shares.
    let mut prost = trevrpc_build::prost_build::Config::new();
    prost.bytes([".trevrpc.interop.v1.Frame.payload"]);
    trevrpc_build::Config::new()
        .validate(true)
        .prost_config(prost)
        .file_descriptor_set_path(out_dir.join(DESCRIPTOR_SET))
        .compile_protos(&INTEROP_PROTOS, &[&interop_dir])?;

    buffa_config(&out_dir.join(BUFFA_DIR))?.compile_protos(&[BUFFA_PROTO], &[&interop_dir])?;
    buffa_config(&out_dir.join(BUFFA_VIEWS_DIR))?
        .views(true)
        .extern_path(".trevrpc.interop.v1", "crate::proto::buffa")
        .compile_protos(&[BUFFA_PROTO], &[&interop_dir])?;
    buffa_config(&out_dir.join(EDITIONS_DIR))?
        .protoc(true)
        .compile_protos(&[EDITIONS_PROTO], &[&interop_dir])?;

    Ok(())
}

/// Generates `buffa` messages into `dir`, which it creates.
fn buffa_config(dir: &Path) -> io::Result<trevrpc_build::Config> {
    fs::create_dir_all(dir)?;
    Ok(trevrpc_build::Config::new()
        .buffa_config(trevrpc_build::buffa_codegen::CodeGenConfig::default())
        .out_dir(dir))
}
