use std::env;
use std::error::Error;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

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
/// codec tests serve and call.
const BUFFA_PROTO: &str = "interop.proto";
const BUFFA_SERVICE_SUFFIX: &str = ".buffa.trevrpc.rs";
/// The `Echo` service of the buffa messages once more, decoding them as zero-copy views.
const BUFFA_VIEWS_SERVICE_SUFFIX: &str = ".buffa-views.trevrpc.rs";
/// The directory under `OUT_DIR` of the `buffa` messages, one file per package.
const BUFFA_DIR: &str = "buffa";
/// The `EditionsEcho` service, in an edition 2024 file that `trevrpc-build` does not read, so
/// `protoc` compiles it and only `buffa` generates its messages.
const EDITIONS_PROTO: &str = "editions.proto";
const EDITIONS_SERVICE_SUFFIX: &str = ".editions.trevrpc.rs";
/// The directory under `OUT_DIR` of the `buffa` messages of `editions.proto`.
const EDITIONS_DIR: &str = "buffa-editions";
/// The encoded descriptors of the interop protos and their imports, from which the validation
/// microbenchmarks build their validator.
const DESCRIPTOR_SET: &str = "interop.fds";

fn main() -> Result<(), Box<dyn Error>> {
    let manifest_dir =
        PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").ok_or("missing manifest dir")?);
    let out_dir = PathBuf::from(env::var_os("OUT_DIR").ok_or("missing OUT_DIR")?);
    let interop_dir = manifest_dir.join(INTEROP_PROTO_DIR);
    println!(
        "cargo:rerun-if-changed={}",
        interop_dir.join(EDITIONS_PROTO).display()
    );
    println!("cargo:rerun-if-env-changed=PROTOC");

    // A live frame's payload is one buffer that every frame of a call shares.
    let mut prost = trevrpc_build::prost_build::Config::new();
    prost.bytes([".trevrpc.interop.v1.Frame.payload"]);
    let descriptor_set = out_dir.join(DESCRIPTOR_SET);
    trevrpc_build::Config::new()
        .validate(true)
        .prost_config(prost)
        .file_descriptor_set_path(&descriptor_set)
        .compile_protos(&INTEROP_PROTOS, &[&interop_dir])?;

    let descriptor_set = fs::read(descriptor_set)?;
    for (suffix, views) in [
        (BUFFA_SERVICE_SUFFIX, false),
        (BUFFA_VIEWS_SERVICE_SUFFIX, true),
    ] {
        generate_buffa_services(
            &descriptor_set,
            BUFFA_PROTO,
            &format!("views={views},file_suffix={suffix}"),
            &out_dir,
        )?;
    }
    generate_buffa_messages(&descriptor_set, BUFFA_PROTO, &out_dir.join(BUFFA_DIR))?;

    let editions_set = compile_with_protoc(&interop_dir, EDITIONS_PROTO, &out_dir)?;
    generate_buffa_services(
        &editions_set,
        EDITIONS_PROTO,
        &format!("file_suffix={EDITIONS_SERVICE_SUFFIX}"),
        &out_dir,
    )?;
    generate_buffa_messages(&editions_set, EDITIONS_PROTO, &out_dir.join(EDITIONS_DIR))?;

    Ok(())
}

/// Generates the services of `proto`, a file of the descriptors, with `buffa`'s codec and the
/// generator's `options`, into `dir`.
fn generate_buffa_services(
    descriptor_set: &[u8],
    proto: &str,
    options: &str,
    dir: &Path,
) -> Result<(), Box<dyn Error>> {
    let options = format!("codec=buffa,{options}");
    for file in protoc_gen_trevrpc_rust::generate_services(descriptor_set, &[proto], &options)? {
        fs::write(dir.join(file.name), file.content)?;
    }
    Ok(())
}

/// Compiles `proto`, of the directory `include`, and the files it imports with `protoc`, as
/// `prost-build` finds it (`PROTOC`, or `protoc` on `PATH`), and returns the encoded descriptors.
///
/// `trevrpc-build` compiles protos with `protox`, which reads only proto2 and proto3 files, so
/// editions files are the only ones that need `protoc`. Its descriptor set has the editions and
/// features the files declare, which `buffa` reads.
fn compile_with_protoc(
    include: &Path,
    proto: &str,
    out_dir: &Path,
) -> Result<Vec<u8>, Box<dyn Error>> {
    let protoc = env::var_os("PROTOC").unwrap_or_else(|| "protoc".into());
    let descriptors = out_dir.join(format!("{proto}.fds"));
    let output = Command::new(&protoc)
        .arg("--include_imports")
        .arg(format!("--descriptor_set_out={}", descriptors.display()))
        .arg(format!("-I{}", include.display()))
        .arg(proto)
        .output()
        .map_err(|error| format!("failed to run {}: {error}", protoc.to_string_lossy()))?;
    if !output.status.success() {
        return Err(format!(
            "protoc failed on {proto}: {}",
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    Ok(fs::read(descriptors)?)
}

/// Generates the `buffa` messages of `proto`, a file of the descriptors, into `dir`, one file per
/// package.
fn generate_buffa_messages(
    descriptor_set: &[u8],
    proto: &str,
    dir: &Path,
) -> Result<(), Box<dyn Error>> {
    use buffa::Message as _;

    let set = buffa_descriptor::generated::descriptor::FileDescriptorSet::decode_from_slice(
        descriptor_set,
    )?;
    let mut config = buffa_codegen::CodeGenConfig::default();
    config.file_per_package = true;
    fs::create_dir_all(dir)?;
    for file in buffa_codegen::generate(&set.file, &[proto.to_owned()], &config)? {
        fs::write(dir.join(file.name), file.content)?;
    }
    Ok(())
}
