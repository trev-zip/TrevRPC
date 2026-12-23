//! `buffa` messages, and editions files, which `protoc` compiles. That they compile is up to
//! `trevrpc-interop`, as in `compile.rs`.

#![cfg(feature = "buffa")]
// Helpers outside `#[test]` functions fail by panicking, like the tests themselves.
#![allow(clippy::unwrap_used)]

use std::fs;
use std::path::Path;

use tempfile::TempDir;
use trevrpc_build::Config;
use trevrpc_build::buffa_codegen::CodeGenConfig;

const GREETER: &str = r#"
package example.greeter;
import "common.proto";
import "options.proto";
import "google/protobuf/empty.proto";
import "trevrpc/options.proto";
service Greeter {
  rpc SayHello(HelloRequest) returns (google.protobuf.Empty);
  rpc Watch(HelloRequest) returns (stream HelloRequest) {
    option (trevrpc.method) = { response_delivery: DELIVERY_UNRELIABLE };
  }
}
// Who to greet.
message HelloRequest {
  option (example.options.tag) = { name: "greeting" };
  map<string, example.common.Outer.Kind> kinds = 1;
}
"#;

/// `HelloRequest` uses only an enum nested in `Outer`, which uses `deep.proto`'s `Deep`.
const COMMON: &str = r#"syntax = "proto3";
package example.common;
import "deep.proto";
message Outer {
  enum Kind { KIND_UNSPECIFIED = 0; }
  example.deep.Deep deep = 1;
}
"#;

const DEEP: &str = r#"syntax = "proto3";
package example.deep;
message Deep { string message = 1; }
"#;

const OPTIONS: &str = r#"syntax = "proto3";
package example.options;
import "google/protobuf/descriptor.proto";
message Tag { string name = 1; }
extend google.protobuf.MessageOptions { Tag tag = 50001; }
"#;

/// A directory with `greeter.proto`, of `syntax`, and its imports in `proto/`, and an empty `out/`.
fn project(syntax: &str) -> TempDir {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join("out")).unwrap();
    let proto = dir.path().join("proto");
    fs::create_dir(&proto).unwrap();
    fs::write(proto.join("greeter.proto"), format!("{syntax};{GREETER}")).unwrap();
    fs::write(proto.join("common.proto"), COMMON).unwrap();
    fs::write(proto.join("deep.proto"), DEEP).unwrap();
    fs::write(proto.join("options.proto"), OPTIONS).unwrap();
    dir
}

fn config(dir: &Path) -> Config {
    Config::new()
        .buffa_config(CodeGenConfig::default())
        .out_dir(dir.join("out"))
}

fn output(dir: &Path, name: &str) -> String {
    fs::read_to_string(dir.join("out").join(name)).unwrap()
}

/// The names of the generated files.
fn outputs(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir.join("out"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

#[test]
fn both_compilers_generate_the_same_messages_and_services() {
    let generate = |protoc: bool| {
        let dir = project("syntax = \"proto3\"");
        let dir = dir.path();
        let set = dir.join("greeter.fds");
        config(dir)
            .protoc(protoc)
            .include_file("mod.rs")
            .file_descriptor_set_path(&set)
            .compile_protos(&[dir.join("proto/greeter.proto")], &[dir.join("proto")])
            .unwrap();

        // The files whose messages the services use, however deep, and not those imported for their
        // options or the well-known types.
        assert_eq!(
            outputs(dir),
            [
                "example.common.rs",
                "example.deep.rs",
                "example.greeter.rs",
                "mod.rs"
            ]
        );
        // The generated descriptors have no comments.
        let set = fs::read(set).unwrap();
        assert!(!set.windows(12).any(|bytes| bytes == b"Who to greet"));
        let services =
            protoc_gen_trevrpc_rust::generate_services(&set, &["greeter.proto"], "codec=buffa")
                .unwrap();
        (
            output(dir, "example.greeter.rs"),
            output(dir, "mod.rs"),
            services,
        )
    };

    let in_process = generate(false);
    let (greeter, include, _) = &in_process;
    assert!(greeter.contains("/// Who to greet."), "{greeter}");
    assert!(greeter.contains("pub struct HelloRequest"), "{greeter}");
    assert!(greeter.contains("pub trait Greeter"), "{greeter}");
    assert!(greeter.contains("::trevrpc::codec::Buffa"), "{greeter}");
    assert!(!greeter.contains("BuffaView::"), "{greeter}");
    assert!(greeter.contains("Delivery::Unreliable"), "{greeter}");
    assert!(
        include.contains("include!(\"example.greeter.rs\")"),
        "{include}"
    );
    assert_eq!(in_process, generate(true));
}

#[test]
fn protoc_compiles_editions_files() {
    let dir = project("edition = \"2024\"");
    let dir = dir.path();
    config(dir)
        .protoc(true)
        .compile_protos(&["greeter.proto"], &[dir.join("proto")])
        .unwrap();
    let greeter = output(dir, "example.greeter.rs");
    assert!(greeter.contains("pub struct HelloRequest"), "{greeter}");
    assert!(greeter.contains("pub trait Greeter"), "{greeter}");
}

/// `prost-build` panics on them, those that a proto3 file imports included.
#[test]
fn prost_refuses_editions_files() {
    for (syntax, options, named) in [
        ("edition = \"2023\"", OPTIONS, "greeter.proto"),
        (
            "syntax = \"proto3\"",
            &OPTIONS.replace("syntax = \"proto3\"", "edition = \"2023\""),
            "options.proto",
        ),
    ] {
        let dir = project(syntax);
        let dir = dir.path();
        fs::write(dir.join("proto/options.proto"), options).unwrap();
        let error = Config::new()
            .out_dir(dir.join("out"))
            .protoc(true)
            .compile_protos(&["greeter.proto"], &[dir.join("proto")])
            .unwrap_err()
            .to_string();
        assert!(error.starts_with(&format!("{named}: ")), "{error}");
        assert!(error.contains("Config::buffa_config"), "{error}");
    }
}

/// `lib.proto` is imported only to extend its message.
#[test]
fn an_extended_message_is_generated() {
    let dir = project("syntax = \"proto3\"");
    let dir = dir.path();
    fs::write(
        dir.join("proto/lib.proto"),
        "syntax = \"proto2\";\npackage lib;\nmessage Base { extensions 100 to max; }\n",
    )
    .unwrap();
    fs::write(
        dir.join("proto/extends.proto"),
        "syntax = \"proto2\";\npackage extends;\nimport \"lib.proto\";\n\
         extend lib.Base { optional string note = 100; }\n",
    )
    .unwrap();
    config(dir)
        .compile_protos(&["extends.proto"], &[dir.join("proto")])
        .unwrap();
    assert!(output(dir, "lib.rs").contains("pub struct Base"));
}

/// `buffa-codegen` would generate them all the same, with implementations for the types at the path.
#[test]
fn an_extern_path_cannot_map_a_generated_type_on_its_own() {
    let dir = project("syntax = \"proto3\"");
    let dir = dir.path();
    let compile = |config: Config| config.compile_protos(&["greeter.proto"], &[dir.join("proto")]);
    for path in [
        ".example.greeter.HelloRequest",
        ".example.common.Outer",
        ".example.common.Outer.Kind",
    ] {
        let error = compile(config(dir).extern_path(path, "::shared::Type")).unwrap_err();
        assert!(
            error
                .to_string()
                .starts_with(&format!("extern path {path}: ")),
            "{error}"
        );
    }

    // Types that aren't generated: their package is elsewhere too, or nothing uses their file.
    compile(
        config(dir)
            .extern_path(".example.common", "::common")
            .extern_path(".example.common.Outer", "::shared::Outer")
            .extern_path(".example.options.Tag", "::shared::Tag"),
    )
    .unwrap();
}

#[test]
fn views_and_extern_paths_reach_messages_and_services() {
    let dir = project("syntax = \"proto3\"");
    let dir = dir.path();
    let mut buffa = CodeGenConfig::default();
    buffa.generate_views = false;
    config(dir)
        .buffa_config(buffa)
        .views(true)
        .extern_path(".example.common", "::common")
        .compile_protos(&["greeter.proto"], &[dir.join("proto")])
        .unwrap();
    let greeter = output(dir, "example.greeter.rs");
    // Decoding views needs them generated.
    assert!(greeter.contains("HelloRequestView"), "{greeter}");
    assert!(
        greeter.contains("::trevrpc::codec::BuffaView::"),
        "{greeter}"
    );
    assert!(greeter.contains("::common::"), "{greeter}");
    assert!(!dir.join("out/example.common.rs").exists());
}

#[test]
fn a_package_whose_messages_are_elsewhere_has_a_file() {
    let dir = project("syntax = \"proto3\"");
    let dir = dir.path();
    config(dir)
        .extern_path(".example", "::pb")
        .include_file("mod.rs")
        .compile_protos(&["greeter.proto"], &[dir.join("proto")])
        .unwrap();
    assert_eq!(outputs(dir), ["example.greeter.rs", "mod.rs"]);
    let greeter = output(dir, "example.greeter.rs");
    assert!(greeter.contains("pub trait Greeter"), "{greeter}");
    assert!(greeter.contains("::pb::greeter::HelloRequest"), "{greeter}");
    assert!(!greeter.contains("pub struct HelloRequest"), "{greeter}");
    assert!(output(dir, "mod.rs").contains("example.greeter.rs"));
}

#[test]
fn errors_say_what_is_wrong_and_where() {
    let dir = project("syntax = \"proto3\"");
    let dir = dir.path();
    fs::write(
        dir.join("proto/broken.proto"),
        "edition = \"2023\";\nmessage Broken { Missing field = 1; }\n",
    )
    .unwrap();
    let error = config(dir)
        .protoc(true)
        .compile_protos(&["broken.proto"], &[dir.join("proto")])
        .unwrap_err()
        .to_string();
    assert!(error.contains("broken.proto:2:"), "{error}");
    assert!(error.contains("Missing"), "{error}");

    let mut buffa = CodeGenConfig::default();
    buffa.shared_descriptor_pool = true;
    let error = config(dir)
        .buffa_config(buffa)
        .compile_protos(&["greeter.proto"], &[dir.join("proto")])
        .unwrap_err();
    assert!(
        error.to_string().contains("shared_descriptor_pool"),
        "{error}"
    );

    let error = Config::new()
        .out_dir(dir.join("out"))
        .views(true)
        .compile_protos(&["greeter.proto"], &[dir.join("proto")])
        .unwrap_err();
    assert!(error.to_string().contains("codec=buffa"), "{error}");
}
