//! The files a build script gets. That they compile is up to `trevrpc-interop`, whose build script
//! generates its services with this crate.

// Helpers outside `#[test]` functions fail by panicking, like the tests themselves.
#![allow(clippy::unwrap_used)]

use std::fs;
use std::path::Path;

use tempfile::TempDir;
use trevrpc_build::{Config, prost_build};

const GREETER: &str = r#"syntax = "proto3";
package example.greeter;
import "common.proto";
import "trevrpc/options.proto";
service Greeter {
  rpc SayHello(HelloRequest) returns (example.common.Reply);
  rpc Watch(HelloRequest) returns (stream HelloRequest) {
    option (trevrpc.method) = { response_delivery: DELIVERY_UNRELIABLE };
  }
}
// Who to greet.
message HelloRequest { string name = 1; }
"#;

const COMMON: &str = r#"syntax = "proto3";
package example.common;
service Imported { rpc Call(Reply) returns (Reply); }
message Reply { string message = 1; }
"#;

/// A directory with `greeter.proto` and `common.proto`, which it imports, in `proto/`, and an empty
/// `out/`.
fn project() -> TempDir {
    let dir = tempfile::tempdir().unwrap();
    fs::create_dir(dir.path().join("out")).unwrap();
    fs::create_dir(dir.path().join("proto")).unwrap();
    fs::write(dir.path().join("proto/greeter.proto"), GREETER).unwrap();
    fs::write(dir.path().join("proto/common.proto"), COMMON).unwrap();
    dir
}

/// A `prost` configuration that writes to the project's `out/`.
fn prost(dir: &Path) -> prost_build::Config {
    let mut prost = prost_build::Config::new();
    prost.out_dir(dir.join("out"));
    prost
}

fn output(dir: &Path, name: &str) -> String {
    fs::read_to_string(dir.join("out").join(name)).unwrap()
}

#[test]
fn a_package_is_one_file_with_its_messages_and_services() {
    let dir = project();
    let dir = dir.path();
    Config::new()
        .prost_config(prost(dir))
        .compile_protos(&[dir.join("proto/greeter.proto")], &[dir.join("proto")])
        .unwrap();

    let greeter = output(dir, "example.greeter.rs");
    assert!(greeter.contains("/// Who to greet.\n"), "{greeter}");
    assert!(greeter.contains("pub struct HelloRequest"), "{greeter}");
    assert!(greeter.contains("pub trait Greeter"), "{greeter}");
    assert!(greeter.contains("pub fn register_greeter"), "{greeter}");
    assert!(greeter.contains("pub struct GreeterClient"), "{greeter}");
    assert!(
        greeter.contains("crate::example::common::Reply"),
        "{greeter}"
    );
    // The options of trevrpc/options.proto, which no include path has, arrive.
    assert!(greeter.contains("Delivery::Unreliable"), "{greeter}");

    // An imported file has its messages generated, but not its services.
    let common = output(dir, "example.common.rs");
    assert!(common.contains("pub struct Reply"), "{common}");
    assert!(!common.contains("Imported"), "{common}");
}

/// The messages of its methods are in another package, generated or not, or well-known types.
#[test]
fn a_package_with_only_services_has_a_file() {
    let dir = project();
    let dir = dir.path();
    fs::write(
        dir.join("proto/only.proto"),
        r#"syntax = "proto3";
package example.only;
import "common.proto";
import "google/protobuf/empty.proto";
service First { rpc Call(example.common.Reply) returns (google.protobuf.Empty); }
service Second { rpc Call(google.protobuf.Empty) returns (example.common.Reply); }
"#,
    )
    .unwrap();

    for config in [
        Config::new(),
        Config::new().extern_path(".example.common", "::common"),
    ] {
        let mut prost = prost(dir);
        prost.include_file("mod.rs");
        config
            .prost_config(prost)
            .compile_protos(&["only.proto"], &[dir.join("proto")])
            .unwrap();

        let only = output(dir, "example.only.rs");
        assert_eq!(only.matches("pub trait First").count(), 1, "{only}");
        assert_eq!(only.matches("pub trait Second").count(), 1, "{only}");
        assert!(output(dir, "mod.rs").contains("example.only.rs"));
        fs::remove_file(dir.join("out/example.only.rs")).unwrap();
    }
}

#[test]
fn protos_can_be_named_relative_to_an_include_path() {
    let dir = project();
    let dir = dir.path();
    Config::new()
        .prost_config(prost(dir))
        .compile_protos(&["greeter.proto", "common.proto"], &[dir.join("proto")])
        .unwrap();

    assert!(output(dir, "example.greeter.rs").contains("pub trait Greeter"));
    assert!(output(dir, "example.common.rs").contains("pub trait Imported"));
}

#[test]
fn options_reach_messages_and_services() {
    let dir = project();
    let dir = dir.path();
    let mut prost = prost(dir);
    prost.include_file("mod.rs");
    Config::new()
        .extern_path(".example.common", "::common")
        .prost_config(prost)
        .runtime_path("::rpc")
        .compile_protos(&["greeter.proto"], &[dir.join("proto")])
        .unwrap();

    let greeter = output(dir, "example.greeter.rs");
    assert!(greeter.contains("::common::Reply"), "{greeter}");
    assert!(greeter.contains("::rpc::server::Server"), "{greeter}");
    assert!(!greeter.contains("::trevrpc::"), "{greeter}");
    assert!(!dir.join("out/example.common.rs").exists());
    assert!(output(dir, "mod.rs").contains("example.greeter.rs"));

    Config::new()
        .prost_config(self::prost(dir))
        .package_root("crate::pb")
        .compile_protos(&["greeter.proto"], &[dir.join("proto")])
        .unwrap();
    let greeter = output(dir, "example.greeter.rs");
    assert!(
        greeter.contains("crate::pb::example::common::Reply"),
        "{greeter}"
    );
}

#[test]
fn an_include_path_overrides_the_carried_options() {
    let dir = project();
    let dir = dir.path();
    fs::create_dir(dir.join("proto/trevrpc")).unwrap();
    fs::write(dir.join("proto/trevrpc/options.proto"), "not a proto").unwrap();

    let error = Config::new()
        .prost_config(prost(dir))
        .compile_protos(&["greeter.proto"], &[dir.join("proto")])
        .unwrap_err();
    let error = format!("{error:?}");
    assert!(error.contains("trevrpc/options.proto:1:"), "{error}");
}

#[test]
fn the_descriptor_set_keeps_extension_options() {
    let dir = project();
    let dir = dir.path();
    let path = dir.join("greeter.fds");
    Config::new()
        .prost_config(prost(dir))
        .file_descriptor_set_path(&path)
        .compile_protos(&["greeter.proto"], &[dir.join("proto")])
        .unwrap();

    // It is enough to generate the services from, with their options.
    let services = protoc_gen_trevrpc_rust::generate_services(
        &fs::read(path).unwrap(),
        &["greeter.proto"],
        "",
    )
    .unwrap();
    assert_eq!(services.len(), 1);
    assert_eq!(services[0].package, "example.greeter");
    assert_eq!(services[0].name, "example.greeter.trevrpc.rs");
    assert!(services[0].content.contains("Delivery::Unreliable"));
}

#[test]
fn errors_say_what_is_wrong_and_where() {
    let dir = project();
    let dir = dir.path();
    let compile = |config: Config, source: &str| {
        fs::write(dir.join("proto/broken.proto"), source).unwrap();
        // As a build script that returns the error prints it.
        format!(
            "{:?}",
            config
                .prost_config(prost(dir))
                .compile_protos(&["broken.proto"], &[dir.join("proto")])
                .unwrap_err()
        )
    };

    let error = compile(
        Config::new(),
        "syntax = \"proto3\";\nmessage Broken { Missing field = 1; }\n",
    );
    assert!(error.contains("broken.proto:2:"), "{error}");
    assert!(error.contains("Missing"), "{error}");

    let error = compile(
        Config::new().package_root("a,b"),
        "syntax = \"proto3\";\nmessage Fine {}\n",
    );
    assert!(error.contains("invalid trevrpc option"), "{error}");

    let error = compile(Config::new(), "edition = \"2023\";\nmessage New {}\n");
    assert!(error.contains("broken.proto:1:"), "{error}");
    assert!(error.contains("Config::protoc"), "{error}");
}
