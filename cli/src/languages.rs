//! The languages: the generators each runs, the files each of those generates, and which of
//! them gets each of the language's options, since most generators refuse options they don't know.

use crate::cargo::Crate;
use crate::fileoptions::FileOption;
use crate::gleamtool;
use crate::install::{Install, Package};
use crate::jar::Jar;
use crate::nimble;
use crate::plugin::{self, Runner};
use crate::runtime::{self, Companion, Rule, Runtime};
use crate::scope::Scope;
use crate::swiftpm;

/// A generator of a language.
#[derive(Clone, Copy)]
pub struct Plugin {
    /// The `<name>` of `protoc-gen-<name>`, which `--plugin-opt` and `--plugin-path` take.
    pub name: &'static str,
    pub runner: Runner,
    pub scope: Scope,
    /// How to install it, for the error when it can't be found and for `--install`.
    pub install: Option<Install>,
    /// Whether it is one of `TrevRPC`'s, which release with the runtimes at `TrevRPC`'s version, which
    /// `version` in `trevrpc.toml` pins.
    pub trevrpc: bool,
    /// The runtime other than `TrevRPC`'s that reads its code, at the versions its rule says.
    pub companion: Option<Companion>,
    /// The files, by the start of their import names, that it doesn't generate whatever its scope,
    /// as a runtime its code runs with ships their code.
    pub shipped: &'static [&'static str],
    /// The language's generators whose code it writes too, into the same files, so that it runs
    /// in their place, with their options.
    pub replaces: &'static [&'static str],
    /// What it writes for every file it is given, which older versions don't.
    pub writes: Option<Writes>,
}

/// A file that a generator writes for every proto it is given, for the error when it doesn't:
/// an older version that generates something else would otherwise leave the code out silently.
#[derive(Clone, Copy, Debug)]
pub struct Writes {
    /// What follows the proto's name without `.proto` in the file's, up to its extension.
    pub suffix: &'static str,
    /// What a version that doesn't write it does, and what to do about it.
    pub otherwise: &'static str,
}

const fn external(name: &'static str, scope: Scope, install: Install) -> Plugin {
    Plugin {
        name,
        runner: Runner::External,
        scope,
        install: Some(install),
        trevrpc: false,
        companion: None,
        shipped: &[],
        replaces: &[],
        writes: None,
    }
}

/// One of `TrevRPC`'s generators, which runs as its plugin.
const fn trevrpc(name: &'static str, scope: Scope, install: Install) -> Plugin {
    Plugin {
        trevrpc: true,
        ..external(name, scope, install)
    }
}

const fn builtin(builtin: plugin::Builtin, scope: Scope) -> Plugin {
    Plugin {
        name: builtin.name,
        runner: Runner::Builtin(builtin),
        scope,
        install: None,
        trevrpc: false,
        companion: None,
        shipped: &[],
        replaces: &[],
        writes: None,
    }
}

// Go: protobuf-go code for the files given only; that of imported files, trevrpc/options.proto
// included, ships in its own Go packages.
const GO: Plugin = external(
    "go",
    Scope::Own,
    Install::Package(Package::Go("google.golang.org/protobuf/cmd/protoc-gen-go")),
);
const TREVRPC_GO: Plugin = trevrpc(
    "trevrpc-go",
    Scope::Own,
    Install::Package(Package::Go(
        "trev.zip/llc/trevrpc/trevrpc-go/cmd/protoc-gen-trevrpc-go",
    )),
);
// Rust: the messages of every file whose messages the services use.
const PROST: Plugin = builtin(plugin::PROST, Scope::Used);
const BUFFA: Plugin = builtin(plugin::BUFFA, Scope::Used);
// Built in, at the version of the trevrpc-rust it is built with. Another that trevrpc.toml pins is
// built from its crate.
const TREVRPC_RUST: Plugin = Plugin {
    install: Some(Install::Cargo(Crate {
        name: "protoc-gen-trevrpc-rust",
    })),
    trevrpc: true,
    ..builtin(plugin::TREVRPC_RUST, Scope::Own)
};
// JavaScript: protobuf-es files import the files of every import, trevrpc/options_pb included.
const ES: Plugin = external(
    "es",
    Scope::Imports,
    Install::Package(Package::Npm("@bufbuild/protoc-gen-es")),
);
// It writes protoc-gen-es's code, with a codec for each message, so it takes protoc-gen-es's
// options and runs in its place.
const TREVRPC_JS: Plugin = Plugin {
    replaces: &["es"],
    writes: Some(Writes {
        suffix: "_pb",
        otherwise: "versions up to 1.14.1 write only the codecs, next to protoc-gen-es's code. \
                    Update @trevrpc/protoc-gen-trevrpc-js, and the version in trevrpc.toml if it \
                    pins one, or set codecs = false to run protoc-gen-es",
    }),
    ..trevrpc(
        "trevrpc-js",
        Scope::Imports,
        Install::Package(Package::Npm("@trevrpc/protoc-gen-trevrpc-js")),
    )
};
// Kotlin: protobuf-java code refers to the descriptors of every import. libprotoc runs protoc's
// Java generator in-process, unless --protoc names a protoc to run it with.
const JAVA: Plugin = Plugin {
    name: "java",
    runner: Runner::Protoc,
    scope: Scope::Imports,
    install: None,
    trevrpc: false,
    companion: Some(Companion {
        runtimes: &[runtime::PROTOBUF_JAVA],
        rule: Rule::NotNewer,
    }),
    shipped: &[],
    replaces: &[],
    writes: None,
};
// With lite, its messages run on protobuf-javalite, or on protobuf-java, which holds it.
const JAVA_LITE: Plugin = Plugin {
    companion: Some(Companion {
        runtimes: &[runtime::PROTOBUF_JAVALITE, runtime::PROTOBUF_JAVA],
        rule: Rule::NotNewer,
    }),
    ..JAVA
};
// protovalidate-javalite's runtime ships the classes of buf/validate's protos, for protobuf-javalite,
// so neither generator writes them again.
const SHIPPED_BY_PROTOVALIDATE: &[&str] = &["buf/validate/"];
const JAVA_LITE_VALIDATED: Plugin = Plugin {
    shipped: SHIPPED_BY_PROTOVALIDATE,
    ..JAVA_LITE
};
// The compiled protovalidate rules of the messages of every file protoc's Java generator writes, as
// an executable JAR on Maven Central, which runs on JDK 17 or later. Its runtime reads only the rules
// of its own release, which the plugin is installed and found at.
const PROTOVALIDATE_JAVALITE: Plugin = Plugin {
    companion: Some(Companion {
        runtimes: &[runtime::PROTOVALIDATE_JAVALITE],
        rule: Rule::Same,
    }),
    shipped: SHIPPED_BY_PROTOVALIDATE,
    ..external(
        "protovalidate-javalite",
        Scope::Imports,
        Install::Jar(Jar {
            group: "zip.trev.llc",
            artifact: "protovalidate-javalite-protoc-plugin",
            classifier: "jdk17",
            otherwise: "`nix shell git+https://trev.zip/llc/protovalidate-javalite.git`",
        }),
    )
};
// An executable JAR on Maven Central, which runs on JDK 21 or later.
const TREVRPC_KOTLIN: Plugin = trevrpc(
    "trevrpc-kotlin",
    Scope::Own,
    Install::Jar(Jar {
        group: "zip.trev.trevrpc",
        artifact: "protoc-gen-trevrpc-kotlin",
        classifier: "jdk21",
        otherwise: "`nix shell git+https://trev.zip/llc/TrevRPC.git#trevrpc-kotlin`",
    }),
);
// Python: protobuf-py modules import the modules of the messages they use.
const PY: Plugin = external(
    "py",
    Scope::Used,
    Install::Package(Package::Python("protoc-gen-py")),
);
const TREVRPC_PY: Plugin = trevrpc(
    "trevrpc-py",
    Scope::Own,
    Install::Package(Package::Python("protoc-gen-trevrpc-py")),
);
// Swift: a module needs the messages its files use.
const SWIFT: Plugin = external(
    "swift",
    Scope::Used,
    Install::Hint(
        "install swift-protobuf's protoc-gen-swift, for example with `brew install swift-protobuf`",
    ),
);
// Built from the trevrpc-swift package's mirror, which SwiftPM resolves it from. A Swift package or
// Xcode project needs neither: trevrpc-swift's TrevRPCGenerator build plugin runs it as it builds.
const TREVRPC_SWIFT: Plugin = trevrpc(
    "trevrpc-swift",
    Scope::Own,
    Install::SwiftPM(swiftpm::Product {
        repository: "https://github.com/trev-zip/trevrpc-swift",
        name: "protoc-gen-trevrpc-swift",
        otherwise: "build it with `swift build -c release --product protoc-gen-trevrpc-swift` in a \
                    package that depends on trevrpc-swift; a Swift package or Xcode project can \
                    generate its client with trevrpc-swift's TrevRPCGenerator build plugin instead",
    }),
);
// Erlang and Elixir: the message modules carry the messages they use from imported files. Their
// Hex packages build escripts with Mix.
const TREVRPC_ERLANG: Plugin = trevrpc(
    "trevrpc-erlang",
    Scope::Own,
    Install::Package(Package::Mix("protoc_gen_trevrpc_erlang")),
);
const TREVRPC_ELIXIR: Plugin = trevrpc(
    "trevrpc-elixir",
    Scope::Own,
    Install::Package(Package::Mix("protoc_gen_trevrpc_elixir")),
);
// Gleam: the types of every imported file, the well-known types included. A Gleam project runs it
// as a module of its dev dependency.
const TREVRPC_GLEAM: Plugin = trevrpc(
    "trevrpc-gleam",
    Scope::All,
    Install::Package(Package::Gleam(gleamtool::Tool {
        package: "protoc_gen_trevrpc_gleam",
        module: "protoc_gen_trevrpc_gleam/run",
    })),
);

// Nim: a module of messages imports those of every file its own imports, trevrpc/options_pb included,
// but the well-known types', which protobuf-nim has. It uses the internals of protobuf-nim, so the
// generator is the one of the protobuf-nim the project depends on. Nimble builds both generators with
// the packages of the runtimes.
const NIM: Plugin = Plugin {
    companion: Some(Companion {
        runtimes: &[runtime::PROTOBUF_NIM],
        rule: Rule::Same,
    }),
    ..external(
        "nim",
        Scope::Imports,
        Install::Package(Package::Nimble(nimble::PROTOBUF_NIM)),
    )
};
const TREVRPC_NIM: Plugin = trevrpc(
    "trevrpc-nim",
    Scope::Own,
    Install::Package(Package::Nimble(nimble::TREVRPC)),
);

/// The generators of a language, each with its options.
pub type Plan = Vec<(Plugin, Vec<String>)>;

/// A key of a language's table in `trevrpc.toml` that gives one of its options (see
/// [`crate::config`]): each option that `trevrpc` reads or routes to particular generators, and
/// each option of `TrevRPC`'s generators. The others go in the table's `opt`.
#[derive(Debug, Clone, Copy)]
pub struct Key {
    pub name: &'static str,
    /// The option: `<option>=<value>`, or for a [`Value::Map`], `<option><key>=<value>` for each
    /// entry, such as Go's `M<file>=<import path>`.
    pub option: &'static str,
    pub value: Value,
    /// What it does, which the schema of `trevrpc.toml` describes it with.
    pub help: &'static str,
}

/// What a [`Key`] takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Value {
    Text,
    /// A path, relative to `trevrpc.toml`.
    Path,
    Flag,
    /// One of these.
    Choice(&'static [&'static str]),
    /// Strings, each an option of its own, in order.
    List,
    /// A table of strings, each entry an option of its own.
    Map,
}

impl Key {
    /// Whether `option`, as `--<language>-opt` gives it, is one this key gives.
    pub fn gives(&self, option: &str) -> bool {
        match self.value {
            Value::Map => option.starts_with(self.option),
            _ => key(option) == self.option,
        }
    }
}

const fn typed(name: &'static str, option: &'static str, value: Value, help: &'static str) -> Key {
    Key {
        name,
        option,
        value,
        help,
    }
}

const PATHS: Value = Value::Choice(&["source_relative", "import"]);
const GO_KEYS: &[Key] = &[
    typed(
        "module",
        "module",
        Value::Text,
        "The Go import path the generated files go under, which both generators leave out of \
         their output paths",
    ),
    typed(
        "paths",
        "paths",
        PATHS,
        "Where both generators write each file: beside its proto (source_relative, the default \
         without module) or under its Go import path",
    ),
    typed(
        "import_paths",
        "M",
        Value::Map,
        "The Go import path of each proto file, as M<file>=<import path> options, over its \
         go_package",
    ),
    typed(
        "go_package_prefix",
        "go_package_prefix",
        Value::Text,
        "Gives each proto without a go_package <prefix>/<its directory>, as buf's managed mode \
         does",
    ),
    typed(
        "runtime_import",
        "runtime_import",
        Value::Text,
        "The Go import path of the TrevRPC runtime the services use",
    ),
    typed(
        "file_suffix",
        "file_suffix",
        Value::Text,
        "The suffix of protoc-gen-trevrpc-go's files, .trevrpc.go by default",
    ),
    typed(
        "service_prefix",
        "service_prefix",
        Value::Text,
        "A prefix for the names the services declare",
    ),
];
const RUST_KEYS: &[Key] = &[
    typed(
        "codec",
        "codec",
        Value::Choice(&["prost", "buffa"]),
        "The messages' library: prost (the default) or buffa, which editions files need",
    ),
    typed(
        "extern_paths",
        "extern_path=",
        Value::Map,
        "The Rust path of each protobuf package whose messages come from another crate",
    ),
    typed(
        "runtime_path",
        "runtime_path",
        Value::Text,
        "The Rust path of the TrevRPC runtime the services use",
    ),
    typed(
        "file_suffix",
        "file_suffix",
        Value::Text,
        "The suffix of the services' files",
    ),
    typed(
        "package_root",
        "package_root",
        Value::Text,
        "The Rust path the packages' modules are under",
    ),
    typed(
        "validate",
        "validate",
        Value::Flag,
        "Whether the services validate requests with protovalidate",
    ),
    typed(
        "views",
        "views",
        Value::Flag,
        "Whether the services take buffa's views of the requests, with codec = \"buffa\"",
    ),
];
const JS_KEYS: &[Key] = &[
    typed(
        "codecs",
        "codecs",
        Value::Flag,
        "Whether protoc-gen-trevrpc-js generates the code, with TrevRPC's message codecs, which is \
         the default: false runs protoc-gen-es instead, without them",
    ),
    typed(
        "json_types",
        "json_types",
        Value::Flag,
        "protoc-gen-es's json_types: types for the messages' JSON",
    ),
    typed(
        "valid_types",
        "valid_types",
        Value::Text,
        "protoc-gen-es's valid_types, such as legacy_required or protovalidate",
    ),
    typed(
        "erasable_syntax",
        "erasable_syntax",
        Value::Flag,
        "protoc-gen-es's erasable_syntax: TypeScript that erasing its types makes JavaScript",
    ),
];
const KOTLIN_KEYS: &[Key] = &[
    typed(
        "java_package_prefix",
        "java_package_prefix",
        Value::Text,
        "Gives each proto without a java_package <prefix>.<its package>, as buf's managed mode \
         does",
    ),
    typed(
        "java_multiple_files",
        "java_multiple_files",
        Value::Flag,
        "Gives each proto without java_multiple_files this value, but in edition 2024",
    ),
    typed(
        "runtime_package",
        "runtime_package",
        Value::Text,
        "The Kotlin package of the TrevRPC runtime the client uses",
    ),
    typed(
        "file_suffix",
        "file_suffix",
        Value::Text,
        "The suffix of protoc-gen-trevrpc-kotlin's files",
    ),
    typed(
        "paths",
        "paths",
        PATHS,
        "Where protoc-gen-trevrpc-kotlin writes each file: under its Kotlin package (import, the \
         default) or beside its proto",
    ),
    typed(
        "lite",
        "lite",
        Value::Flag,
        "Whether the Java messages are protobuf-javalite's, as Android apps use, rather than \
         protobuf-java's",
    ),
    typed(
        "validate",
        "validate",
        Value::Flag,
        "Whether to also compile the messages' protovalidate rules with \
         protoc-gen-protovalidate-javalite, which protobuf-javalite messages need to be validated; \
         it needs lite",
    ),
    typed(
        "allow_compilation_errors",
        "allow_compilation_errors",
        Value::Flag,
        "With validate, whether rules that can't be compiled fail the messages they check when \
         validated rather than failing generation",
    ),
];
const PYTHON_KEYS: &[Key] = &[
    typed(
        "no_fmt_off",
        "no_fmt_off",
        Value::Flag,
        "Whether to leave the fmt: off comment out of the generated files",
    ),
    typed(
        "escape_module_with_hash",
        "escape_module_with_hash",
        Value::Flag,
        "Whether a module named from a path that isn't a Python identifier gets a hash, so that \
         two can't collide",
    ),
    typed(
        "map_imports",
        "map_imports",
        Value::List,
        "<glob>:<module> mappings of the messages' modules, the first that matches winning",
    ),
];
const SWIFT_KEYS: &[Key] = &[
    typed(
        "visibility",
        "Visibility",
        Value::Choice(&["Internal", "Public", "Package"]),
        "The access level of what the generated files declare",
    ),
    typed(
        "proto_path_module_mappings",
        "ProtoPathModuleMappings",
        Value::Path,
        "protoc-gen-swift's module mappings file, which names the modules of the messages",
    ),
    typed(
        "file_naming",
        "FileNaming",
        Value::Choice(&["FullPath", "PathToUnderscores", "DropPath"]),
        "How the generated files are named from their protos' paths",
    ),
    typed(
        "empty_files",
        "EmptyFiles",
        Value::Flag,
        "Whether a proto without services gets a client file too, with no code",
    ),
];
const ERLANG_KEYS: &[Key] = &[
    typed(
        "msg_format",
        "msg_format",
        Value::Choice(&["maps", "records"]),
        "Whether gpb's messages are maps (the default) or records",
    ),
    typed(
        "module_prefix",
        "module_prefix",
        Value::Text,
        "A prefix for the generated modules' names",
    ),
    typed(
        "pb_suffix",
        "pb_suffix",
        Value::Text,
        "The suffix of the messages' modules, _pb by default",
    ),
    typed(
        "service_suffix",
        "service_suffix",
        Value::Text,
        "The suffix of the services' modules",
    ),
];
const ELIXIR_KEYS: &[Key] = &[
    typed(
        "module_prefix",
        "module_prefix",
        Value::Text,
        "A prefix for the generated modules' names, such as MyApp.Rpc",
    ),
    typed(
        "pb_prefix",
        "pb_prefix",
        Value::Text,
        "A prefix for the messages' modules",
    ),
    typed(
        "pb_suffix",
        "pb_suffix",
        Value::Text,
        "The suffix of the messages' modules",
    ),
];

/// A language, which `--<name> DIR` generates.
pub struct Language {
    pub name: &'static str,
    pub alias: Option<&'static str>,
    /// The flag of its options, `<name>-opt`.
    pub opt_flag: &'static str,
    pub help: &'static str,
    pub opt_help: &'static str,
    /// The `TrevRPC` runtime the generated code runs on.
    pub runtime: Runtime,
    /// Every generator that the language can run, whichever its options pick.
    pub generators: &'static [Plugin],
    /// The options that make the language run a generator it doesn't run by default, by the
    /// generator's name: `codecs=false` for `es`, `codec=buffa` for `buffa`, `lite` and
    /// `validate` for `protovalidate-javalite`.
    pub enabling: &'static [(&'static str, &'static [&'static str])],
    /// The file options its options set (see [`crate::fileoptions`]), which `trevrpc` takes
    /// rather than passing them to the generators.
    pub file_options: &'static [FileOption],
    /// The keys of its table in `trevrpc.toml` that give its options.
    pub keys: &'static [Key],
    plan: fn(&[String]) -> Result<Plan, String>,
}

impl Language {
    /// The generators to run, given the options of `--<name>-opt`, each `key` or `key=value`.
    pub fn plan(&self, options: &[String]) -> Result<Plan, String> {
        (self.plan)(options)
    }
}

pub const LANGUAGES: [Language; 10] = [
    Language {
        name: "go",
        alias: None,
        opt_flag: "go-opt",
        help: "Go: messages with protoc-gen-go and services with protoc-gen-trevrpc-go",
        opt_help: "Go option: go_package_prefix gives the protos without a go_package one under \
                   it, paths (source_relative unless module is given), module and M<file> go to \
                   both generators, runtime_import, file_suffix and service_prefix to \
                   protoc-gen-trevrpc-go, and the others to protoc-gen-go",
        runtime: Runtime::Go("trev.zip/llc/trevrpc/trevrpc-go"),
        generators: &[GO, TREVRPC_GO],
        enabling: &[],
        file_options: &[FileOption::GoPackagePrefix],
        keys: GO_KEYS,
        plan: |options| Ok(plan_go(options)),
    },
    Language {
        name: "rust",
        alias: None,
        opt_flag: "rust-opt",
        help: "Rust: prost or buffa messages and TrevRPC services, built in",
        opt_help: "Rust option: codec=buffa generates buffa messages instead of prost ones, \
                   which editions files need, extern_path goes to both generators, and the \
                   others, such as runtime_path, to the services'",
        runtime: Runtime::Cargo("trevrpc"),
        generators: &[PROST, BUFFA, TREVRPC_RUST],
        enabling: &[("buffa", &["codec=buffa"])],
        file_options: &[],
        keys: RUST_KEYS,
        plan: plan_rust,
    },
    Language {
        name: "js",
        alias: None,
        opt_flag: "js-opt",
        help: "JavaScript and TypeScript: messages, codecs and service descriptors with \
               protoc-gen-trevrpc-js",
        opt_help: "JavaScript option, such as target=ts, which goes to protoc-gen-trevrpc-js, \
                   which takes protoc-gen-es's options; codecs=false runs protoc-gen-es instead, \
                   without TrevRPC's message codecs",
        runtime: Runtime::Npm("trevrpc"),
        generators: &[ES, TREVRPC_JS],
        enabling: &[("es", &["codecs=false"])],
        file_options: &[],
        keys: JS_KEYS,
        plan: plan_js,
    },
    Language {
        name: "kotlin",
        alias: None,
        opt_flag: "kotlin-opt",
        help: "Kotlin: messages with protoc's Java generator, built in, and a client with \
               protoc-gen-trevrpc-kotlin",
        opt_help: "Kotlin option: java_package_prefix and java_multiple_files give the protos \
                   without those options them, runtime_package, file_suffix and paths go to \
                   protoc-gen-trevrpc-kotlin, lite to protoc's Java generator, validate with lite \
                   also compiles the protovalidate rules with protoc-gen-protovalidate-javalite, \
                   which allow_compilation_errors goes to, and the others go to protoc's Java \
                   generator",
        runtime: Runtime::Maven {
            group: "zip.trev.trevrpc",
            artifact: "core",
        },
        generators: &[JAVA, TREVRPC_KOTLIN, PROTOVALIDATE_JAVALITE],
        enabling: &[("protovalidate-javalite", &["lite", "validate"])],
        file_options: &[FileOption::JavaPackagePrefix, FileOption::JavaMultipleFiles],
        keys: KOTLIN_KEYS,
        plan: plan_kotlin,
    },
    Language {
        name: "python",
        alias: Some("py"),
        opt_flag: "python-opt",
        help: "Python: messages with protoc-gen-py and a client with protoc-gen-trevrpc-py",
        opt_help: "Python option: no_fmt_off, escape_module_with_hash and map_imports go to both \
                   generators, and the others to protoc-gen-py",
        runtime: Runtime::Python("trevrpc"),
        generators: &[PY, TREVRPC_PY],
        enabling: &[],
        file_options: &[],
        keys: PYTHON_KEYS,
        plan: |options| Ok(plan_python(options)),
    },
    Language {
        name: "swift",
        alias: None,
        opt_flag: "swift-opt",
        help: "Swift: messages with protoc-gen-swift and a client with protoc-gen-trevrpc-swift",
        opt_help: "Swift option: Visibility, ProtoPathModuleMappings and FileNaming go to both \
                   generators, EmptyFiles to protoc-gen-trevrpc-swift, and the others to \
                   protoc-gen-swift",
        runtime: Runtime::Swift("trevrpc-swift"),
        generators: &[SWIFT, TREVRPC_SWIFT],
        enabling: &[],
        file_options: &[],
        keys: SWIFT_KEYS,
        plan: |options| Ok(plan_swift(options)),
    },
    Language {
        name: "erlang",
        alias: None,
        opt_flag: "erlang-opt",
        help: "Erlang: gpb's messages and services with protoc-gen-trevrpc-erlang",
        opt_help: "Erlang option, such as msg_format=records",
        runtime: Runtime::Hex("trevrpc"),
        generators: &[TREVRPC_ERLANG],
        enabling: &[],
        file_options: &[],
        keys: ERLANG_KEYS,
        plan: |options| Ok(plan_erlang(options)),
    },
    Language {
        name: "gleam",
        alias: None,
        opt_flag: "gleam-opt",
        help: "Gleam: types, shims, services and gpb's modules with protoc-gen-trevrpc-gleam",
        opt_help: "Gleam option, which protoc-gen-trevrpc-gleam takes none of",
        runtime: Runtime::Hex("trevrpc"),
        generators: &[TREVRPC_GLEAM],
        enabling: &[],
        file_options: &[],
        keys: &[],
        plan: |options| Ok(plan_gleam(options)),
    },
    Language {
        name: "elixir",
        alias: None,
        opt_flag: "elixir-opt",
        help: "Elixir: gpb's messages and services with protoc-gen-trevrpc-elixir",
        opt_help: "Elixir option, such as module_prefix=MyApp.Rpc",
        runtime: Runtime::Hex("trevrpc"),
        generators: &[TREVRPC_ELIXIR],
        enabling: &[],
        file_options: &[],
        keys: ELIXIR_KEYS,
        plan: |options| Ok(plan_elixir(options)),
    },
    Language {
        name: "nim",
        alias: None,
        opt_flag: "nim-opt",
        help: "Nim: messages with protoc-gen-nim and services with protoc-gen-trevrpc-nim, as \
               importProto makes them while Nim compiles",
        opt_help: "Nim option, which goes to protoc-gen-nim: those of protoc-gen-trevrpc-nim need \
                   protoc-gen-nim-rules, which trevrpc does not run",
        runtime: Runtime::Nimble(nimble::TREVRPC.name),
        generators: &[NIM, TREVRPC_NIM],
        enabling: &[],
        file_options: &[],
        keys: &[],
        plan: |options| Ok(plan_nim(options)),
    },
];

/// The key of an option, before its `=`.
fn key(option: &str) -> &str {
    option.split_once('=').map_or(option, |(key, _)| key)
}

/// Splits `options` between two generators: `shared` keys go to both, `second` keys to the
/// second, and the others to the first.
fn split(
    options: &[String],
    shared: impl Fn(&str) -> bool,
    second: impl Fn(&str) -> bool,
) -> (Vec<String>, Vec<String>) {
    let (mut first_options, mut second_options) = (Vec::new(), Vec::new());
    for option in options {
        let key = key(option);
        if shared(key) {
            first_options.push(option.clone());
            second_options.push(option.clone());
        } else if second(key) {
            second_options.push(option.clone());
        } else {
            first_options.push(option.clone());
        }
    }
    (first_options, second_options)
}

fn plan_go(options: &[String]) -> Plan {
    // protogen, which both generators build on, takes these: they place the output, which must
    // agree.
    let (mut messages, mut services) = split(
        options,
        |key| matches!(key, "paths" | "module") || key.starts_with('M'),
        |key| matches!(key, "runtime_import" | "file_suffix" | "service_prefix"),
    );
    // protoc-gen-trevrpc-go writes files beside their protos without paths or module, and
    // protoc-gen-go under their import paths, so both get protoc-gen-trevrpc-go's default.
    if !options
        .iter()
        .any(|option| matches!(key(option), "paths" | "module"))
    {
        messages.insert(0, "paths=source_relative".to_owned());
        services.insert(0, "paths=source_relative".to_owned());
    }
    vec![(GO, messages), (TREVRPC_GO, services)]
}

fn plan_rust(options: &[String]) -> Result<Plan, String> {
    let mut messages_plugin = PROST;
    for option in options {
        if key(option) == "codec" {
            messages_plugin = match option.split_once('=').map(|(_, value)| value) {
                Some("prost") => PROST,
                Some("buffa") => BUFFA,
                _ => {
                    return Err(format!(
                        "unknown Rust option {option:?}: expected codec=prost or codec=buffa"
                    ));
                }
            };
        }
    }
    // The services' generator takes every option but extern_path's, which both take.
    let (messages, services) = split(options, |key| key == "extern_path", |_| true);
    Ok(vec![(messages_plugin, messages), (TREVRPC_RUST, services)])
}

/// The value of the flag `option` of `language`, `key`, `key=true` or `key=false`, which `trevrpc`
/// reads itself.
fn flag(language: &str, option: &str) -> Result<bool, String> {
    let key = key(option);
    match option.strip_prefix(key) {
        Some("" | "=true") => Ok(true),
        Some("=false") => Ok(false),
        _ => Err(format!(
            "unknown {language} option {option:?}: expected {key}, {key}=true or {key}=false"
        )),
    }
}

fn plan_js(options: &[String]) -> Result<Plan, String> {
    let mut codecs = true;
    let mut others = Vec::new();
    for option in options {
        if key(option) == "codecs" {
            codecs = flag("JavaScript", option)?;
        } else {
            others.push(option.clone());
        }
    }
    // protoc-gen-trevrpc-js takes protoc-gen-es's options, so either takes them all.
    let generator = if codecs { TREVRPC_JS } else { ES };
    Ok(vec![(generator, others)])
}

fn plan_kotlin(options: &[String]) -> Result<Plan, String> {
    let (mut lite, mut validate, mut allow_compilation_errors) = (false, false, false);
    let mut others = Vec::new();
    for option in options {
        match key(option) {
            "lite" => lite = flag("Kotlin", option)?,
            "validate" => validate = flag("Kotlin", option)?,
            "allow_compilation_errors" => allow_compilation_errors = flag("Kotlin", option)?,
            _ => others.push(option.clone()),
        }
    }
    let (mut messages, client) = split(
        &others,
        |_| false,
        |key| matches!(key, "runtime_package" | "file_suffix" | "paths"),
    );
    // protoc's Java generator takes lite without a value, and lite=false as lite.
    if lite {
        messages.insert(0, "lite".to_owned());
    }
    match (lite, validate) {
        (_, false) if allow_compilation_errors => Err(
            "the Kotlin option allow_compilation_errors goes to protoc-gen-protovalidate-javalite, \
             which only validate runs"
                .to_owned(),
        ),
        (false, false) => Ok(vec![(JAVA, messages), (TREVRPC_KOTLIN, client)]),
        (true, false) => Ok(vec![(JAVA_LITE, messages), (TREVRPC_KOTLIN, client)]),
        (false, true) => Err(
            "the Kotlin option validate compiles the protovalidate rules of protobuf-javalite \
             messages, so it needs lite: protobuf-java messages are validated from their \
             descriptors, by zip.trev.trevrpc:protovalidate, with nothing more generated"
                .to_owned(),
        ),
        (true, true) => {
            let rules = if allow_compilation_errors {
                vec!["allow_compilation_errors".to_owned()]
            } else {
                Vec::new()
            };
            Ok(vec![
                (JAVA_LITE_VALIDATED, messages),
                (TREVRPC_KOTLIN, client),
                (PROTOVALIDATE_JAVALITE, rules),
            ])
        }
    }
}

fn plan_python(options: &[String]) -> Plan {
    // trevrpc-py takes only the options of protobuf-py's plugin framework, which protoc-gen-py
    // takes too: escape_module_with_hash and map_imports name the messages' modules, which must
    // agree, and no_fmt_off the files' preamble.
    let (messages, client) = split(
        options,
        |key| {
            matches!(
                key,
                "escape_module_with_hash" | "map_imports" | "no_fmt_off"
            )
        },
        |_| false,
    );
    vec![(PY, messages), (TREVRPC_PY, client)]
}

fn plan_swift(options: &[String]) -> Plan {
    // trevrpc-swift names message types, imports their modules and names its files as
    // protoc-gen-swift does. EmptyFiles is its own.
    let (messages, client) = split(
        options,
        |key| matches!(key, "Visibility" | "ProtoPathModuleMappings" | "FileNaming"),
        |key| key == "EmptyFiles",
    );
    vec![(SWIFT, messages), (TREVRPC_SWIFT, client)]
}

fn plan_erlang(options: &[String]) -> Plan {
    vec![(TREVRPC_ERLANG, options.to_vec())]
}

fn plan_gleam(options: &[String]) -> Plan {
    vec![(TREVRPC_GLEAM, options.to_vec())]
}

fn plan_elixir(options: &[String]) -> Plan {
    vec![(TREVRPC_ELIXIR, options.to_vec())]
}

fn plan_nim(options: &[String]) -> Plan {
    vec![(NIM, options.to_vec()), (TREVRPC_NIM, Vec::new())]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plan(language: &str, options: &[&str]) -> Vec<(&'static str, Vec<String>)> {
        let options: Vec<String> = options.iter().map(|option| (*option).to_owned()).collect();
        LANGUAGES
            .iter()
            .find(|candidate| candidate.name == language)
            .unwrap()
            .plan(&options)
            .unwrap()
            .into_iter()
            .map(|(plugin, options)| (plugin.name, options))
            .collect()
    }

    fn strings(options: &[&str]) -> Vec<String> {
        options.iter().map(|option| (*option).to_owned()).collect()
    }

    #[test]
    fn go_options_go_to_the_generators_that_take_them() {
        assert_eq!(
            plan(
                "go",
                &[
                    "paths=source_relative",
                    "Mfoo.proto=example.com/foo",
                    "service_prefix=X",
                    "annotate_code"
                ]
            ),
            [
                (
                    "go",
                    strings(&[
                        "paths=source_relative",
                        "Mfoo.proto=example.com/foo",
                        "annotate_code"
                    ])
                ),
                (
                    "trevrpc-go",
                    strings(&[
                        "paths=source_relative",
                        "Mfoo.proto=example.com/foo",
                        "service_prefix=X"
                    ])
                ),
            ]
        );
    }

    /// protoc-gen-go's old `import_path`, which neither generator takes any more, goes to
    /// protoc-gen-go alone, which reports it, rather than to trevrpc-go as a protogen option.
    #[test]
    fn go_import_path_goes_to_the_messages_generator_only() {
        assert_eq!(
            plan("go", &["paths=import", "import_path=example.com/x"]),
            [
                (
                    "go",
                    strings(&["paths=import", "import_path=example.com/x"])
                ),
                ("trevrpc-go", strings(&["paths=import"])),
            ]
        );
    }

    #[test]
    fn go_files_go_beside_their_protos_unless_told_otherwise() {
        assert_eq!(
            plan("go", &[]),
            [
                ("go", strings(&["paths=source_relative"])),
                ("trevrpc-go", strings(&["paths=source_relative"]))
            ]
        );
        assert_eq!(
            plan("go", &["module=example.com/app"]),
            [
                ("go", strings(&["module=example.com/app"])),
                ("trevrpc-go", strings(&["module=example.com/app"]))
            ]
        );
    }

    #[test]
    fn rust_codec_picks_the_messages_generator() {
        assert_eq!(
            plan(
                "rust",
                &["codec=buffa", "extern_path=.a=::a", "runtime_path=::t"]
            ),
            [
                ("buffa", strings(&["extern_path=.a=::a"])),
                (
                    "trevrpc-rust",
                    strings(&["codec=buffa", "extern_path=.a=::a", "runtime_path=::t"])
                ),
            ]
        );
        assert_eq!(
            plan("rust", &[]).first().map(|(name, _)| *name),
            Some("prost")
        );
        assert!(LANGUAGES[1].plan(&strings(&["codec=json"])).is_err());
    }

    #[test]
    fn js_codecs_are_the_default_and_either_generator_takes_every_option() {
        let options = [
            "json_types=true",
            "valid_types=legacy_required",
            "erasable_syntax=true",
            "target=ts",
        ];
        assert_eq!(plan("js", &options), [("trevrpc-js", strings(&options))]);
        let with = |codecs| [&[codecs][..], &options].concat();
        for codecs in ["codecs", "codecs=true"] {
            assert_eq!(
                plan("js", &with(codecs)),
                [("trevrpc-js", strings(&options))]
            );
        }
        assert_eq!(
            plan("js", &with("codecs=false")),
            [("es", strings(&options))]
        );
        assert!(LANGUAGES[2].plan(&strings(&["codecs=no"])).is_err());
    }

    /// The options of protobuf-py's plugin framework go to both generators, so that the client
    /// imports the messages from the modules protoc-gen-py writes them to.
    #[test]
    fn python_framework_options_go_to_both_generators() {
        assert_eq!(
            plan(
                "python",
                &[
                    "init_files=false",
                    "map_imports=lib/**:vendor",
                    "escape_module_with_hash"
                ]
            ),
            [
                (
                    "py",
                    strings(&[
                        "init_files=false",
                        "map_imports=lib/**:vendor",
                        "escape_module_with_hash"
                    ])
                ),
                (
                    "trevrpc-py",
                    strings(&["map_imports=lib/**:vendor", "escape_module_with_hash"])
                )
            ]
        );
    }

    #[test]
    fn kotlin_lite_goes_to_java() {
        assert_eq!(
            plan("kotlin", &["lite", "paths=source_relative"]),
            [
                ("java", strings(&["lite"])),
                ("trevrpc-kotlin", strings(&["paths=source_relative"]))
            ]
        );
        // As trevrpc.toml's lite key gives it: protoc's Java generator would take lite=false for
        // lite.
        assert_eq!(
            plan("kotlin", &["lite=true", "annotate_code"]),
            [
                ("java", strings(&["lite", "annotate_code"])),
                ("trevrpc-kotlin", Vec::new())
            ]
        );
        assert_eq!(
            plan("kotlin", &["lite=false"]),
            [("java", Vec::new()), ("trevrpc-kotlin", Vec::new())]
        );
    }

    /// protobuf-javalite's messages run on protobuf-javalite, or on protobuf-java, and
    /// protobuf-java's on protobuf-java alone.
    #[test]
    fn kotlin_messages_name_the_runtimes_that_run_them() {
        let runtimes = |options: &[&str]| {
            let language = LANGUAGES.iter().find(|l| l.name == "kotlin").unwrap();
            let plan = language.plan(&strings(options)).unwrap();
            let (java, _) = plan.first().unwrap();
            let companion = java.companion.unwrap();
            assert_eq!(companion.rule, Rule::NotNewer);
            companion
                .runtimes
                .iter()
                .map(|runtime| runtime.name())
                .collect::<Vec<_>>()
        };
        assert_eq!(runtimes(&[]), ["com.google.protobuf:protobuf-java"]);
        assert_eq!(
            runtimes(&["lite"]),
            [
                "com.google.protobuf:protobuf-javalite",
                "com.google.protobuf:protobuf-java"
            ]
        );
    }

    /// `validate` runs protoc-gen-protovalidate-javalite, with `allow_compilation_errors` alone,
    /// on the files of the Java messages but buf/validate's, whose classes its runtime ships.
    #[test]
    fn kotlin_validate_compiles_the_rules_of_lite_messages() {
        let language = LANGUAGES.iter().find(|l| l.name == "kotlin").unwrap();
        let kotlin = |options: &[&str]| language.plan(&strings(options));
        let plan = kotlin(&[
            "lite",
            "validate",
            "allow_compilation_errors",
            "paths=import",
        ])
        .unwrap();
        let summary: Vec<(&str, Vec<String>, &[&str])> = plan
            .iter()
            .map(|(plugin, options)| (plugin.name, options.clone(), plugin.shipped))
            .collect();
        assert_eq!(
            summary,
            [
                ("java", strings(&["lite"]), &["buf/validate/"][..]),
                ("trevrpc-kotlin", strings(&["paths=import"]), &[][..]),
                (
                    "protovalidate-javalite",
                    strings(&["allow_compilation_errors"]),
                    &["buf/validate/"][..]
                ),
            ]
        );
        let (rules, _) = plan.last().unwrap();
        assert_eq!(rules.scope, Scope::Imports);
        assert_eq!(rules.companion.unwrap().rule, Rule::Same);
        assert_eq!(
            plan.first().unwrap().0.scope,
            rules.scope,
            "the rules of every message the Java generator writes"
        );
        assert!(
            kotlin(&["validate"])
                .err()
                .unwrap()
                .contains("validate compiles the protovalidate rules of protobuf-javalite")
        );
        assert!(
            kotlin(&["lite", "allow_compilation_errors"])
                .err()
                .unwrap()
                .contains("only validate runs")
        );
        // Off, as trevrpc.toml writes it, it is as though it weren't given.
        assert_eq!(
            kotlin(&[
                "lite=true",
                "validate=false",
                "allow_compilation_errors=false"
            ])
            .unwrap()
            .len(),
            2
        );
        assert!(
            kotlin(&["lite=yes"])
                .err()
                .unwrap()
                .contains("expected lite, lite=true or lite=false")
        );
    }

    #[test]
    fn swift_module_mappings_visibility_and_file_naming_go_to_both_generators() {
        assert_eq!(
            plan(
                "swift",
                &[
                    "Visibility=Public",
                    "ProtoPathModuleMappings=mappings.txt",
                    "FileNaming=DropPath",
                    "EmptyFiles=true",
                    "UseAccessLevelOnImports=true"
                ]
            ),
            [
                (
                    "swift",
                    strings(&[
                        "Visibility=Public",
                        "ProtoPathModuleMappings=mappings.txt",
                        "FileNaming=DropPath",
                        "UseAccessLevelOnImports=true"
                    ])
                ),
                (
                    "trevrpc-swift",
                    strings(&[
                        "Visibility=Public",
                        "ProtoPathModuleMappings=mappings.txt",
                        "FileNaming=DropPath",
                        "EmptyFiles=true"
                    ])
                )
            ]
        );
    }

    /// Every generator a plan runs is one of the language's, and each enabling option runs its
    /// generator.
    #[test]
    fn generators_list_every_generator_a_plan_runs() {
        for language in &LANGUAGES {
            let names: Vec<&str> = language
                .generators
                .iter()
                .map(|plugin| plugin.name)
                .collect();
            let mut variants = vec![Vec::new()];
            for (generator, options) in language.enabling {
                let plan = language.plan(&strings(options)).unwrap();
                assert!(
                    plan.iter().any(|(plugin, _)| plugin.name == *generator),
                    "{options:?} runs {generator}"
                );
                variants.push(strings(options));
            }
            for replaced in language
                .generators
                .iter()
                .flat_map(|plugin| plugin.replaces)
            {
                assert!(
                    names.contains(replaced),
                    "{} lists {replaced}",
                    language.name
                );
            }
            for options in variants {
                for (plugin, _) in language.plan(&options).unwrap() {
                    assert!(
                        names.contains(&plugin.name),
                        "{} lists {}",
                        language.name,
                        plugin.name
                    );
                }
            }
        }
    }

    /// The keys of a language's table are distinct from each other, from `out` and `opt`, and from
    /// the tables of its generators, and none gives an option that another gives.
    #[test]
    fn keys_name_one_thing_each() {
        for language in &LANGUAGES {
            let mut names = vec!["out", "opt"];
            names.extend(language.generators.iter().map(|plugin| plugin.name));
            for key in language.keys {
                assert!(
                    !names.contains(&key.name),
                    "{}: {} names two things",
                    language.name,
                    key.name
                );
                names.push(key.name);
                let sample = format!("{}x=1", key.option);
                for other in language.keys.iter().filter(|other| other.name != key.name) {
                    assert!(
                        !other.gives(&format!("{}=1", key.option)) && !other.gives(&sample),
                        "{}: {} and {} give one option",
                        language.name,
                        key.name,
                        other.name
                    );
                }
            }
        }
    }

    /// Each plugin of the Erlang family writes gpb's messages and the services, with every option.
    #[test]
    fn erlang_family_options_go_to_its_plugin() {
        assert_eq!(
            plan("erlang", &["msg_format=records"]),
            [("trevrpc-erlang", strings(&["msg_format=records"]))]
        );
        assert_eq!(plan("gleam", &[]), [("trevrpc-gleam", strings(&[]))]);
        assert_eq!(
            plan("elixir", &["module_prefix=MyApp.Rpc"]),
            [("trevrpc-elixir", strings(&["module_prefix=MyApp.Rpc"]))]
        );
    }

    /// Those of protoc-gen-trevrpc-nim are for modules that `trevrpc` does not generate.
    #[test]
    fn nim_options_go_to_the_messages_generator_only() {
        assert_eq!(
            plan("nim", &["x=y"]),
            [("nim", strings(&["x=y"])), ("trevrpc-nim", Vec::new())]
        );
    }
}
