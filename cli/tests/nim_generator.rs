//! `protoc-gen-trevrpc-nim`, as `trevrpc` runs it, on every proto of `tests/nim` with each set of
//! options, against the files and errors of `tests/nim/expected`: a change to the plugin's output
//! must change them too.
//!
//! `TREVRPC_NIM_PLUGIN` names the plugin's executable; the Nix checks build it from `trevrpc-nim`,
//! and locally:
//!
//! ```sh
//! plugin=$(nix build --no-link --print-out-paths .#trevrpc-nim.protocGen)/bin/protoc-gen-trevrpc-nim
//! TREVRPC_NIM_PLUGIN=$plugin cargo test -p trevrpc-cli --test nim_generator -- --ignored
//! ```
//!
//! `TREVRPC_BLESS=1` with those writes the expected files again.

#[path = "support/generators.rs"]
mod generators;

use generators::{Case, Generator};

const NIM: Generator = Generator {
    name: "trevrpc-nim",
    corpus: "nim",
    variable: "TREVRPC_NIM_PLUGIN",
    cases: CASES,
};

const CASES: &[Case] = &[
    // Every shape of method, message types of other files, and names that Nim or the library has. A
    // file without services gets no module.
    Case::ok("shapes", "shapes", &[]),
    // With the rules of requests, which protovalidate-nim's modules have.
    Case::ok("rules", "shapes", &["rules"]),
    // With those that leave rules that make no sense to the requests, which other modules have.
    Case::ok("rules-deferred", "shapes", &["rules_deferred"]),
    // Every (trevrpc.method) option, and messages with a redacted field, which aren't compressed.
    Case::ok("options", "options", &[]),
    // Editions 2023 and 2024, with `import option`, and proto2 groups.
    Case::ok("editions", "editions", &[]),
    Case::fails(
        "error-parameter",
        "shapes",
        &["x=y"],
        "protoc-gen-trevrpc-nim takes rules or rules_deferred, got \"x=y\"",
    ),
    Case::fails(
        "error-compression",
        "errors/compression",
        &[],
        "errs.StreamUnary.Unary: COMPRESSION_STREAM requires a streaming method",
    ),
    Case::fails(
        "error-unknown-compression",
        "errors/unknown_compression",
        &[],
        "errs.Unknown.Stream: unknown compression 5",
    ),
    Case::fails(
        "error-request-delivery",
        "errors/request_delivery",
        &[],
        "errs.S.Bad: a request_delivery other than DELIVERY_UNSPECIFIED requires a \
         client-streaming or bidirectional method",
    ),
    Case::fails(
        "error-response-delivery",
        "errors/response_delivery",
        &[],
        "errs.S.Bad: a response_delivery other than DELIVERY_UNSPECIFIED requires a \
         server-streaming or bidirectional method",
    ),
    Case::fails(
        "error-urgency",
        "errors/urgency",
        &[],
        "errs.S.Bad: priority urgency 8 is above 7",
    ),
    Case::fails(
        "error-early-data",
        "errors/early_data",
        &[],
        "errs.S.Upload: early_data requires a unary or server-streaming method",
    ),
    Case::fails(
        "error-files",
        "errors/files",
        &[],
        "errs.a.A.Urgency: priority urgency 10 is above 7",
    ),
];

#[test]
#[ignore = "needs TREVRPC_NIM_PLUGIN, the protoc-gen-trevrpc-nim to test"]
fn protoc_gen_trevrpc_nim_writes_the_expected_files_and_errors() {
    NIM.check_expected();
}
