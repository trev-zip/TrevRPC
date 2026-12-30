# AGENTS.md

## Task Completion Requirements

- While implementation is in progress, use the focused tests of the runtimes you change, `interop/run.py`, or individual Nix derivation builds. [`CONTRIBUTING.md`](CONTRIBUTING.md#check) has each runtime's test and lint commands.
- Do not repeatedly run the full `nix flake check` during intermediate implementation or review stages; it is intentionally reserved for the final completion gate. Run it earlier only when diagnosing a specific Nix integration failure that cannot be isolated more narrowly.
- Once the implementation and focused verification have stabilized, intent-to-add (`git add -N`) every new file so Nix can see it, run `nix fmt`, and run the full `nix flake check` exactly once before considering the task completed, except in these cases:
  - A change to Markdown files alone needs only `nix fmt`. The website's tests read `wiki/Benchmarks.md`, `wiki/Kotlin-Guide.md` and `wiki/Streaming-Media.md`, so also run `nix build --no-link .#trevrpc-web` after changing those.
  - When a task spans several pull requests, run the focused tests and linters for each, and leave the full check to CI.
- `nix flake check` leaves out the packages for other platforms that a release publishes. After changing how those are built, also run `flake-release --build releases.<job>` for each release job that publishes them, such as `releases.swift` ([`nix/releases.nix`](nix/releases.nix)). It is in the dev shell.
- `nix fmt` must be used for formatting.
- When a test fails in a way your change can't explain (for example, it passes on a rerun of the same code, or fails in code you didn't touch), treat it as flaky and file an issue straight away, without asking first. Search open issues first. If one already covers the test, comment on it with the new occurrence instead of filing another. Either way, include the test name, the command you ran, the commit, the failure output, how often it failed across reruns, and anything relevant about the environment, such as machine load or running under `nix flake check`. Don't disable, skip or loosen the test to get it passing. Fix it in the current change only if the change caused it, or if it would keep failing the CI of the change's pull request. In that second case, fix it in a commit of its own and say so in the pull request description, instead of filing an issue. Mention the issue or the fix in your final summary.

## Working on Issues

Several agents work on this repository at once, all through the same Forgejo account, so claim an issue with a comment before you work on it. Post the comments below without asking first.

- Before starting, read the issue's comments and look for open pull requests that reference it. If another agent has claimed it, or a pull request already covers it, don't start: tell the user where that work is. If the claim looks abandoned, for example because its worktree is gone, say so, and take it over only if the user agrees.
- Otherwise, claim it before you investigate or change code. Create your branch first, then comment with the host, the worktree's directory name and the branch, such as "Working on this on `desktop`, in worktree `t3-4c659d8d-d8aa0c6876f770ae`, on branch `fix/issue-123`." Then read the comments again: if another agent's claim came before yours, withdraw yours and leave the issue to them.
- A claim ends when its pull request is merged or closed. If you stop before that, comment that the issue is free again, with what you found and where any unfinished work is.
- Subagents work under the claim of the agent that started them. Filing, triaging or commenting on an issue needs no claim.

## Version Control Requirements

- Commit, push, open pull requests and request reviews only when the user asks for it. Being told to start on a task isn't such a request: when the work is done and verified, report it and ask.
- Commit messages created by agents must follow [Conventional Commits 1.0.0](https://www.conventionalcommits.org/en/v1.0.0/).
- Commits created by agents must include an `Assisted-by: [tool name] ([primary model name and version])` Git commit trailer.
- Branch names created by agents must follow [Conventional Branch 1.0.0](https://conventionalbranch.org/v1.0.0/).
- Issues created by agents must follow `.forgejo/ISSUE_TEMPLATE/issue.md`, including its title format and labeling instructions.
- In pull request descriptions and commit messages, put a closing keyword (`close`, `closes`, `closed`, `fix`, `fixes`, `fixed`, `resolve`, `resolves`, `resolved`) right before an issue reference only when the change should close that issue, and a reopening keyword (`reopen`, `reopens`, `reopened`) only when it should reopen it. Forgejo acts on the keyword on merge wherever it appears, even in a negated sentence such as "this does not close #123". Refer to an issue that stays as it is as "Refs #123" or "#123 stays open".
- `wiki/` holds the project wiki's pages. Change them in the same commits as the code they document; the `wiki` workflow publishes them to the wiki when they reach `main`. Don't edit or push to the wiki itself, which the workflow refuses to overwrite.

## Upstream Projects

Before writing an issue, a pull request or a comment for another project, read its contributing guide and AI policy. Several of our dependencies want these in a person's own words, or only accept them from a person, among them quinn, hyperium (h3 and hyper), quic-go, zizmor, nixpkgs and Erlang/OTP. For those, don't post anything. Give the user the facts instead, such as a verified reproducer, versions, logs, links to the code and related issues, so that they can write it. Prepare code only as far as the project's policy allows.

## Project Snapshot

TrevRPC is a Remote Procedure Call (RPC) framework like gRPC, but uses QUIC as the transport protocol instead of HTTP/2.

The table in [`CONTRIBUTING.md`](CONTRIBUTING.md#getting-started) says what each directory holds, and each runtime's `README.md` describes it. Keep such details there: this section is only for what shapes design decisions across the repository.

- Scope is deliberately small: servers in Go, Rust, Erlang (with Gleam and Elixir) and Node.js, clients in those and in Python, Kotlin (Android) and Swift (iOS), and a browser client in JavaScript. The Nim client and server (`trevrpc-nim/`), and the C ABI below them (`trevrpc-rust/crates/trevrpc-ffi`), are early.
- QUIC is the primary transport: native QUIC, and WebTransport for browsers. TCP fallbacks, all served from one TCP listener, cover networks that block UDP and browsers without WebTransport: QMux over TLS for native clients and QMux over WebSocket for browsers.
- Each language uses exactly one QUIC stack and one QMux implementation. Go, Rust and the browser client have their own in-tree QMux.
- Erlang, Node.js, Python, Kotlin, Swift and Nim run on `trevrpc-rust`, through the bindings in `trevrpc-rust/crates/`, which share `trevrpc-binding`. Change networking and protocol behavior in `trevrpc-rust`, not in a binding or in the language on top of it.
- Every client must work against every server over every transport that both speak, which `interop/` tests.
- `cli/` is `trevrpc`, the code generator. It compiles protos in-process with libprotoc, and runs the other languages' `protoc-gen-trevrpc-<language>` plugins as protoc does. Only the Rust generators are built in.

This repository is a VERY EARLY WIP. Proposing sweeping changes that improve long-term maintainability is encouraged.

## Core Priorities

1. Reliability first.
2. Performance second.
3. Keep behavior predictable under load and during failures (session restarts, reconnects, partial streams).

If a tradeoff is required, choose correctness and robustness over short-term convenience.

## Protocol Changes and Tests

- A change to the wire protocol, QMux, framing, compression, status codes or metadata has to update every implementation of it, the golden vectors in `testdata/`, the tests in `interop/`, and `wiki/Protocol-and-Wire-Format.md`. Do it in one pull request, or in steps that an open issue tracks.
- The same call has to behave the same in every runtime, including its deadlines, cancellation, errors, flow control and limits. When you fix a bug in one, check whether the others have it too.
- A fix needs a regression test that fails without it. Check that it does.
- Tests wait for signals from the code under test, not for sleeps or tight timeouts, which fail on a busy machine.
- Back a claimed speedup with measurements from `bench/`.

## Maintainability

Long term maintainability is a core priority. If you add new functionality, first check if there is shared logic that can be extracted to a separate module. Duplicate logic across multiple files is a code smell and should be avoided. Don't be afraid to change existing code. Don't take shortcuts by just adding local logic to solve a problem.
