"use strict";
// Loads the addon that trevrpc-rust/crates/trevrpc-napi builds: the one TREVRPC_NATIVE names, one
// built next to this file for a checkout, or the one of the package for this platform, which npm
// installs as an optional dependency.
const { existsSync } = require("node:fs");
const { join } = require("node:path");

/** The platforms that have a package, `@trevrpc/native-<platform>`. */
const Platforms = [
  "darwin-arm64",
  "linux-arm64-gnu",
  "linux-arm64-musl",
  "linux-x64-gnu",
  "linux-x64-musl",
  "win32-x64",
];

/** Whether Node.js runs on musl, as on Alpine. */
function isMusl() {
  // Network interfaces, which take a while, say nothing about it.
  process.report.excludeNetwork = true;
  return process.report.getReport().header.glibcVersionRuntime === undefined;
}

function platform() {
  const name = `${process.platform}-${process.arch}`;
  return process.platform === "linux" ? `${name}-${isMusl() ? "musl" : "gnu"}` : name;
}

function load() {
  const { TREVRPC_NATIVE } = process.env;
  if (TREVRPC_NATIVE) {
    return require(TREVRPC_NATIVE);
  }
  const local = join(__dirname, "trevrpc.node");
  if (existsSync(local)) {
    return require(local);
  }
  const name = platform();
  if (!Platforms.includes(name)) {
    throw new Error(`it has no build for ${name}, only for ${Platforms.join(", ")}`);
  }
  try {
    return require(`@trevrpc/native-${name}`);
  } catch (error) {
    if (error.code !== "MODULE_NOT_FOUND") {
      throw error;
    }
    throw new Error(
      `@trevrpc/native-${name} isn't installed: it is an optional dependency, which npm leaves out with --omit=optional or a lockfile made on another platform`,
      { cause: error },
    );
  }
}

module.exports = load();
