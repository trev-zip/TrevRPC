// A project in a temporary directory, as a monorepo has it: protos in proto/ and shared/, which have
// no node_modules above them, and the app that imports them in web/.
import { execFile, spawnSync } from "node:child_process";
import {
  chmod,
  copyFile,
  mkdir,
  mkdtemp,
  realpath,
  rename,
  rm,
  symlink,
  writeFile,
} from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

const packageDirectory = fileURLToPath(new URL("..", import.meta.url));

/** The compilers to test: protoc, which every development shell has, and trevrpc if it is there. */
export const compilers = ["protoc", "trevrpc"].filter(
  (name) => spawnSync(name, ["--version"]).error === undefined,
);

export const protos = {
  "proto/app/v1/greeter.proto": `syntax = "proto3";

package app.v1;

import "common/v1/common.proto";
import "google/protobuf/timestamp.proto";

// Greets.
service Greeter {
  rpc Greet(GreetRequest) returns (GreetReply);
  rpc Watch(GreetRequest) returns (stream common.v1.Event);
}

message GreetRequest {
  string name = 1;
  common.v1.Kind kind = 2;
}

message GreetReply {
  message Line {
    string text = 1;
  }
  enum Mood {
    MOOD_UNSPECIFIED = 0;
    MOOD_GOOD = 1;
  }
  repeated Line lines = 1;
  Mood mood = 2;
  google.protobuf.Timestamp at = 3;
}

// Names that the generated code of codecs imports.
message Reader {
  int32 id = 1;
}
enum Writer {
  WRITER_UNSPECIFIED = 0;
}
message MessageCodec {
  Reader reader = 1;
}
// Its codec has the name of the message above, and of the type of codecs.
message Message {}
`,
  "shared/common/v1/common.proto": `syntax = "proto3";

package common.v1;

enum Kind {
  KIND_UNSPECIFIED = 0;
  KIND_LOUD = 1;
}

message Event {
  string id = 1;
}
`,
};

/** Creates the project with `files`, by path, besides the protos. */
export async function createProject(t, files = {}) {
  const directory = await realpath(await mkdtemp(join(tmpdir(), "proto-import-test-")));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const project = {
    directory,
    path: (name) => join(directory, name),
    async write(name, content) {
      const path = join(directory, name);
      await mkdir(dirname(path), { recursive: true });
      await writeFile(path, content);
      return path;
    },
  };
  for (const [name, content] of Object.entries({ ...protos, ...files })) {
    await project.write(name, content);
  }
  await project.write("web/package.json", '{ "type": "module" }');
  const links = {
    "@bufbuild/protobuf": "node_modules/@bufbuild/protobuf",
    "@trevrpc/trevrpc-js": "node_modules/@trevrpc/trevrpc-js",
    "@trevrpc/proto-import": ".",
  };
  for (const [name, target] of Object.entries(links)) {
    const link = project.path(`web/node_modules/${name}`);
    await mkdir(dirname(link), { recursive: true });
    await symlink(join(packageDirectory, target), link, "dir");
  }
  return project;
}

/**
 * Installs @trevrpc/cli in web/ as npm does, with `script`, a shell script, as its executable for
 * this platform, or without one, as `--omit=optional` does. Returns the executable's path.
 */
export async function installCli(project, script) {
  const name = `@trevrpc/cli-${process.platform}-${process.arch}`;
  const cli = "web/node_modules/@trevrpc/cli";
  const manifest = { main: "index.js", optionalDependencies: { [name]: "0.1.0" } };
  await project.write(`${cli}/package.json`, JSON.stringify(manifest));
  const source = new URL("../../../cli/registries/index.js", import.meta.url);
  await copyFile(source, project.path(`${cli}/index.js`));
  if (script === undefined) {
    return undefined;
  }
  const path = await project.write(`web/node_modules/${name}/bin/trevrpc`, script);
  await chmod(path, 0o755);
  return path;
}

/** For tests of what only `trevrpc` does. */
export const needsTrevrpc = {
  skip: !compilers.includes("trevrpc") && "trevrpc is not on PATH",
};

/**
 * Creates the project with a `trevrpc.toml` above web/, whose git dependency has the protos that
 * createProject() has in shared/, at the commit that `trevrpc.lock` pins.
 */
export async function createTrevrpcProject(t, files = {}) {
  const project = await createProject(t, files);
  process.env.TREVRPC_CACHE_DIR = project.path("cache");
  const run = (command, directory, ...args) =>
    promisify(execFile)(command, args, { cwd: project.path(directory) });
  await rename(project.path("shared"), project.path("repository"));
  await run("git", "repository", "init", "--quiet", "--initial-branch=main");
  await run("git", "repository", "add", ".");
  const author = ["-c", "user.name=test", "-c", "user.email=test@example.com"];
  await run("git", "repository", ...author, "commit", "--quiet", "--message=protos");
  await project.write(
    "trevrpc.toml",
    'inputs = ["proto"]\ndeps = [{ git = "./repository", ref = "main" }]\n',
  );
  // trevrpc looks for trevrpc.toml up to the root of the Git repository.
  await run("git", ".", "init", "--quiet");
  await run("trevrpc", ".", "dep", "update");
  return project;
}

/** For tests that wait for a watcher to notice a change: they fail if it never does. */
export const watcherTimeout = { timeout: 60_000 };

/**
 * Does `write`, a change of a file, again and again until `noticed` resolves, and returns what to.
 * Watchers don't tell when they started to watch a file, and miss a change before that. Stops when
 * the test `t` ends, such as at its timeout.
 */
export async function writeUntil(t, noticed, write) {
  let done = false;
  const writing = (async () => {
    while (!done && !t.signal.aborted) {
      await write();
      await Promise.race([noticed, new Promise((resolve) => setTimeout(resolve, 200))]);
    }
  })();
  try {
    return await noticed;
  } finally {
    done = true;
    await writing;
  }
}
