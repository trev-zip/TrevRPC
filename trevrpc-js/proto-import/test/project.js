// A project in a temporary directory, as a monorepo has it: protos in proto/ and shared/, which have
// no node_modules above them, and the app that imports them in web/.
import { spawnSync } from "node:child_process";
import { mkdir, mkdtemp, realpath, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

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
