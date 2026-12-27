import assert from "node:assert/strict";
import { readFile, rm, stat, utimes } from "node:fs/promises";
import { join } from "node:path";
import test from "node:test";
import { pathToFileURL } from "node:url";

import { rolldown, watch } from "rolldown";
import { build, createServer } from "vite";

import { protoImport } from "../src/index.js";
import {
  compilers,
  createProject,
  createTrevrpcProject,
  needsTrevrpc,
  watcherTimeout,
  writeUntil,
} from "./project.js";

const roots = ["../proto", "../shared"];

const main = `
import { create, equals, toBinary } from "@bufbuild/protobuf";
import { EventSchema, Kind } from "../../shared/common/v1/common.proto";
import {
  GreetReply_Mood, GreetReplySchema, GreetRequestCodec, GreetRequestSchema, Greeter,
  MessageCodecCodec, MessageCodecSchema, ReaderCodec, Writer,
} from "../../proto/app/v1/greeter.proto";

const request = create(GreetRequestSchema, { name: "Ada", kind: Kind.LOUD });
const clash = create(MessageCodecSchema, { reader: { id: 7 } });
export const result = {
  bytes: Array.from(toBinary(GreetRequestSchema, request)),
  codecBytes: Array.from(GreetRequestCodec.encode(request)),
  clash: equals(MessageCodecSchema, clash, MessageCodecCodec.decode(MessageCodecCodec.encode(clash))),
  reader: ReaderCodec.decode(new Uint8Array([8, 5])).id,
  writer: Writer.UNSPECIFIED,
  mood: GreetReply_Mood.GOOD,
  lines: create(GreetReplySchema, { lines: [{ text: "hi" }] }).lines.length,
  methods: Object.keys(Greeter.method),
  // One module, however a proto is reached: the service refers to the imported schema itself.
  sameEvent: Greeter.method.watch.output === EventSchema,
  // The codecs that the service carries for its clients and servers.
  codecs: Greeter[Symbol.for("@trevrpc/client.codecs")].map((codec) => codec.schema.typeName),
};
`;

const expected = {
  bytes: [10, 3, 65, 100, 97, 16, 1],
  codecBytes: [10, 3, 65, 100, 97, 16, 1],
  clash: true,
  reader: 5,
  writer: 0,
  mood: 1,
  lines: 1,
  methods: ["greet", "watch"],
  sameEvent: true,
};

function check({ codecs, ...result }) {
  assert.deepEqual(result, expected);
  assert.equal(codecs.length, 3);
}

/** Builds the app's entry with Vite and returns the code. */
async function viteBuild(project, options, entry = "src/main.js") {
  const { output } = (
    await build({
      root: project.path("web"),
      configFile: false,
      logLevel: "silent",
      plugins: [protoImport(options)],
      build: { lib: { entry, formats: ["es"], fileName: "main" }, minify: false },
    })
  )[0];
  return output[0].code;
}

for (const compiler of compilers) {
  test(`${compiler}: Vite builds an app that imports protos`, async (t) => {
    const project = await createProject(t, { "web/src/main.js": main });
    await viteBuild(project, { roots, compiler });
    check((await import(pathToFileURL(project.path("web/dist/main.js")))).result);
  });
}

test("Rolldown bundles an app that imports protos", async (t) => {
  const project = await createProject(t, { "web/src/main.js": main });
  const bundle = await rolldown({
    input: project.path("web/src/main.js"),
    // Without Vite, paths are relative to the working directory.
    plugins: [protoImport({ roots: roots.map((root) => project.path(join("web", root))) })],
    cwd: project.path("web"),
  });
  t.after(() => bundle.close());
  await bundle.write({ file: project.path("web/dist/main.js") });
  check((await import(pathToFileURL(project.path("web/dist/main.js")))).result);
});

test("codecs that aren't used are left out of the build", async (t) => {
  const project = await createProject(t, {
    "web/src/main.js": `export { GreetRequestSchema } from "../../proto/app/v1/greeter.proto";`,
  });
  const code = await viteBuild(project, { roots });
  assert.match(code, /GreetRequestSchema/);
  assert.doesNotMatch(code, /defineCodec|\$readGreetRequest/);
});

/**
 * Vite's dev server for the project. `change(file, text)` writes a file and waits until the server
 * handled that, and returns the files of the modules it updates.
 */
async function devServer(t, project, options = { roots }) {
  const waiting = new Map();
  const server = await createServer({
    root: project.path("web"),
    configFile: false,
    logLevel: "silent",
    plugins: [
      protoImport(options),
      {
        name: "test:updates",
        hotUpdate({ file, modules }) {
          if (this.environment.name === "ssr") {
            waiting.get(file)?.(modules.map((module) => module.file));
          }
        },
      },
    ],
    server: { middlewareMode: true, ws: false },
    optimizeDeps: { noDiscovery: true },
    ssr: { noExternal: true },
  });
  t.after(() => server.close());
  const change = async (file, text) => {
    const updated = new Promise((resolve) => waiting.set(project.path(file), resolve));
    return await writeUntil(t, updated, () => project.write(file, text));
  };
  return { server, change };
}

test(
  "the dev server loads protos again when one they import changes",
  watcherTimeout,
  async (t) => {
    const project = await createProject(t, { "web/src/main.js": main });
    const { server, change } = await devServer(t, project);
    check((await server.ssrLoadModule("/src/main.js")).result);

    const file = project.path("proto/app/v1/greeter.proto");
    const kind = async () => (await server.ssrLoadModule(file)).GreetRequestSchema.field.kind;
    assert.equal((await kind()).fieldKind, "enum");
    await change(
      "shared/common/v1/common.proto",
      'syntax = "proto3"; package common.v1; message Kind {} message Event {}',
    );
    assert.equal((await kind()).fieldKind, "message");
  },
);

test("an import from the root of the project is the bundler's to resolve", async (t) => {
  const project = await createProject(t, {
    "web/proto/user.proto": 'syntax = "proto3"; message User { string name = 1; }',
    "web/src/main.js": `export { UserSchema } from "/proto/user.proto";`,
  });
  const options = { roots: ["proto"] };
  assert.match(await viteBuild(project, options), /UserSchema/);
  const { server } = await devServer(t, project, options);
  const { UserSchema } = await server.ssrLoadModule("/src/main.js");
  assert.equal(UserSchema.typeName, "User");
});

test(
  "the dev server loads a proto again when a broken or missing import is fixed",
  watcherTimeout,
  async (t) => {
    const project = await createProject(t, {
      "proto/user.proto": 'syntax = "proto3"; import "part.proto"; message User { Part part = 1; }',
      "proto/part.proto":
        'syntax = "proto3"; import "new/leaf.proto"; message Part { Leaf leaf = 1 }',
    });
    const { server, change } = await devServer(t, project);
    const file = project.path("proto/user.proto");
    await assert.rejects(server.ssrLoadModule(file), /Import "part\.proto"/);

    const part = 'syntax = "proto3"; import "new/leaf.proto"; message Part { Leaf leaf = 1; }';
    assert.ok((await change("proto/part.proto", part)).includes(file));
    await assert.rejects(server.ssrLoadModule(file), /new\/leaf\.proto/);

    const leaf = 'syntax = "proto3"; message Leaf {}';
    assert.ok((await change("proto/new/leaf.proto", leaf)).includes(file));
    assert.ok((await server.ssrLoadModule(file)).UserSchema);
  },
);

test(
  "the browser reloads when a proto that failed, or its import, is fixed",
  watcherTimeout,
  async (t) => {
    const project = await createProject(t, {
      "web/src/main.js": `import "../../proto/user.proto";`,
      "proto/user.proto": 'syntax = "proto3"; import "part.proto"; message User { broken }',
      "proto/part.proto": 'syntax = "proto3"; message Part { broken }',
    });
    const { server } = await devServer(t, project);
    const { client } = server.environments;
    let reloaded;
    client.hot.send = (message) => {
      if (message.type === "full-reload") {
        reloaded();
      }
    };
    /** Writes a file and waits until the server tells the browser to reload the page. */
    const change = (file, text) =>
      writeUntil(t, new Promise((resolve) => (reloaded = resolve)), () =>
        project.write(file, text),
      );

    await client.transformRequest("/src/main.js");
    const load = () => client.transformRequest(project.path("proto/user.proto"));
    // Vite rejects with an object that isn't an Error.
    await assert.rejects(load(), { message: /user\.proto:1:\d+: Expected/ });
    await change(
      "proto/user.proto",
      'syntax = "proto3"; import "part.proto"; message User { Part part = 1; }',
    );
    await assert.rejects(load(), { message: /Import "part\.proto"/ });
    await change("proto/part.proto", 'syntax = "proto3"; message Part {}');
    assert.ok(await load());
  },
);

/** A build of the project that watches: the promises of its first error and its first success. */
function watchingBuild(t, project, options) {
  const watcher = watch({
    input: project.path("web/src/main.js"),
    output: { file: project.path("web/dist/main.js") },
    plugins: [protoImport(options)],
    cwd: project.path("web"),
  });
  t.after(() => watcher.close());
  const failed = Promise.withResolvers();
  const built = Promise.withResolvers();
  watcher.on("event", async (event) => {
    if (event.code === "ERROR") {
      failed.resolve(event.error);
    } else if (event.code === "BUNDLE_END") {
      built.resolve();
    }
    await event.result?.close();
  });
  return { failed: failed.promise, built: built.promise };
}

test("a watching build builds again when a missing import appears", watcherTimeout, async (t) => {
  const project = await createProject(t, {
    "web/src/main.js": `export { UserSchema } from "../../proto/user.proto";`,
    "proto/user.proto":
      'syntax = "proto3"; import "new/leaf.proto"; message User { Leaf leaf = 1; }',
  });
  const { failed, built } = watchingBuild(t, project, { roots: project.path("proto") });
  assert.match((await failed).message, /Import "new\/leaf\.proto" was not found/);
  await writeUntil(t, built, () =>
    project.write("proto/new/leaf.proto", 'syntax = "proto3"; message Leaf {}'),
  );
});

test(
  "a watching build builds again when a missing trevrpc.lock appears",
  { ...needsTrevrpc, ...watcherTimeout },
  async (t) => {
    const project = await createTrevrpcProject(t, {
      "web/src/main.js": `export { GreetRequestSchema } from "../../proto/app/v1/greeter.proto";`,
    });
    const lock = await readFile(project.path("trevrpc.lock"), "utf8");
    await rm(project.path("trevrpc.lock"));
    // Rolldown has no root: without one, the working directory is the project.
    const directory = process.cwd();
    process.chdir(project.path("web"));
    t.after(() => process.chdir(directory));
    const { failed, built } = watchingBuild(t, project, {});
    assert.match((await failed).message, /trevrpc\.lock is missing/);
    await writeUntil(t, built, () => project.write("trevrpc.lock", lock));
  },
);

test("a watching build watches no directory, which could hold its output", async (t) => {
  const project = await createProject(t, {
    "web/user.proto": 'syntax = "proto3"; import "new/leaf.proto"; message User { Leaf leaf = 1; }',
  });
  const plugin = protoImport({ roots: project.path("web") });
  t.after(() => plugin.closeWatcher());
  const watched = [];
  const context = {
    meta: { watchMode: true },
    addWatchFile: (path) => watched.push(path),
    error: ({ message }) => {
      throw new Error(message);
    },
  };
  await assert.rejects(
    plugin.load.handler.call(context, project.path("web/user.proto")),
    /Import "new\/leaf\.proto" was not found/,
  );
  assert.equal(watched.length, 2, "the proto and the signal");
  for (const path of watched) {
    assert.ok((await stat(path)).isFile(), path);
  }
  plugin.closeWatcher();
  await assert.rejects(stat(watched[1]), { code: "ENOENT" });
});

/**
 * A project whose user.proto imports part.proto, which imports x.proto by the wrong one of its names
 * in nested roots, with what fixes part.proto.
 */
async function createMisnamedProject(t) {
  const part = (name) => `syntax = "proto3"; import "${name}"; message Part { X x = 1; }`;
  const project = await createProject(t, {
    "web/src/main.js": `export { UserSchema } from "../../proto/user.proto";`,
    "proto/user.proto": 'syntax = "proto3"; import "part.proto"; message User { Part part = 1; }',
    "proto/part.proto": part("vendor/x.proto"),
    "proto/vendor/x.proto": 'syntax = "proto3"; message X {}',
  });
  const nested = { roots: [project.path("proto"), project.path("proto/vendor")] };
  return { project, nested, misnamed: /is imported as "vendor\/x\.proto"/, fixed: part("x.proto") };
}

test(
  "the dev server loads a proto again when a misnamed import in another is fixed",
  watcherTimeout,
  async (t) => {
    const { project, nested, misnamed, fixed } = await createMisnamedProject(t);
    const { server, change } = await devServer(t, project, nested);
    const file = project.path("proto/user.proto");
    await assert.rejects(server.ssrLoadModule(file), misnamed);
    assert.ok((await change("proto/part.proto", fixed)).includes(file));
    assert.ok((await server.ssrLoadModule(file)).UserSchema);
  },
);

test(
  "a watching build builds again when a misnamed import in another proto is fixed",
  watcherTimeout,
  async (t) => {
    const { project, nested, misnamed, fixed } = await createMisnamedProject(t);
    const { failed, built } = watchingBuild(t, project, nested);
    assert.match((await failed).message, misnamed);
    await writeUntil(t, built, () => project.write("proto/part.proto", fixed));
  },
);

test("a proto that doesn't compile fails the build at its place", async (t) => {
  const project = await createProject(t, {
    "web/src/main.js": `export * from "../../proto/bad.proto";`,
    "proto/bad.proto": 'syntax = "proto3";\nmessage A {\n  strin x = 1;\n}\n',
  });
  const error = await viteBuild(project, { roots }).then(
    () => assert.fail("it built"),
    (rejected) => rejected,
  );
  assert.match(error.message, /\/proto\/bad\.proto:3:3: "strin" is not defined/);
});

test("an empty roots option is an error", () => {
  assert.throws(() => protoImport({ roots: [] }), /roots option must name the directories/);
});

for (const compiler of compilers) {
  test(`${compiler}: the roots are those of trevrpc.toml by default`, needsTrevrpc, async (t) => {
    const project = await createTrevrpcProject(t, {
      // The protos of deps are imported by other protos.
      "web/src/main.js": main
        .replace(/import \{ EventSchema.*\n/, "")
        .replace("Kind.LOUD", "1")
        .replace("=== EventSchema", '.typeName === "common.v1.Event"'),
    });
    await viteBuild(project, { compiler });
    check((await import(pathToFileURL(project.path("web/dist/main.js")))).result);
  });
}

test(
  "the dev server reads trevrpc.toml again when it changes",
  { ...needsTrevrpc, ...watcherTimeout },
  async (t) => {
    const project = await createTrevrpcProject(t, {
      "proto/user.proto": 'syntax = "proto3"; import "extra.proto"; message User { Extra e = 1; }',
      "more/extra.proto": 'syntax = "proto3"; message Extra {}',
    });
    const { server, change } = await devServer(t, project, {});
    const file = project.path("proto/user.proto");
    await assert.rejects(server.ssrLoadModule(file), /Import "extra\.proto" was not found/);

    assert.ok((await change("trevrpc.toml", "inputs = [")).includes(file));
    await assert.rejects(server.ssrLoadModule(file), /trevrpc\.toml/);

    const config = 'inputs = ["proto"]\nincludes = ["more"]\n';
    assert.ok((await change("trevrpc.toml", config)).includes(file));
    assert.ok((await server.ssrLoadModule(file)).UserSchema);

    // One that loaded depends on it too.
    await change("trevrpc.toml", 'inputs = ["proto"]\n');
    await assert.rejects(server.ssrLoadModule(file), /Import "extra\.proto" was not found/);
  },
);

test(
  "the dev server loads a proto again when trevrpc.toml gets the root it is in",
  { ...needsTrevrpc, ...watcherTimeout },
  async (t) => {
    const project = await createTrevrpcProject(t, {
      "more/extra.proto": 'syntax = "proto3"; message Extra {}',
    });
    const { server, change } = await devServer(t, project, {});
    const file = project.path("more/extra.proto");
    await assert.rejects(server.ssrLoadModule(file), /is in none of the proto roots/);
    const config = 'inputs = ["proto"]\nincludes = ["more"]\n';
    assert.ok((await change("trevrpc.toml", config)).includes(file));
    assert.ok((await server.ssrLoadModule(file)).ExtraSchema);
  },
);

test("protos that only trevrpc carries load too", needsTrevrpc, async (t) => {
  const project = await createProject(t, {
    "proto/options.proto": `syntax = "proto3";
import "trevrpc/options.proto";
import "buf/validate/validate.proto";
import "common/v1/common.proto";
service S {
  rpc M(A) returns (A) { option (trevrpc.method) = {compression: COMPRESSION_MESSAGE}; }
}
message A {
  string id = 1 [(buf.validate.field).string.min_len = 1];
  common.v1.Kind kind = 2;
}
`,
    "web/src/main.js": `import { S } from "../../proto/options.proto";
export const imports = S.file.dependencies.map((file) => file.name);`,
  });
  // A file written after the compile started, by its time, isn't cached. Those carried still load.
  const later = new Date(Date.now() + 60_000);
  await utimes(project.path("shared/common/v1/common.proto"), later, later);
  await viteBuild(project, { roots, compiler: "trevrpc" });
  const { imports } = await import(pathToFileURL(project.path("web/dist/main.js")));
  assert.deepEqual(imports, ["trevrpc/options", "buf/validate/validate", "common/v1/common"]);
});
