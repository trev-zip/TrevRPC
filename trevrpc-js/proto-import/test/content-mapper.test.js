// The content mapper, run by tsc on whole projects, and alone for what tsc doesn't show.
import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { readFile } from "node:fs/promises";
import test from "node:test";
import { fileURLToPath, pathToFileURL } from "node:url";

import { configFiles } from "../src/compiler.js";
import { connect } from "./json-rpc.js";
import { compilers, createProject, createTrevrpcProject, needsTrevrpc, protos } from "./project.js";

const tsc = fileURLToPath(new URL("../node_modules/typescript/bin/tsc", import.meta.url));
const server = fileURLToPath(new URL("../src/content-mapper-server.js", import.meta.url));

const compilerModule = fileURLToPath(new URL("../src/compiler.js", import.meta.url));

const uriOf = (path) => pathToFileURL(path).href;

function tsconfig(options, compilerOptions = {}) {
  return JSON.stringify({
    compilerOptions: {
      target: "ES2022",
      module: "ESNext",
      moduleResolution: "Bundler",
      strict: true,
      erasableSyntaxOnly: true,
      isolatedModules: true,
      noUnusedLocals: true,
      verbatimModuleSyntax: true,
      lib: ["ES2022", "DOM", "DOM.Iterable"],
      types: [],
      skipLibCheck: false,
      noEmit: true,
      ...compilerOptions,
    },
    include: ["src"],
    contentMappers: [{ package: "@trevrpc/proto-import", options }],
  });
}

const roots = ["../proto", "../shared"];

const main = `
import { create } from "@bufbuild/protobuf";
import { createClient, type Channel } from "@trevrpc/trevrpc-js";
import type { MessageCodec as RuntimeCodec } from "@trevrpc/trevrpc-js/codec";
import { Kind, type Event } from "../../shared/common/v1/common.proto";
import {
  GreetReply_Mood, GreetRequestCodec, GreetRequestSchema, Greeter, GreeterCodecs, MessageCodec, MessageCodecCodec,
  type GreetReply, type Reader, type Writer,
} from "../../proto/app/v1/greeter.proto";

export async function greet(channel: Channel): Promise<string | undefined> {
  const client = createClient(Greeter, channel, { codecs: GreeterCodecs });
  const reply: GreetReply = await client.greet({ name: "Ada", kind: Kind.LOUD });
  for await (const event of await client.watch({ name: "Ada" })) {
    const typed: Event = event;
    return typed.id;
  }
  const mood: GreetReply_Mood = GreetReply_Mood.GOOD;
  return reply.mood === mood ? reply.lines[0]?.text : undefined;
}
export const bytes: Uint8Array = GreetRequestCodec.encode(create(GreetRequestSchema, { name: "a" }));
export const codec: RuntimeCodec<any> = MessageCodecCodec;
export const reader: Reader | undefined = ({} as MessageCodec).reader;
export type W = Writer;
export const messageCodec: RuntimeCodec<any> = MessageCodec;
`;

/** Runs tsc in web/ and returns its exit code and output. */
function check(project, ...args) {
  return new Promise((resolve) => {
    execFile(
      process.execPath,
      [tsc, "-p", ".", "--runExternalCode", "--pretty", "false", ...args],
      { cwd: project.path("web") },
      (error, stdout) => resolve({ code: error?.code ?? 0, output: stdout }),
    );
  });
}

for (const compiler of compilers) {
  test(`${compiler}: tsc checks an app that imports protos`, async (t) => {
    const project = await createProject(t, {
      "web/tsconfig.json": tsconfig({ roots, compiler }),
      "web/src/main.ts": main,
    });
    assert.deepEqual(await check(project), { code: 0, output: "" });

    await project.write(
      "web/src/wrong.ts",
      `import { create } from "@bufbuild/protobuf";
import { GreetRequestSchema, Missing } from "../../proto/app/v1/greeter.proto";
export const wrong = [create(GreetRequestSchema, { name: 1 }), Missing];
`,
    );
    const { output } = await check(project);
    assert.match(output, /wrong\.ts\(2,30\): error TS2305: .*'Missing'/);
    assert.match(output, /wrong\.ts\(3,52\): error TS2322: Type 'number' is not assignable/);
    assert.equal(output.trim().split("\n").length, 2);
  });
}

test("tsc reports a proto's errors in the proto", async (t) => {
  const project = await createProject(t, {
    "web/tsconfig.json": tsconfig({ roots }),
    "web/src/main.ts": `export type { A } from "../../proto/bad.proto";`,
    "proto/bad.proto": 'syntax = "proto3";\nmessage A {\n  strin x = 1;\n}\n',
  });
  const { code, output } = await check(project);
  assert.notEqual(code, 0);
  assert.equal(output.trim(), '../proto/bad.proto(3,3): error proto2: "strin" is not defined.');
});

test("tsc --incremental maps a proto again when one it imports changes", async (t) => {
  const project = await createProject(t, {
    "web/tsconfig.json": tsconfig({ roots }, { incremental: true, tsBuildInfoFile: "info.json" }),
    "web/src/main.ts": `import type { GreetRequest } from "../../proto/app/v1/greeter.proto";
export const kind: GreetRequest["kind"] = 1;
`,
  });
  assert.deepEqual(await check(project), { code: 0, output: "" });
  await project.write(
    "shared/common/v1/common.proto",
    'syntax = "proto3"; package common.v1; message Kind {} message Event {}',
  );
  assert.match((await check(project)).output, /main\.ts\(2,14\): error TS2322/);
});

test("tsc emits declarations of protos", async (t) => {
  const project = await createProject(t, {
    "web/tsconfig.json": tsconfig(
      { roots: "protos" },
      {
        noEmit: false,
        declaration: true,
        emitDeclarationOnly: true,
        outDir: "types",
        rootDir: ".",
      },
    ),
    "web/protos/a.proto": 'syntax = "proto3"; message A { string id = 1; }',
    "web/src/main.ts": `export { ASchema } from "../protos/a.proto";`,
  });
  assert.deepEqual(await check(project), { code: 0, output: "" });
  const declarations = await readFile(project.path("web/types/protos/a.d.proto.ts"), "utf8");
  assert.match(declarations, /export declare const ASchema: GenMessage<A>;/);
  assert.match(declarations, /from "@bufbuild\/protobuf\/codegenv2"/);
});

test("tsc reports wrong options at the options", async (t) => {
  const project = await createProject(t, { "web/src/main.ts": main });
  for (const [options, message] of [
    [{ roots: [] }, /'roots' must name the directories/],
    [{ roots: ["../nothing"] }, /Cannot read the proto root '\.\.\/nothing'/],
    [{ roots, codecs: true }, /Unknown option 'codecs'/],
    [{ roots, compiler: "no-such-compiler" }, /no-such-compiler was not found/],
  ]) {
    await project.write("web/tsconfig.json", tsconfig(options));
    const { code, output } = await check(project);
    assert.notEqual(code, 0);
    assert.match(output, message);
    assert.match(output, /^tsconfig\.json/);
    assert.equal(output.trim().split("\n").length, 1, output);
  }
});

/** The content mapper as a process of its own, whose requests return their results. */
const start = (t) => connect(t, [server]).request;

function openProject(request, project, options = { roots }) {
  return request("openProject", {
    projectHandle: "p",
    configFileName: project.path("web/tsconfig.json"),
    compilerOptions: {},
    options,
  });
}

/** A module for `node --import`, which sends the URL of every module loaded after it to the test. */
const reportLoads = `data:text/javascript,${encodeURIComponent(`
  import { registerHooks } from "node:module";
  registerHooks({
    load(url, context, nextLoad) {
      if (!url.startsWith("node:")) {
        const body = JSON.stringify({ method: "loaded", params: url });
        process.stdout.write("Content-Length: " + Buffer.byteLength(body) + "\\r\\n\\r\\n" + body);
      }
      return nextLoad(url, context);
    },
  });
`)}`;

// TypeScript waits 5 seconds for the answer to initialize, which loading the compiler and the
// generators can take on a busy machine.
test("answers initialize before it loads the compiler", async (t) => {
  const project = await createProject(t);
  const loaded = [];
  const { request } = connect(t, ["--import", reportLoads, server], {
    loaded: (url) => loaded.push(url),
  });
  await request("initialize", { positionEncodings: ["utf-16"] });
  assert.deepEqual(loaded, [uriOf(server)]);
  await openProject(request, project);
  assert.ok(loaded.includes(uriOf(compilerModule)), "openProject loads the compiler");
});

test("reads requests that come in parts and together", async (t) => {
  const { prepare, write } = connect(t, [server]);
  const params = { positionEncodings: ["utf-8", "utf-16"] };
  const expected = { positionEncoding: "utf-16", diagnosticSource: "proto" };
  const requests = [1, 2, 3].map(() => prepare("initialize", params));
  // The start of a request is in one write with the request before it, whose result shows that the
  // mapper read both. The first cut is in the header, the second in the body.
  const [first, second, third] = requests.map(({ message }) => message);
  write(Buffer.concat([first, second.subarray(0, 10)]));
  assert.deepEqual(await requests[0].result, expected);
  write(Buffer.concat([second.subarray(10), third.subarray(0, 60)]));
  assert.deepEqual(await requests[1].result, expected);
  write(third.subarray(60));
  assert.deepEqual(await requests[2].result, expected);
});

test("maps the names of messages, enums and services to the proto", async (t) => {
  const project = await createProject(t);
  const request = start(t);
  await openProject(request, project);
  // Text before the names, whose characters take one UTF-16 unit but several bytes.
  const content = protos["proto/app/v1/greeter.proto"].replace("// Greets.", "/* é日 */");
  const { text, extension, mappings, diagnostics } = await request("transform", {
    projectHandle: "p",
    fileName: project.path("proto/app/v1/greeter.proto"),
    content,
  });
  assert.equal(diagnostics, undefined);
  assert.equal(extension, ".ts");
  // All are aliases, which TypeScript doesn't write a rename through.
  assert.deepEqual([...new Set(mappings.map(([, , , , kind]) => kind))], [2]);
  const names = mappings.map(([start, length, original, originalLength]) => [
    text.slice(start, start + length),
    content.slice(original, original + originalLength),
  ]);
  for (const expected of [
    ["Greeter", "Greeter"],
    ["GreeterCodecs", "Greeter"],
    ["GreetRequest", "GreetRequest"],
    ["GreetRequestSchema", "GreetRequest"],
    ["GreetRequestCodec", "GreetRequest"],
    ["GreetReply_Line", "Line"],
    ["GreetReply_Mood", "Mood"],
    ["GreetReply_MoodSchema", "Mood"],
    ["Writer", "Writer"],
    ["MessageCodec", "MessageCodec"],
    ["MessageCodecCodec", "MessageCodec"],
    ["MessageCodec", "Message"],
  ]) {
    assert.ok(
      names.some((name) => name.join() === expected.join()),
      `${expected[0]} is mapped`,
    );
  }
  // TypeScript requires them in order and apart.
  for (let i = 1; i < mappings.length; i++) {
    assert.ok(mappings[i][0] >= mappings[i - 1][0] + mappings[i - 1][1]);
  }
});

test("the roots are those of trevrpc.toml by default", needsTrevrpc, async (t) => {
  const project = await createTrevrpcProject(t, {
    "web/tsconfig.json": tsconfig(undefined, { incremental: true, tsBuildInfoFile: "info.json" }),
    "web/src/main.ts": `import type { GreetRequest } from "../../proto/app/v1/greeter.proto";
export const kind: GreetRequest["kind"] = 1;
`,
  });
  assert.deepEqual(await check(project), { code: 0, output: "" });

  // Kind comes from another root, in which it is a message.
  await project.write(
    "vendor/common/v1/common.proto",
    'syntax = "proto3"; package common.v1; message Kind {} message Event {}',
  );
  await project.write("trevrpc.toml", 'inputs = ["proto"]\nincludes = ["vendor"]\n');
  assert.match((await check(project)).output, /main\.ts\(2,14\): error TS2322/);

  await project.write("trevrpc.toml", "inputs = [");
  const { output } = await check(project);
  assert.match(
    output,
    /^tsconfig\.json.*cannot read the proto roots from trevrpc\.toml.*\/trevrpc\.toml: /,
  );

  const { watchedFiles } = await openProject(start(t), project, {});
  assert.deepEqual(watchedFiles, configFiles(project.path("web")));
});

const members = `syntax = "proto2";

package n.v1;

message M {
  extensions 100 to 200;
  // Text.
  // @generated from field: string fake = 5;
  optional string user_name = 1 [deprecated = true, default = "a = 7;"];
  oneof choice {
    string a_one = 2;
    M b = 3;
  }
  map<string, M> by_id = 4;
  optional group Extra = 5 {
    optional int32 constructor = 1;
  }
  extend M {
    optional int32 nested_ext = 101;
  }
  enum K {
    K_A = 0;
    K_B = 1 [deprecated = true];
  }
  // Not in a oneof.
  optional string value = 6;
}
extend M {
  optional string top_ext = 100;
}
service S {
  option deprecated = true;
  rpc GetIt(M) returns (stream M) {
    option deprecated = true;
  }
}
`;

test("maps the names of fields, oneofs, enum values, methods and extensions", async (t) => {
  const project = await createProject(t, { "proto/n.proto": members });
  const request = start(t);
  await openProject(request, project);
  const { text, mappings } = await request("transform", {
    projectHandle: "p",
    fileName: project.path("proto/n.proto"),
    content: members,
  });
  const names = mappings.map(([start, length, original, originalLength]) => {
    const line = members.slice(0, original).split("\n").length;
    const name = members.slice(original, original + originalLength);
    return `${text.slice(start, start + length)} ${line}:${name}`;
  });
  assert.deepEqual(names, [
    "M 5:M",
    "userName 9:user_name",
    "choice 10:choice",
    "value 11:a_one",
    "aOne 11:a_one",
    "value 12:b",
    "b 12:b",
    "byId 14:by_id",
    "extra 15:Extra",
    "value 26:value",
    "MSchema 5:M",
    "M_Extra 15:Extra",
    "constructor$ 16:constructor",
    "M_ExtraSchema 15:Extra",
    "M_K 21:K",
    "A 22:K_A",
    "B 23:K_B",
    "M_KSchema 21:K",
    "M_nested_ext 19:nested_ext",
    "S 31:S",
    "getIt 33:GetIt",
    "top_ext 29:top_ext",
    "MCodec 5:M",
    "M_ExtraCodec 15:Extra",
    "SCodecs 31:S",
  ]);
});

test("the language server goes from uses in TypeScript to the proto, and back", async (t) => {
  const lines = [
    'import { createClient, type Channel } from "@trevrpc/trevrpc-js";',
    'import { GreetReply_Mood, Greeter } from "../../proto/app/v1/greeter.proto";',
    "export async function greet(channel: Channel) {",
    "  const client = createClient(Greeter, channel);",
    '  const reply = await client.greet({ name: "Ada" });',
    "  return reply.mood === GreetReply_Mood.GOOD ? reply.lines[0]?.text : undefined;",
    "}",
  ];
  const project = await createProject(t, {
    "web/tsconfig.json": tsconfig({ roots }),
    "web/src/main.ts": lines.join("\n"),
  });
  const { request, notify } = connect(t, [tsc, "--lsp", "--stdio"], {
    // The settings that the server asks an editor for, in which content mappers are enabled.
    "workspace/configuration": ({ items }) =>
      items.map(() => ({ contentMappers: { enabled: true } })),
  });
  await request("initialize", {
    processId: null,
    rootUri: uriOf(project.path("web")),
    capabilities: { workspace: { configuration: true } },
    initializationOptions: { runExternalCode: true },
  });
  notify("initialized", {});
  const uri = uriOf(project.path("web/src/main.ts"));
  notify("textDocument/didOpen", {
    textDocument: { uri, languageId: "typescript", version: 1, text: lines.join("\n") },
  });

  const proto = protos["proto/app/v1/greeter.proto"].split("\n");
  const position = (rows, line, name) => ({ line, character: rows[line].indexOf(name) + 1 });
  /** The names in the proto, with their lines, that a use in TypeScript goes to. */
  const definitions = async (line, name) => {
    const found = await request("textDocument/definition", {
      textDocument: { uri },
      position: position(lines, line, name),
    });
    return found.map(({ uri: target, range: { start, end } }) => {
      assert.equal(target, uriOf(project.path("proto/app/v1/greeter.proto")));
      return (
        proto[start.line].trim() + " > " + proto[start.line].slice(start.character, end.character)
      );
    });
  };
  assert.deepEqual(await definitions(3, "Greeter"), ["service Greeter { > Greeter"]);
  assert.deepEqual(await definitions(4, "greet"), [
    "rpc Greet(GreetRequest) returns (GreetReply); > Greet",
  ]);
  assert.deepEqual(await definitions(4, "name"), ["string name = 1; > name"]);
  assert.deepEqual(await definitions(5, "mood"), ["Mood mood = 2; > mood"]);
  assert.deepEqual(await definitions(5, "GOOD"), ["MOOD_GOOD = 1; > MOOD_GOOD"]);
  assert.deepEqual(await definitions(5, "text"), ["string text = 1; > text"]);

  const line = proto.indexOf("  Mood mood = 2;");
  const references = await request("textDocument/references", {
    textDocument: { uri: uriOf(project.path("proto/app/v1/greeter.proto")) },
    position: { line, character: proto[line].indexOf("mood") + 1 },
    context: { includeDeclaration: false },
  });
  assert.deepEqual(
    references.map(({ uri: target, range }) => [target, range.start.line]),
    [[uri, 5]],
  );

  // A rename in TypeScript leaves the proto alone, whose other uses of the name it doesn't know.
  for (const [row, name] of [
    [3, "Greeter"],
    [5, "text"],
  ]) {
    const { changes } = await request("textDocument/rename", {
      textDocument: { uri },
      position: position(lines, row, name),
      newName: "renamed",
    });
    assert.deepEqual(Object.keys(changes), [uri]);
  }

  await request("shutdown");
  notify("exit");
});

test("watches the protos in the roots and where missing imports would be", async (t) => {
  const project = await createProject(t, {
    "proto/a.proto": 'syntax = "proto3"; import public "later.proto";\nimport "later/b.proto";\n',
    "proto/node_modules/x/x.proto": "",
  });
  const request = start(t);
  const { configIdentity, watchedFiles } = await openProject(request, project);
  assert.deepEqual(
    watchedFiles.map((file) => file.slice(project.directory.length + 1)),
    [
      "proto/a.proto",
      "proto/app/v1/greeter.proto",
      "shared/common/v1/common.proto",
      "proto/later.proto",
      "shared/later.proto",
      "proto/later/b.proto",
      "shared/later/b.proto",
    ],
  );
  assert.equal((await openProject(request, project)).configIdentity, configIdentity);
  await project.write("proto/later.proto", 'syntax = "proto3";');
  assert.notEqual((await openProject(request, project)).configIdentity, configIdentity);
});

test("a file that can't be mapped is a diagnostic, and an unknown request an error", async (t) => {
  const project = await createProject(t);
  const request = start(t);
  await openProject(request, project);
  const { text, diagnostics } = await request("transform", {
    projectHandle: "p",
    fileName: project.path("elsewhere/a.proto"),
    content: 'syntax = "proto3";',
  });
  assert.equal(text, "export {};\n");
  assert.match(diagnostics[0].messageText, /is in none of the proto roots/);
  assert.equal(await request("closeProject", { projectHandle: "p" }), null);
  await assert.rejects(request("nothing", {}), /unknown method nothing/);
});
