// The content mapper, run by tsc on whole projects, and alone for what tsc doesn't show.
import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { readFile } from "node:fs/promises";
import test from "node:test";
import { fileURLToPath } from "node:url";

import { compilers, createProject, protos } from "./project.js";

const tsc = fileURLToPath(new URL("../node_modules/typescript/bin/tsc", import.meta.url));
const server = fileURLToPath(new URL("../src/content-mapper.js", import.meta.url));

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
    [{}, /'roots' must name the directories/],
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
function start(t) {
  const child = spawn(process.execPath, [server], { stdio: ["pipe", "pipe", "inherit"] });
  t.after(() => child.kill());
  const waiting = new Map();
  let buffered = Buffer.alloc(0);
  child.stdout.on("data", (chunk) => {
    buffered = Buffer.concat([buffered, chunk]);
    for (;;) {
      const headerEnd = buffered.indexOf("\r\n\r\n");
      const length = Number(/Content-Length: (\d+)/.exec(buffered.toString("latin1"))?.[1]);
      if (headerEnd < 0 || buffered.length < headerEnd + 4 + length) {
        return;
      }
      const message = JSON.parse(buffered.toString("utf8", headerEnd + 4, headerEnd + 4 + length));
      buffered = buffered.subarray(headerEnd + 4 + length);
      waiting.get(message.id)(message);
    }
  });
  let lastId = 0;
  /** A request that isn't sent yet: its bytes, and its result. */
  const prepare = (method, params) => {
    const id = ++lastId;
    const body = JSON.stringify({ jsonrpc: "2.0", id, method, params });
    const result = new Promise((resolve, reject) =>
      waiting.set(id, ({ result: value, error }) =>
        error === undefined ? resolve(value) : reject(new Error(error.message)),
      ),
    );
    const message = Buffer.from(`Content-Length: ${Buffer.byteLength(body)}\r\n\r\n${body}`);
    return { message, result };
  };
  const write = (bytes) => child.stdin.write(bytes);
  const request = async (method, params) => {
    const { message, result } = prepare(method, params);
    write(message);
    return await result;
  };
  return Object.assign(request, { prepare, write });
}

function openProject(request, project, options = { roots }) {
  return request("openProject", {
    projectHandle: "p",
    configFileName: project.path("web/tsconfig.json"),
    compilerOptions: {},
    options,
  });
}

test("reads requests that come in parts and together", async (t) => {
  const { prepare, write } = start(t);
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
