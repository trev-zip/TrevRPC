import assert from "node:assert/strict";
import { chmod, mkdir, rm, symlink, utimes } from "node:fs/promises";
import { delimiter } from "node:path";
import test from "node:test";

import { create } from "@bufbuild/protobuf";
import { CodeGeneratorResponseSchema } from "@bufbuild/protobuf/wkt";
import { protocGenTrevrpcJs } from "@trevrpc/protoc-gen-trevrpc-js";

import {
  configFiles,
  findCompiler,
  findRoots,
  offsetsIn,
  ProtoCompiler,
  ProtoError,
} from "../src/compiler.js";
import { compilers, createProject, installCli, protos } from "./project.js";

const Greeter = "proto/app/v1/greeter.proto";
const Common = "shared/common/v1/common.proto";

async function open(t, { compiler = "protoc", files, roots = ["proto", "shared"] } = {}) {
  const project = await createProject(t, files);
  // Files written before the compile are cached; those just written may not have been.
  const settle = async (...names) => {
    const past = new Date(Date.now() - 10_000);
    await Promise.all(names.map((name) => utimes(project.path(name), past, past)));
  };
  await settle(...Object.keys(protos));
  const found = await findCompiler(compiler, project.directory);
  let runs = 0;
  const counted = { ...found, args: (...args) => (runs++, found.args(...args)) };
  const compiler_ = new ProtoCompiler({
    roots: roots.map(project.path),
    compiler: counted,
    target: "js",
  });
  return { project, settle, protos: compiler_, runs: () => runs };
}

async function protoErrors(promise) {
  const error = await promise.then(
    () => assert.fail("it compiled"),
    (rejected) => rejected,
  );
  assert.ok(error instanceof ProtoError, String(error));
  return error.errors;
}

test("offsetsIn counts columns as protobuf's compiler does", () => {
  assert.equal(offsetsIn("ab\ncd")(1, 1), 4);
  assert.equal(offsetsIn("\t\tx")(0, 16), 2);
  assert.equal(offsetsIn("a\tx")(0, 8), 2);
  assert.equal(offsetsIn("é😀x")(0, 6), 3);
  assert.equal(offsetsIn("a\nb")(0, 9), 1);
  assert.equal(offsetsIn("a")(5, 0), 1);
});

test("a compiler that isn't there or isn't one is reported", async (t) => {
  await assert.rejects(findCompiler("no-such-compiler", "."), /no-such-compiler was not found/);
  await assert.rejects(findCompiler("node", "."), /neither trevrpc nor protoc/);
  const project = await createProject(t, { "bin/protoc": "#!/bin/sh\necho libprotoc 99\n" });
  await chmod(project.path("bin/protoc"), 0o755);
  const { version } = await findCompiler("./bin/protoc", project.directory);
  assert.equal(version, "libprotoc 99");
});

test("trevrpc.toml is looked for up to the root of the Git repository", async (t) => {
  const project = await createProject(t);
  const names = () =>
    configFiles(project.path("web")).map((file) => file.slice(project.directory.length + 1));
  assert.deepEqual(names(), ["web/trevrpc.toml", "web/trevrpc.lock"]);
  await project.write(".git/HEAD", "");
  assert.deepEqual(names(), [
    "web/trevrpc.toml",
    "web/trevrpc.lock",
    "trevrpc.toml",
    "trevrpc.lock",
  ]);

  // From a symbolic link, it is looked for where the link leads, as the working directory is.
  const target = configFiles(project.path("web"));
  await symlink(project.path("web"), project.path("link"), "dir");
  assert.deepEqual(configFiles(project.path("link")), target);
  await mkdir(project.path("elsewhere"));
  await symlink(project.path("web"), project.path("elsewhere/link"), "dir");
  assert.deepEqual(configFiles(project.path("elsewhere/link")), target);
});

test("a trevrpc that can't read the roots is reported", async (t) => {
  const project = await createProject(t, {
    "bin/trevrpc": `#!/bin/sh
if [ "$1" = --version ]; then echo trevrpc 0.1.0; exit; fi
echo "error: unrecognized subcommand 'roots'" >&2
exit 2
`,
  });
  await chmod(project.path("bin/trevrpc"), 0o755);
  const old = await findCompiler("./bin/trevrpc", project.directory);
  await assert.rejects(findRoots(old, project.directory), /bin\/trevrpc is too old/);

  const protoc = await findCompiler("protoc", project.directory);
  const { PATH } = process.env;
  process.env.PATH = project.path("empty");
  t.after(() => (process.env.PATH = PATH));
  await assert.rejects(
    findRoots(protoc, project.directory),
    /trevrpc was not found; install @trevrpc/,
  );
});

test("the trevrpc of the project's @trevrpc/cli comes before those on PATH", async (t) => {
  const script = (version) => `#!/bin/sh
if [ "$1" = --version ]; then echo trevrpc ${version}; else echo '{"roots":["/${version}"],"deps":[]}'; fi
`;
  const project = await createProject(t, { "bin/trevrpc": script("path") });
  await chmod(project.path("bin/trevrpc"), 0o755);
  const { PATH } = process.env;
  process.env.PATH = `${project.path("bin")}:${PATH}`;
  t.after(() => (process.env.PATH = PATH));
  const web = project.path("web");
  assert.equal((await findCompiler(undefined, web)).version, "trevrpc path");

  const executable = await installCli(project, script("npm"));
  for (const command of [undefined, "trevrpc"]) {
    const found = await findCompiler(command, web);
    assert.deepEqual([found.command, found.version], [executable, "trevrpc npm"]);
  }
  await mkdir(project.path("web/src"));
  assert.equal((await findCompiler(undefined, project.path("web/src"))).command, executable);
  const protoc = await findCompiler("protoc", web);
  assert.match(protoc.version, /^libprotoc /);
  assert.deepEqual((await findRoots(protoc, web)).roots, ["/npm"]);
  // Outside the project that has it, the one on PATH is used.
  assert.equal((await findCompiler(undefined, project.directory)).version, "trevrpc path");
});

test("without the executable of @trevrpc/cli, a compiler on PATH is used", async (t) => {
  const project = await createProject(t, {
    // The launcher of the same @trevrpc/cli, as package managers put it on PATH in scripts.
    "launcher/trevrpc": "#!/bin/sh\nexit 1\n",
    "bin/trevrpc": `#!/bin/sh
if [ "$1" = --version ]; then echo trevrpc path; else echo '{"roots":["/path"],"deps":[]}'; fi
`,
    "protoc/protoc": "#!/bin/sh\necho libprotoc 99\n",
  });
  for (const name of ["launcher/trevrpc", "bin/trevrpc", "protoc/protoc"]) {
    await chmod(project.path(name), 0o755);
  }
  await installCli(project);
  const web = project.path("web");
  const { PATH } = process.env;
  t.after(() => (process.env.PATH = PATH));
  const setPath = (...names) => (process.env.PATH = names.map(project.path).join(delimiter));

  setPath("launcher", "bin", "protoc");
  for (const command of [undefined, "trevrpc"]) {
    const found = await findCompiler(command, web);
    assert.deepEqual([found.command, found.version], [project.path("bin/trevrpc"), "trevrpc path"]);
  }
  assert.deepEqual((await findRoots(await findCompiler("protoc", web), web)).roots, ["/path"]);

  // Its error shows where nothing else does.
  const missing = /@trevrpc\/cli-\S+ isn't installed; reinstall @trevrpc\/cli/;
  setPath("launcher", "protoc");
  const protoc = await findCompiler(undefined, web);
  assert.equal(protoc.version, "libprotoc 99");
  await assert.rejects(findRoots(protoc, web), missing);
  await assert.rejects(findCompiler("trevrpc", web), missing);
  setPath("launcher");
  await assert.rejects(findCompiler(undefined, web), missing);
});

for (const compiler of compilers) {
  test(`${compiler}: generates a proto and the protos it imports`, async (t) => {
    const { project, protos, runs } = await open(t, { compiler });
    const greeter = await protos.generate(project.path(Greeter));
    assert.equal(greeter.name, "app/v1/greeter.proto");
    assert.match(greeter.code, /export const Greeter = /);
    assert.match(greeter.code, /export const GreetRequestCodec = /);
    assert.match(greeter.code, /withCodecs\(/);
    assert.deepEqual(greeter.dependencies, [project.path(Common)]);
    const common = await protos.generate(project.path(Common));
    assert.match(common.code, /export const EventSchema = /);
    assert.equal(runs(), 1, "the compile of the importing file generated the imported one too");
  });

  test(`${compiler}: errors have their place in the file`, async (t) => {
    const text = 'syntax = "proto3";\nmessage A {\n\t/* é */ strin x = 1;\n  Foo y = 2;\n}\n';
    const { project, protos } = await open(t, { compiler, files: { "proto/bad.proto": text } });
    const errors = await protoErrors(protos.generate(project.path("proto/bad.proto")));
    assert.deepEqual(
      errors.map(({ message, start, length }) => [message, text.slice(start, start + length)]),
      [
        ['"strin" is not defined.', "strin"],
        ['"Foo" is not defined.', "Foo"],
      ],
    );
  });

  test(`${compiler}: an error in an imported file shows at the import`, async (t) => {
    const text = 'syntax = "proto3";\nimport "broken.proto";\nimport "missing.proto";\n';
    const { project, protos } = await open(t, {
      compiler,
      files: { "proto/user.proto": text, "proto/broken.proto": 'syntax = "proto3";\nmessage {}\n' },
    });
    const errors = await protoErrors(protos.generate(project.path("proto/user.proto")));
    assert.equal(errors.length, 2);
    assert.match(errors[0].message, /^Import "broken.proto".*\n.*broken\.proto:2:9: Expected/);
    assert.equal(errors[0].start, text.indexOf('import "broken'));
    assert.match(errors[1].message, /^Import "missing.proto".*\nmissing\.proto: File not found/);
    assert.equal(errors[1].start, text.indexOf('import "missing'));
  });

  test(`${compiler}: compiles the text of an editor's buffer over the file`, async (t) => {
    const { project, protos } = await open(t, { compiler });
    const path = project.path(Common);
    const unsaved = await protos.generate(path, 'syntax = "proto3"; message Unsaved {}');
    assert.match(unsaved.code, /UnsavedSchema/);
    const saved = await protos.generate(path);
    assert.match(saved.code, /EventSchema/);
    assert.doesNotMatch(saved.code, /UnsavedSchema/);
  });
}

test("a file is compiled again when it or a file it imports changes", async (t) => {
  const { project, settle, protos, runs } = await open(t);
  const path = project.path(Greeter);
  const before = await protos.generate(path);
  assert.equal(await protos.generate(path), before);
  assert.equal(runs(), 1);

  // Kind becomes a message, which changes the code of the file that uses it.
  await project.write(
    Common,
    'syntax = "proto3"; package common.v1; message Kind {} message Event {}',
  );
  await settle(Common);
  const after = await protos.generate(path);
  assert.equal(runs(), 2);
  assert.notEqual(after.code, before.code);

  await rm(project.path(Common));
  const [error] = await protoErrors(protos.generate(path));
  assert.match(error.message, /Import "common\/v1\/common.proto" was not found/);
});

test("requests for one file at once share a compile, the first and after a change", async (t) => {
  const { project, settle, protos, runs } = await open(t);
  const path = project.path(Greeter);
  const generate = async () => {
    const entries = await Promise.all([1, 2, 3].map(() => protos.generate(path)));
    assert.equal(new Set(entries).size, 1);
  };
  await generate();
  assert.equal(runs(), 1);
  await project.write(
    Common,
    'syntax = "proto3"; package common.v1; enum Kind { K = 0; } message Event {}',
  );
  await settle(Common);
  await generate();
  assert.equal(runs(), 2);
});

for (const compiler of compilers) {
  test(`${compiler}: an error in an imported file of the same name is at the import`, async (t) => {
    const text = 'syntax = "proto3";\n\nimport "foo/types.proto";\n';
    const { project, protos } = await open(t, {
      compiler,
      files: {
        "proto/types.proto": text,
        "proto/foo/types.proto": 'syntax = "proto3";\nmessage {}\n',
      },
    });
    const errors = await protoErrors(protos.generate(project.path("proto/types.proto")));
    assert.deepEqual(
      errors.map(({ start }) => start),
      [text.indexOf("import")],
    );
    assert.match(errors[0].message, /foo\/types\.proto:2:9: Expected/);
  });

  test(`${compiler}: a file in nested roots has its path from the innermost`, async (t) => {
    const { project, protos } = await open(t, {
      compiler,
      roots: ["proto", "proto/vendor"],
      files: {
        "proto/vendor/x.proto": 'syntax = "proto3"; import "y.proto"; message X { Y y = 1; }',
        "proto/vendor/y.proto": 'syntax = "proto3"; message Y {}',
      },
    });
    assert.equal((await protos.generate(project.path("proto/vendor/x.proto"))).name, "x.proto");
  });
}

test("a file that an earlier root has another of is an error", async (t) => {
  const { project, protos } = await open(t, {
    files: {
      "proto/types.proto": 'syntax = "proto3"; message First {}',
      "shared/types.proto": 'syntax = "proto3"; message Second {}',
    },
  });
  await assert.rejects(
    protos.generate(project.path("shared/types.proto")),
    /shared\/types\.proto can't be imported: .*\/proto\/types\.proto has the same import path/,
  );
  assert.match((await protos.generate(project.path("proto/types.proto"))).code, /FirstSchema/);
});

test("a file outside the roots, or with two import paths, is an error", async (t) => {
  const { project, protos } = await open(t, { roots: ["proto"] });
  await assert.rejects(protos.generate(project.path(Common)), /is in none of the proto roots/);

  const nested = await open(t, {
    roots: ["proto", "proto/vendor"],
    files: {
      "proto/vendor/x.proto": 'syntax = "proto3"; message X {}',
      "proto/a.proto": 'syntax = "proto3"; import "vendor/x.proto"; message A { X x = 1; }',
      "proto/b.proto": 'syntax = "proto3"; import "x.proto"; message B { X x = 1; }',
    },
  });
  await assert.rejects(
    nested.protos.generate(nested.project.path("proto/a.proto")),
    /is imported as "vendor\/x.proto", but its import path is "x.proto"/,
  );
  const { code } = await nested.protos.generate(nested.project.path("proto/b.proto"));
  assert.match(code, /BSchema/);
});

test("a protoc-gen-trevrpc-js that generates only codecs is reported", async (t) => {
  const { project, protos } = await open(t);
  // As up to 1.14.1, next to protoc-gen-es's code.
  t.mock.method(protocGenTrevrpcJs, "run", ({ fileToGenerate }) =>
    create(CodeGeneratorResponseSchema, {
      file: fileToGenerate.map((name) => ({
        name: name.replace(/\.proto$/, "_trevrpc.js"),
        content: "export {};",
      })),
    }),
  );
  await assert.rejects(
    protos.generate(project.path(Greeter)),
    /protoc-gen-trevrpc-js v\S+ generates no messages for \S+\.proto; update it/,
  );
});
