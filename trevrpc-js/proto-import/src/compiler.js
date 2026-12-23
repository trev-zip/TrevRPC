// Compiles .proto files to the code of protoc-gen-es and protoc-gen-trevrpc-js in memory, for the
// Vite plugin (index.js) and TypeScript's content mapper (content-mapper.js).
//
// `trevrpc` or `protoc` compiles a file and everything it imports to descriptors, and the two
// generators, which are JavaScript, run in this process. A compile generates the code of the
// imported files too, and later calls for them use it for as long as neither they nor the files
// they import changed on disk.
import { execFile } from "node:child_process";
import { existsSync, realpathSync } from "node:fs";
import { mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import {
  basename,
  delimiter,
  dirname,
  isAbsolute,
  join,
  posix,
  relative,
  resolve,
  sep,
} from "node:path";
import { promisify } from "node:util";

import { create, fromBinary } from "@bufbuild/protobuf";
import { CodeGeneratorRequestSchema, FileDescriptorSetSchema } from "@bufbuild/protobuf/wkt";
// protoc-gen-es exports only its executable. package.json pins its exact version, as this module
// may move in any release.
import { protocGenEs } from "@bufbuild/protoc-gen-es/dist/cjs/src/protoc-gen-es-plugin.js";
import { protocGenTrevrpcJs } from "@trevrpc/protoc-gen-trevrpc-js";

const run = promisify(execFile);

/** The generators whose code a compile returns, for keys of what is cached outside this process. */
export const generatorVersions = `${protocGenEs.version} ${protocGenTrevrpcJs.version}`;

/**
 * Errors in a file that doesn't compile, `{ message, start, length, line, column }`: offsets into its
 * text, and the line and column of the start, from 1 and 0.
 */
export class ProtoError extends Error {
  constructor(file, errors) {
    super(
      errors
        .map(({ message, line, column }) => `${file}:${line}:${column + 1}: ${message}`)
        .join("\n"),
    );
    this.name = "ProtoError";
    this.errors = errors;
  }
}

/**
 * The command that runs `trevrpc`: the executable of @trevrpc/cli, where `base` or a directory above
 * it has that from npm, or else the one on PATH. npm puts its own on PATH only in scripts, not in
 * editors, and on Windows as a .cmd file, which execFile() can't run.
 *
 * Where @trevrpc/cli has no executable, such as on a platform it isn't built for, this is the first
 * `trevrpc` on PATH that runs. In scripts, the launcher of the same @trevrpc/cli comes before it,
 * which doesn't. Throws @trevrpc/cli's error if there is none.
 */
async function trevrpcCommand(base) {
  const require = createRequire(join(base, "index.js"));
  let cli;
  try {
    cli = require.resolve("@trevrpc/cli");
  } catch {
    return "trevrpc";
  }
  try {
    return require(cli).findExecutable();
  } catch (error) {
    const file = process.platform === "win32" ? "trevrpc.exe" : "trevrpc";
    const directories = (process.env.PATH ?? "").split(delimiter).filter(Boolean);
    for (const path of directories.map((directory) => resolve(directory, file))) {
      if (existsSync(path) && (await runs(path))) {
        return path;
      }
    }
    throw error;
  }
}

/** Whether the program at `path` runs. */
async function runs(path) {
  try {
    await run(path, ["--version"]);
    return true;
  } catch {
    return false;
  }
}

/**
 * Finds the program that compiles protos: `command`, a name or a path relative to `base`, or else
 * `trevrpc`, or else `protoc`. Names are looked up on PATH, and `trevrpc` in the project first.
 */
export async function findCompiler(command, base) {
  const commands =
    command === undefined
      ? ["trevrpc", "protoc"]
      : [/[/\\]/.test(command) ? resolve(base, command) : command];
  let missing;
  for (const name of commands) {
    let candidate = name;
    if (name === "trevrpc") {
      try {
        candidate = await trevrpcCommand(base);
      } catch (error) {
        missing = error;
        continue;
      }
    }
    let version;
    try {
      version = (await run(candidate, ["--version"])).stdout.trim();
    } catch (error) {
      if (error.code === "ENOENT") {
        continue;
      }
      throw new Error(`${candidate} --version failed: ${error.message}`, { cause: error });
    }
    if (version.startsWith("trevrpc ")) {
      return { command: candidate, version, args: trevrpcArgs };
    }
    if (version.startsWith("libprotoc ")) {
      return { command: candidate, version, args: protocArgs };
    }
    throw new Error(`${candidate} is neither trevrpc nor protoc: its version is "${version}"`);
  }
  if (missing !== undefined) {
    throw missing;
  }
  throw new Error(
    command === undefined
      ? "found neither trevrpc nor protoc; install @trevrpc/cli from npm, or put one of them on PATH"
      : `the compiler ${commands[0]} was not found`,
  );
}

/**
 * The proto roots of the `trevrpc.toml` of `base`, which `trevrpc` reads: `{ roots, deps }`, absolute
 * paths, those of the deps in trevrpc's cache, where the files of a path never change. `compiler`
 * is from findCompiler().
 */
export async function findRoots(compiler, base) {
  let command;
  try {
    command = compiler.args === trevrpcArgs ? compiler.command : await trevrpcCommand(base);
    return JSON.parse((await run(command, ["roots"], { cwd: base })).stdout);
  } catch (error) {
    let reason = error.stderr?.trim().replace(/^trevrpc: /, "") || error.message;
    if (error.code === "ENOENT") {
      reason = "trevrpc was not found; install @trevrpc/cli from npm, or put trevrpc on PATH";
    } else if (reason.includes("unrecognized subcommand")) {
      reason = `${command} is too old and has no roots command`;
    }
    throw new Error(
      `cannot read the proto roots from trevrpc.toml, as the roots option isn't set: ${reason}`,
      {
        cause: error,
      },
    );
  }
}

/**
 * The files that findRoots() depends on, whether or not they exist: trevrpc looks for `trevrpc.toml`
 * in `base` and above it up to the root of its Git repository, or in `base` alone outside one.
 * `trevrpc.lock` is beside it.
 */
export function configFiles(base) {
  const directories = [realpathSync(base)]; // As the working directory of trevrpc is.
  while (!existsSync(join(directories.at(-1), ".git"))) {
    const parent = dirname(directories.at(-1));
    if (parent === directories.at(-1)) {
      directories.length = 1;
      break;
    }
    directories.push(parent);
  }
  return directories.flatMap((directory) => [
    join(directory, "trevrpc.toml"),
    join(directory, "trevrpc.lock"),
  ]);
}

function trevrpcArgs(roots, output, input) {
  const includes = roots.flatMap((root) => ["-I", root]);
  return ["generate", "--no-config", ...includes, "--descriptor-set-out", output, input];
}

function protocArgs(roots, output, input) {
  return [
    ...roots.map((root) => `--proto_path=${root}`),
    "--include_imports",
    "--include_source_info",
    `--descriptor_set_out=${output}`,
    input,
  ];
}

/** `path` with the symbolic links of its directory resolved, whether or not the file exists. */
export function realPath(path) {
  try {
    return join(realpathSync(dirname(path)), basename(path));
  } catch {
    return path;
  }
}

/** `path` with forward slashes, on Windows too: as Vite and the compilers name files. */
export function slashed(path) {
  return path.split(sep).join("/");
}

/** The proto import path of `path` within `root`, or undefined if it is outside it. */
function importPath(root, path) {
  const name = relative(root, path);
  return name === "" || name === ".." || name.startsWith(`..${sep}`) || isAbsolute(name)
    ? undefined
    : slashed(name);
}

/** Whether protobuf-es ships the code of the file. */
function isWellKnown(name) {
  return name.startsWith("google/protobuf/");
}

/**
 * Returns a function that gives the offset into `text` of a position as protobuf's compiler counts
 * it: a line and a column from zero, the column in UTF-8 bytes with tab stops every 8 columns.
 */
export function offsetsIn(text) {
  const lines = [0];
  for (let end = text.indexOf("\n"); end >= 0; end = text.indexOf("\n", end + 1)) {
    lines.push(end + 1);
  }
  return (line, column) => {
    let offset = lines[line] ?? text.length;
    for (let at = 0; at < column && offset < text.length && text[offset] !== "\n";) {
      const code = text.codePointAt(offset);
      at += code === 9 ? 8 - (at % 8) : code < 0x80 ? 1 : code < 0x800 ? 2 : code < 0x10000 ? 3 : 4;
      offset += code > 0xffff ? 2 : 1;
    }
    return offset;
  };
}

/** The import paths in `text`, a proto, but for those of the well-known types. */
export function importNames(text) {
  const imports = text.matchAll(/(?:^|;|\*\/)\s*import\s+(?:\w+\s+)?["']([^"']+)["']/gm);
  return Array.from(imports, ([, name]) => name).filter((name) => !isWellKnown(name));
}

/**
 * The errors that `output`, a compiler's standard error, has for `text`. The compilers name a file
 * by its path on disk, or by its import path if it isn't there: `input` is the path of `text`, and
 * `roots` are where the files it imports are.
 */
function parseErrors(output, input, text, roots) {
  const isInput = (path) => slashed(path) === slashed(input);
  const offsetAt = offsetsIn(text);
  const own = [];
  const others = [];
  for (const line of output.split(/\r?\n/)) {
    const match = /^(.+?):(\d+):(\d+): (.*)$/.exec(line);
    if (match?.[4].startsWith("warning: ")) {
      continue;
    }
    if (match !== null && isInput(match[1])) {
      const start = offsetAt(match[2] - 1, match[3] - 1);
      const [token] = /^(?:\w+|.|$)/u.exec(text.slice(start)) ?? [""];
      const column = start - (text.slice(0, start).lastIndexOf("\n") + 1);
      own.push({ message: match[4], start, length: token.length, line: Number(match[2]), column });
    } else if (line !== "" && !line.startsWith("trevrpc: failed to compile")) {
      others.push(line);
    }
  }
  if (own.length === 0) {
    const message = output.trim() || "the compiler failed";
    return [{ message, start: 0, length: 0, line: 1, column: 0 }];
  }
  // An error in an imported file shows at its import: the file may not be open, or not exist.
  for (const error of own) {
    const imported = /^Import "(.+)" was not found or had errors/.exec(error.message)?.[1];
    const paths = [imported, ...roots.map((root) => slashed(join(root, imported ?? "")))];
    const causes = others.filter((line) =>
      paths.some((path) => slashed(line).startsWith(`${path}:`)),
    );
    error.message = [error.message, ...causes].join("\n");
  }
  return own;
}

/**
 * Compiles protos found in `roots`, absolute paths of directories, with `compiler`, from
 * findCompiler(). `target` is "dts" for declarations, or "js".
 */
export class ProtoCompiler {
  #roots;
  #compiler;
  #target;
  /** The last compile, or the promise of it, that generated each file, by import path. */
  #compiles = new Map();

  constructor({ roots, compiler, target }) {
    // Bundlers and TypeScript name files by their real paths.
    this.#roots = roots.map((root) => realpathSync(root));
    this.#compiler = compiler;
    this.#target = target;
  }

  /**
   * The code for `path`, whose text is `text`, or else what is on disk: `{ name, proto, code,
   * codecs, dependencies }`, with the file's import path and descriptor, the code of protoc-gen-es
   * and protoc-gen-trevrpc-js ("" for a file without messages and services), and the paths of the
   * files it imports, directly or not. Throws a ProtoError if it doesn't compile.
   *
   * The code imports other protos as `<import path>_pb` and `<import path>_trevrpc`, which
   * replaceImports() resolves.
   */
  async generate(path, text) {
    const file = realPath(path);
    const name = this.#name(file);
    const located = await this.locate(name);
    if (located !== undefined && realPath(located) !== file) {
      throw new Error(
        `${file} can't be imported: ${located} has the same import path, "${name}", ` +
          "and is in an earlier proto root",
      );
    }
    const onDisk = await readFile(file, "utf8").catch((error) => {
      if (text === undefined) {
        throw error;
      }
    });
    text ??= onDisk;

    let current;
    while ((current = this.#compiles.get(name)) !== undefined) {
      const files = await current.catch(() => undefined);
      const entry = files?.get(name);
      if (entry?.text === text && (await isCurrent(entry.imports))) {
        return entry;
      }
      if (this.#compiles.get(name) === current) {
        break;
      }
      // Another call started a compile meanwhile, which this one may use too.
    }

    const compile = this.#compile(file, name, text);
    this.#compiles.set(name, compile);
    let files;
    try {
      files = await compile;
    } catch (error) {
      this.#forget(name, compile);
      throw error;
    }
    if (files.settled) {
      files.forEach((_, imported) => this.#compiles.set(imported, compile));
    } else {
      this.#forget(name, compile);
    }
    return files.get(name);
  }

  /** The code of a file that the compiler carries, by import path. */
  async generateCarried(name) {
    const compiled = await this.#compiles.get(name)?.catch(() => undefined);
    if (compiled !== undefined) {
      return compiled.get(name);
    }
    // It can only be imported.
    const importer = "trevrpc-carried.proto";
    const text = `syntax = "proto3";\nimport ${JSON.stringify(name)};\n`;
    const files = await this.#compile(importer, importer, text);
    return files.get(name);
  }

  /** The path on disk of the file imported as `name`, or undefined if it is in none of the roots. */
  async locate(name) {
    for (const root of this.#roots) {
      const path = join(root, name);
      if (await exists(path)) {
        return path;
      }
    }
    return undefined;
  }

  /**
   * The files that `path` imports, directly or not, for when it doesn't load: `found` has those
   * on disk, and `missing` the paths that the others would have in each root.
   */
  async imports(path) {
    const found = new Set();
    const missing = new Set();
    const visit = async (file) => {
      const text = await readFile(file, "utf8").catch(() => "");
      for (const name of importNames(text)) {
        const located = await this.locate(name);
        if (located === undefined) {
          this.#roots.forEach((root) => missing.add(join(root, name)));
        } else if (!found.has(located)) {
          found.add(located);
          await visit(located);
        }
      }
    };
    await visit(path);
    return { found, missing };
  }

  #forget(name, compile) {
    if (this.#compiles.get(name) === compile) {
      this.#compiles.delete(name);
    }
  }

  /** The import path of a file: the shortest that a root gives it. */
  #name(file) {
    const names = this.#roots.map((root) => importPath(root, file)).filter((name) => name);
    if (names.length === 0) {
      throw new Error(`${file} is in none of the proto roots: ${this.#roots.join(", ")}`);
    }
    return names.reduce((shortest, name) => (name.length < shortest.length ? name : shortest));
  }

  async #compile(file, name, text) {
    const started = Date.now();
    const directory = await mkdtemp(join(tmpdir(), "trevrpc-proto-"));
    let set;
    try {
      const output = join(directory, "descriptors.binpb");
      // The text, which may be an editor's unsaved buffer, is compiled from a root of its own before
      // the others. A file in nested roots would otherwise get its import path from the first root
      // it is in, not from the innermost.
      const overlay = join(directory, "root");
      const input = join(overlay, name);
      await mkdir(dirname(input), { recursive: true });
      await writeFile(input, text);
      const roots = [overlay, ...this.#roots];
      try {
        await run(this.#compiler.command, this.#compiler.args(roots, output, input));
      } catch (error) {
        if (typeof error.code !== "number") {
          throw error; // It didn't run.
        }
        throw new ProtoError(file, parseErrors(error.stderr, input, text, this.#roots));
      }
      set = fromBinary(FileDescriptorSetSchema, await readFile(output));
    } finally {
      await rm(directory, { recursive: true, force: true });
    }

    const files = await this.#describe(set, name, file, text, started);
    this.#generate(set, files);
    return files;
  }

  /** The files of `set` by import path, with what tells whether they changed. */
  async #describe(set, name, file, text, started) {
    const files = new Map();
    // Whether every file was last written before the compile, so that what is read now is what the
    // compiler read. If not, nothing is cached.
    files.settled = true;
    // Imports come before the files that import them.
    for (const proto of set.file) {
      const path = proto.name === name ? file : await this.locate(proto.name);
      let source;
      if (proto.name === name) {
        source = text;
      } else if (path !== undefined) {
        source = await readFile(path, "utf8");
        files.settled &&= (await stat(path)).mtimeMs < started;
        const own = this.#name(path);
        if (own !== proto.name) {
          throw new Error(
            `${path} is imported as "${proto.name}", but its import path is "${own}", ` +
              "from the innermost of the proto roots it is in",
          );
        }
      }
      const imports = new Set();
      for (const dependency of proto.dependency) {
        const imported = files.get(dependency);
        imports.add(imported);
        imported.imports.forEach((other) => imports.add(other));
      }
      files.set(proto.name, {
        name: proto.name,
        proto,
        path,
        text: source,
        imports: [...imports],
      });
    }
    return files;
  }

  /** Runs the generators on every file of `set` that protobuf-es doesn't ship. */
  #generate(set, files) {
    const fileToGenerate = [...files.keys()].filter((name) => !isWellKnown(name));
    const generate = (plugin) => {
      const response = plugin.run(
        create(CodeGeneratorRequestSchema, {
          parameter: `target=${this.#target},import_extension=none`,
          fileToGenerate,
          protoFile: set.file,
        }),
      );
      return new Map(response.file.map((file) => [file.name, file.content]));
    };
    const extension = this.#target === "dts" ? "d.ts" : "js";
    const code = generate(protocGenEs);
    const codecs = generate(protocGenTrevrpcJs);
    for (const name of fileToGenerate) {
      const entry = files.get(name);
      const base = name.replace(/\.proto$/, "");
      entry.code = code.get(`${base}_pb.${extension}`) ?? "";
      entry.codecs = codecs.get(`${base}_trevrpc.${extension}`) ?? "";
      entry.dependencies = entry.imports.flatMap(({ path }) => path ?? []);
    }
  }
}

async function exists(path) {
  try {
    return (await stat(path)).isFile();
  } catch {
    return false;
  }
}

/** Whether the files on disk still have the text they were compiled with. */
async function isCurrent(entries) {
  const current = await Promise.all(
    entries.map(
      async ({ path, text }) =>
        path === undefined || (await readFile(path, "utf8").catch(() => undefined)) === text,
    ),
  );
  return current.every(Boolean);
}

/**
 * Replaces the imports of `code`, generated for the file with the import path `name`.
 * `replace(specifier, imported, kind)` returns the new specifier: for the code of another proto,
 * `imported` is its import path and `kind` is "pb" or "trevrpc"; for a package, both are undefined.
 */
export async function replaceImports(code, name, replace) {
  const pattern = /^(import .*? from ")([^"]+)(";)$/gm;
  const replaced = await Promise.all(
    Array.from(code.matchAll(pattern), ([, , specifier]) => {
      const match = /^(\..*)_(pb|trevrpc)$/.exec(specifier);
      return match
        ? replace(specifier, `${posix.join(posix.dirname(name), match[1])}.proto`, match[2])
        : replace(specifier);
    }),
  );
  let index = 0;
  return code.replace(pattern, (_, before, _specifier, after) => {
    return before + replaced[index++] + after;
  });
}
