// TypeScript's content mapper for .proto files. TypeScript starts it, as the typescript field of
// package.json says, and sends JSON-RPC requests over standard input:
// https://www.typescriptlang.org/docs/handbook/content-mappers/implementation.html
//
// A .proto file maps to the declarations of protoc-gen-es followed by those of
// protoc-gen-trevrpc-js. They only type the import; index.js provides the code.
import { createHash } from "node:crypto";
import { readdir, readFile } from "node:fs/promises";
import { findPackageJSON } from "node:module";
import { dirname, join, relative, resolve } from "node:path";

import {
  findCompiler,
  generatorVersions,
  importNames,
  offsetAt,
  ProtoCompiler,
  ProtoError,
  realPath,
  replaceImports,
  slashed,
} from "./compiler.js";

/**
 * The SpanMapKind of every name: an alias, even where the generated name is the proto's. TypeScript
 * writes edits through the verbatim kind, whatever its features, so renaming a message in TypeScript
 * would rename its declaration in the proto, but not its uses there or in other protos.
 */
const Alias = 2;
/**
 * The SpanMapFeatures of a name: hover, definition, type definition, implementation, references and
 * document highlights.
 */
const NameFeatures = 1 | 8 | 16 | 32 | 64 | 128;

const projects = new Map();

const handlers = {
  initialize: () => ({ positionEncoding: "utf-16", diagnosticSource: "proto" }),

  async openProject({ projectHandle, configFileName, options = {} }) {
    const base = configFileName === "" ? process.cwd() : dirname(configFileName);
    const optionDiagnostics = [];
    const report = (path, messageText) => optionDiagnostics.push({ path, messageText, code: 1 });

    const roots = typeof options.roots === "string" ? [options.roots] : options.roots;
    if (!Array.isArray(roots) || !roots.length || roots.some((root) => typeof root !== "string")) {
      report(["roots"], "'roots' must name the directories that protos are in.");
    }
    if (options.compiler !== undefined && typeof options.compiler !== "string") {
      report(["compiler"], "'compiler' must be the name or path of trevrpc or protoc.");
    }
    for (const name of Object.keys(options)) {
      if (name !== "roots" && name !== "compiler") {
        report([name], `Unknown option '${name}'.`);
      }
    }

    const project = { base, protos: undefined };
    projects.set(projectHandle, project);
    const directories = [];
    const watched = [];
    const identity = createHash("sha256").update(generatorVersions);
    if (optionDiagnostics.length === 0) {
      for (const [index, root] of roots.entries()) {
        const directory = resolve(base, root);
        try {
          watched.push(...(await protoFiles(directory)));
          directories.push(directory);
        } catch (error) {
          const path = typeof options.roots === "string" ? ["roots"] : ["roots", index];
          report(path, `Cannot read the proto root '${root}': ${error.message}`);
        }
      }
    }
    if (optionDiagnostics.length === 0) {
      try {
        const compiler = await findCompiler(options.compiler, base);
        identity.update(`\0${compiler.version}`);
        project.protos = new ProtoCompiler({ roots: directories, compiler, target: "dts" });
      } catch (error) {
        const path = options.compiler === undefined ? [] : ["compiler"];
        report(path, `Cannot compile protos: ${error.message}`);
      }
    }
    identity.update(JSON.stringify(optionDiagnostics));

    // What a proto maps to also depends on the protos it imports, which TypeScript doesn't know of:
    // it maps every proto again when any of them changes.
    const files = [...new Set(watched)].toSorted((a, b) => (a < b ? -1 : 1));
    const texts = await Promise.all(files.map((file) => readFile(file, "utf8").catch(() => "")));
    files.forEach((file, index) => identity.update(`\0${file}\0${texts[index]}`));
    return {
      configIdentity: identity.digest("hex"),
      watchedFiles: [...files, ...missingImports(directories, files, texts)],
      optionDiagnostics,
    };
  },

  async transform({ projectHandle, fileName, content }) {
    const { base, protos } = projects.get(projectHandle);
    if (protos === undefined) {
      // The options are wrong, which openProject reported. tsc wouldn't show that next to errors
      // here.
      return { text: "export {};\n", extension: ".ts" };
    }
    try {
      const { name, proto, code, codecs } = await protos.generate(fileName, content);
      const codecModule = await packageSpecifier("@trevrpc/trevrpc-js/codec", fileName, base);
      const text = await replaceImports(
        declarations(code, codecs, codecModule),
        name,
        (specifier, imported) =>
          imported === undefined
            ? packageSpecifier(specifier, fileName, base)
            : protoSpecifier(protos, fileName, imported),
      );
      return { text, extension: ".ts", mappings: nameMappings(text, proto, content) };
    } catch (error) {
      const errors =
        error instanceof ProtoError
          ? error.errors
          : [{ message: error.message, start: 0, length: 0 }];
      return {
        text: "export {};\n",
        extension: ".ts",
        diagnostics: errors.map(({ message, start, length }) => ({
          messageText: message,
          start,
          length,
          code: 2,
        })),
      };
    }
  },

  closeProject({ projectHandle }) {
    projects.delete(projectHandle);
    return null;
  },
};

/** The .proto files in a directory and those in it, but for node_modules and hidden ones. */
async function protoFiles(directory) {
  const files = [];
  const walk = async (path) => {
    const entries = await readdir(path, { withFileTypes: true });
    await Promise.all(
      entries.map(async (entry) => {
        if (entry.name.startsWith(".") || entry.name === "node_modules") {
          return;
        }
        if (entry.isDirectory()) {
          await walk(join(path, entry.name));
        } else if (entry.name.endsWith(".proto")) {
          files.push(join(path, entry.name));
        }
      }),
    );
  };
  await walk(directory);
  return files;
}

/** Where the imports of `files` that are in none of the roots would be, to notice them appear. */
function missingImports(roots, files, texts) {
  const found = new Set(files);
  const missing = new Set();
  for (const name of texts.flatMap(importNames)) {
    const paths = roots.map((root) => join(root, name));
    if (!paths.some((path) => found.has(path))) {
      paths.forEach((path) => missing.add(path));
    }
  }
  return missing;
}

/** The declarations of a file's messages and services, and of their codecs, as one module. */
function declarations(code, codecs, codecModule) {
  // A .ts file may only hold enums that are declared, with erasableSyntaxOnly.
  const messages = code.replace(/^export enum /gm, "export declare enum ");
  // The codecs' imports are the messages', and MessageCodec, which could be a message's name too. It
  // has an alias, such as MessageCodec$1, where a codec has its name: that of a message `Message`.
  const codecDeclarations = codecs
    .replace(/^(?:\/\/|\/\* eslint|import ).*\n/gm, "")
    .replace(
      /^(export declare const [\w$]+: (?:readonly )?)MessageCodec(?:\$\d+)?(?![\w$])/gm,
      (_, before) => `${before}import(${JSON.stringify(codecModule)}).MessageCodec`,
    );
  return `${messages}\n${codecDeclarations.trimStart()}`;
}

/** The specifier that imports another proto, relative to the file that imports it. */
async function protoSpecifier(protos, fileName, imported) {
  const path = await protos.locate(imported);
  if (path === undefined) {
    throw new Error(
      `The types of ${imported} are used here, but it is in none of the proto roots. Copy it into one.`,
    );
  }
  const specifier = slashed(relative(dirname(realPath(fileName)), path));
  return specifier.startsWith("../") ? specifier : `./${specifier}`;
}

/**
 * The specifier of a package that generated code imports. TypeScript looks for it from the .proto
 * file, which may be outside the project. If it isn't found there, this names the declarations of
 * the copy that the project in `base` uses.
 */
async function packageSpecifier(specifier, fileName, base) {
  if (findPackage(specifier, fileName) !== undefined) {
    return specifier;
  }
  const manifest = findPackage(specifier, join(base, "tsconfig.json"));
  if (manifest === undefined) {
    return specifier;
  }
  const { exports } = JSON.parse(await readFile(manifest, "utf8"));
  const subpath = specifier.split("/").slice(2).join("/");
  let target = exports[subpath === "" ? "." : `./${subpath}`];
  while (typeof target === "object" && target !== null) {
    target = target.types ?? target.import ?? target.default;
  }
  return typeof target === "string"
    ? slashed(join(dirname(manifest), target)).replace(/\.d\.ts$/, ".js")
    : specifier;
}

/** The package.json of the package that `specifier` resolves to from the file `from`. */
function findPackage(specifier, from) {
  try {
    return findPackageJSON(specifier, from);
  } catch {
    return undefined;
  }
}

/** Maps the names of messages, enums and services in `text` to where `source`, the proto, has them. */
function nameMappings(text, proto, source) {
  /** Where the declaration of each constant starts in the text: a type may have the same name. */
  const constants = new Map();
  for (const match of text.matchAll(/^export declare const ([\w$]+)/gm)) {
    constants.set(match[1], match.index + match[0].length - match[1].length);
  }
  const mappings = [];
  const named =
    /^ \* @generated from (?:message|enum|service) ([\w.]+)\n(?: \*(?!\/).*\n)* \*\/\nexport declare \w+ ([\w$]+)/gm;
  const spans = nameSpans(proto, source);
  for (const match of text.matchAll(named)) {
    const [whole, typeName, name] = match;
    const span = spans.get(typeName);
    if (span === undefined) {
      continue;
    }
    const map = (start, { length }) => {
      if (start !== undefined) {
        mappings.push([start, length, span.start, span.length, Alias, NameFeatures]);
      }
    };
    map(match.index + whole.length - name.length, name);
    for (const suffix of ["Schema", "Codec", "Codecs"]) {
      map(constants.get(name + suffix), name + suffix);
    }
  }
  return mappings.toSorted((a, b) => a[0] - b[0]);
}

/** Where `source` has the name of each message, enum and service of its descriptor. */
function nameSpans(proto, source) {
  const located = new Map(
    proto.sourceCodeInfo?.location.map(({ path, span }) => [path.join(), span]),
  );
  const spans = new Map();
  const add = (descriptor, path, scope) => {
    const typeName = scope === "" ? descriptor.name : `${scope}.${descriptor.name}`;
    // Field 1 of a message, an enum and a service is its name. A name is on one line, whose span
    // is the line and the columns of its start and end.
    const [line, column, end] = located.get([...path, 1].join()) ?? [];
    if (end !== undefined) {
      const start = offsetAt(source, line, column);
      spans.set(typeName, { start, length: offsetAt(source, line, end) - start });
    }
    descriptor.nestedType?.forEach((type, index) => add(type, [...path, 3, index], typeName));
    // The enums in a message; those of the file are added below.
    descriptor.enumType?.forEach((type, index) => add(type, [...path, 4, index], typeName));
  };
  proto.messageType.forEach((type, index) => add(type, [4, index], proto.package));
  proto.enumType.forEach((type, index) => add(type, [5, index], proto.package));
  proto.service.forEach((service, index) => add(service, [6, index], proto.package));
  return spans;
}

// JSON-RPC messages, each after a Content-Length header, as in the language server protocol.
let buffered = Buffer.alloc(0);
process.stdin.on("data", (chunk) => {
  buffered = Buffer.concat([buffered, chunk]);
  for (;;) {
    const headerEnd = buffered.indexOf("\r\n\r\n");
    if (headerEnd < 0) {
      return;
    }
    const start = headerEnd + 4;
    const [, length] = /content-length: *(\d+)/i.exec(buffered.toString("latin1", 0, headerEnd));
    const end = start + Number(length);
    if (buffered.length < end) {
      return;
    }
    void respond(JSON.parse(buffered.toString("utf8", start, end)));
    buffered = buffered.subarray(end);
  }
});

async function respond({ id, method, params }) {
  let outcome;
  try {
    if (!Object.hasOwn(handlers, method)) {
      outcome = { error: { code: -32601, message: `unknown method ${method}` } };
    } else {
      outcome = { result: await handlers[method](params) };
    }
  } catch (error) {
    outcome = { error: { code: -32603, message: String(error?.stack ?? error) } };
  }
  const message = JSON.stringify({ jsonrpc: "2.0", id, ...outcome });
  process.stdout.write(`Content-Length: ${Buffer.byteLength(message)}\r\n\r\n${message}`);
}
