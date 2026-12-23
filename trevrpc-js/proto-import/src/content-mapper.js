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
  configFiles,
  findCompiler,
  findRoots,
  generatorVersions,
  importNames,
  offsetsIn,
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
    if (
      roots !== undefined &&
      (!Array.isArray(roots) || !roots.length || roots.some((root) => typeof root !== "string"))
    ) {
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
    /** The files that the roots are from, whether or not they exist, and the protos in them. */
    const settings = roots === undefined ? configFiles(base) : [];
    const directories = [];
    const watched = [];
    const identity = createHash("sha256").update(generatorVersions);
    if (optionDiagnostics.length === 0) {
      let compiler;
      try {
        compiler = await findCompiler(options.compiler, base);
        const { roots: own, deps } =
          roots === undefined
            ? await findRoots(compiler, base)
            : { roots: roots.map((root) => resolve(base, root)), deps: [] };
        for (const [index, directory] of own.entries()) {
          try {
            watched.push(...(await protoFiles(directory)));
            directories.push(directory);
          } catch (error) {
            const path = Array.isArray(options.roots) ? ["roots", index] : ["roots"];
            const root = roots?.[index] ?? directory;
            report(
              roots === undefined ? [] : path,
              `Cannot read the proto root '${root}': ${error.message}`,
            );
          }
        }
        // The path of a dep's root names the commit its files are of, so they aren't watched.
        identity.update(`\0${compiler.version}\0${[...own, ...deps].join("\0")}`);
        if (optionDiagnostics.length === 0) {
          const all = [...directories, ...deps];
          project.protos = new ProtoCompiler({ roots: all, compiler, target: "dts" });
        }
      } catch (error) {
        const path = compiler === undefined && options.compiler !== undefined ? ["compiler"] : [];
        report(path, `Protos can't be compiled: ${error.message}`);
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
      watchedFiles: [...settings, ...files, ...missingImports(directories, files, texts)],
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

/**
 * The names in generated declarations. Each is after a comment that ends with what it is generated
 * from. The text of the comment, which is the proto's own, may have such a line too, but not last.
 */
const GeneratedName =
  /^ *\* @generated from (message|enum value|enum|oneof|field|extension|service|rpc):? (.+)\n(?: *\* @deprecated\n)? *\*\/\n *(?:export declare \w+ )?([\w$]+)/gm;

/** The line after a field's, if it is in a oneof: every other field is followed by an empty line. */
const OneofCase = /[^\n]*\n *case: "([\w$]+)"/y;

/**
 * Maps the names in `text`, the declarations of a proto, to where `source`, the proto, has them:
 * messages, enums and services, with their schemas and codecs, and their fields, oneofs, enum
 * values, methods and extensions.
 */
function nameMappings(text, proto, source) {
  /** Where the declaration of each constant starts in the text: a type may have the same name. */
  const constants = new Map();
  for (const match of text.matchAll(/^export declare const ([\w$]+)/gm)) {
    constants.set(match[1], match.index + match[0].length - match[1].length);
  }
  const spans = nameSpans(proto, source);
  const mappings = [];
  const map = (start, name, key) => {
    const span = spans.get(key);
    if (start !== undefined && span !== undefined) {
      mappings.push([start, name.length, span.start, span.length, Alias, NameFeatures]);
    }
  };

  /** The message, enum or service whose members follow. */
  let scope;
  for (const match of text.matchAll(GeneratedName)) {
    const [whole, kind, from, name] = match;
    const end = match.index + whole.length;
    const start = end - name.length;
    switch (kind) {
      case "message":
      case "enum":
      case "service":
        scope = from;
        map(start, name, from);
        for (const suffix of ["Schema", "Codec", "Codecs"]) {
          map(constants.get(name + suffix), name + suffix, from);
        }
        break;
      case "field": {
        // Such as `optional string name = 1 [default = "a"];`.
        const key = `${scope} field ${/^[^=]*= (\d+)/.exec(from)?.[1]}`;
        map(start, name, key);
        // A field of a oneof is a type of two properties: `value`, and `case`, the field's name.
        OneofCase.lastIndex = end;
        const oneofCase = OneofCase.exec(text);
        if (oneofCase !== null) {
          map(OneofCase.lastIndex - 1 - oneofCase[1].length, oneofCase[1], key);
        }
        break;
      }
      case "enum value":
        map(start, name, `${scope} value ${from.slice(0, from.indexOf(" "))}`);
        break;
      case "extension":
        // It has the name of the message it is in, and a $ if that is a reserved word.
        map(start, name, `extension ${name.replace(/\$$/, "")}`);
        break;
      default: // A oneof or an rpc, by its full name.
        map(start, name, `${kind} ${from}`);
    }
  }
  return mappings.toSorted((a, b) => a[0] - b[0]);
}

/** Where `source` has the names of its descriptor, by the keys that nameMappings() looks for. */
function nameSpans(proto, source) {
  const offsetAt = offsetsIn(source);
  const located = new Map(
    proto.sourceCodeInfo?.location.map(({ path, span }) => [path.join(), span]),
  );
  const spans = new Map();
  const add = (key, path) => {
    // Field 1 of every descriptor here is its name. A name is on one line, whose span is the line
    // and the columns of its start and end.
    const [line, column, end] = located.get([...path, 1].join()) ?? [];
    if (end !== undefined) {
      const start = offsetAt(line, column);
      spans.set(key, { start, length: offsetAt(line, end) - start });
    }
  };
  /** Calls `visit` with each of `descriptors`, which are in the field `number` of what `path` has. */
  const each = (descriptors, path, number, visit) =>
    descriptors.forEach((descriptor, index) => visit(descriptor, [...path, number, index]));

  const within = (scope, { name }) => (scope === "" ? name : `${scope}.${name}`);
  const extension = (scope) => (field, path) => {
    const local = proto.package === "" ? scope : scope.slice(proto.package.length + 1);
    add(`extension ${[...local.split("."), field.name].filter(Boolean).join("_")}`, path);
  };
  const enumeration = (scope) => (type, path) => {
    const typeName = within(scope, type);
    add(typeName, path);
    each(type.value, path, 2, (value, at) => add(`${typeName} value ${value.name}`, at));
  };
  const message = (scope) => (type, path) => {
    const typeName = within(scope, type);
    add(typeName, path);
    each(type.field, path, 2, (field, at) => add(`${typeName} field ${field.number}`, at));
    each(type.oneofDecl, path, 8, (oneof, at) => add(`oneof ${typeName}.${oneof.name}`, at));
    each(type.nestedType, path, 3, message(typeName));
    each(type.enumType, path, 4, enumeration(typeName));
    each(type.extension, path, 6, extension(typeName));
  };
  each(proto.messageType, [], 4, message(proto.package));
  each(proto.enumType, [], 5, enumeration(proto.package));
  each(proto.extension, [], 7, extension(proto.package));
  each(proto.service, [], 6, (service, path) => {
    const typeName = within(proto.package, service);
    add(typeName, path);
    each(service.method, path, 2, (method, at) => add(`rpc ${typeName}.${method.name}`, at));
  });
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
