// Runs protoc-gen-es for the build scripts: generates protobuf-es messages and service descriptors,
// which createClient() takes, as JavaScript with declarations, or, when asked, protoc-gen-trevrpc-js
// of this checkout, which generates the same code with the message codecs.
import { execFile } from "node:child_process";
import { chmod, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

const run = promisify(execFile);

const codecPlugin = fileURLToPath(
  new URL("../protoc-gen-trevrpc-js/bin/protoc-gen-trevrpc-js", import.meta.url),
);

/**
 * Generates `files`, found in `protoDirs`, into `outDir` with the protoc-gen-es that `from` (a
 * file or directory URL, by default this package) resolves, or with protoc-gen-trevrpc-js if
 * `codecs` is set, for `target`: JavaScript with declarations, or TypeScript ("ts").
 */
export async function generateEs({
  protoDirs,
  files,
  outDir,
  from = import.meta.url,
  codecs = false,
  target = "js+dts",
}) {
  const plugin = createRequire(from).resolve("@bufbuild/protoc-gen-es/bin/protoc-gen-es");
  // protoc runs plugins directly; these run with the node running the build, whatever the shebang
  // of the package's script says.
  const launcherDir = await mkdtemp(join(tmpdir(), "protoc-gen-es-"));
  const launcher = async (name, script) => {
    const path = join(launcherDir, name);
    await writeFile(path, `#!${process.execPath}\nawait import(${JSON.stringify(script)});\n`);
    await chmod(path, 0o755);
    return path;
  };
  try {
    const [name, script] = codecs ? ["trevrpc-js", codecPlugin] : ["es", plugin];
    const args = [
      `--plugin=protoc-gen-${name}=${await launcher(`protoc-gen-${name}`, script)}`,
      `--${name}_out=${outDir}`,
      `--${name}_opt=target=${target},import_extension=js`,
    ];
    await mkdir(outDir, { recursive: true });
    await run("protoc", [...args, ...protoDirs.map((dir) => `--proto_path=${dir}`), ...files]);
  } finally {
    await rm(launcherDir, { recursive: true, force: true });
  }
}
