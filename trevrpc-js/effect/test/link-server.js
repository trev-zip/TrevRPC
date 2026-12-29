// Links the trevrpc-js of this checkout as the @trevrpc/client that @trevrpc/server in ../server
// depends on, for the tests and types of the server. npm links that package here but installs none
// of its dependencies, and the server has to run on the same copy of the client as the adapter: it
// knows the errors of its own copy only.
import { mkdir, rm, symlink } from "node:fs/promises";
import { fileURLToPath } from "node:url";

const scope = fileURLToPath(new URL("../../server/node_modules/@trevrpc", import.meta.url));

await mkdir(scope, { recursive: true });
await rm(`${scope}/client`, { recursive: true, force: true });
await symlink("../../..", `${scope}/client`);
