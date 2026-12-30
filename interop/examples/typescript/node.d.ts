// What the programs use of Node.js, so that checking them needs no @types/node.
declare module "node:fs/promises" {
  export function readFile(path: string): Promise<Uint8Array>;
}
declare module "node:timers/promises" {
  export function setTimeout(milliseconds: number): Promise<void>;
}
