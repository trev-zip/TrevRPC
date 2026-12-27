// @trevrpc/server. The server lives in @trevrpc/client, whose Node.js runtime it shares: one addon
// and one copy of the call internals serve the clients and servers of a process. This package is
// its entry point, at the exact version of that runtime, and depends on the addon.
export * from "@trevrpc/client/internal/server";
