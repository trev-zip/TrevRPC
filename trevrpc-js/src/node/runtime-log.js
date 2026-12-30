// What the runtime of the addon logs, which is about no call: connections that a server turned away,
// say. It is the process's, whatever server or channel it comes from.
import { invalidArgument } from "../status.js";

/** The levels by their numbers, each of which includes those before it. */
const Levels = Object.freeze(["none", "error", "warn", "info", "debug"]);

/** What is logged by default, and how; see `setRuntimeLog()` in server.d.ts. */
const settings = { level: "warn", log: logToConsole, isSet: false };

/** Checks the options of `setRuntimeLog()` and keeps them. */
export function configureRuntimeLog({ level = "warn", log = logToConsole } = {}) {
  if (!Levels.includes(level)) {
    throw invalidArgument(`level must be one of ${Levels.join(", ")}`);
  }
  if (typeof log !== "function") {
    throw invalidArgument("log must be a function");
  }
  Object.assign(settings, { level, log, isSet: true });
}

/** Has the addon send the events that the settings ask for, to `native`, its half of the bridge. */
export function applyRuntimeLog(native) {
  // Threads that did not ask leave them to one that did, or that came first.
  native.log(Levels.indexOf(settings.level), settings.isSet);
}

/** An event of the runtime arrived, with its level's number. */
export function runtimeLogged(level, event) {
  settings.log({ level: Levels[level], ...event });
}

/**
 * What the runtime logs of handlers that threw what is no status, and of a `fetch` that failed, by the
 * message, with the error. `onError` of the server heard of these, with what was thrown.
 */
const Reported = Object.freeze({
  __proto__: null,
  "RPC failed with an internal error": "Internal: internal server error",
  "HTTP fallback failed": "the handler gave no response",
});

function logToConsole({ level, message, fields }) {
  if (message in Reported && Reported[message] === fields.error) {
    return;
  }
  const about = Object.entries(fields).map(([name, value]) => `${name}=${quoted(value)}`);
  console[level](["[trevrpc]", message, ...about].join(" "));
}

/**
 * The value of a field, quoted unless it is one plain word: clients choose some, which must not add
 * lines to the log or control a terminal.
 */
function quoted(value) {
  return /^[!#-~]+$/.test(value)
    ? value
    : JSON.stringify(value).replaceAll(
        /[\p{Cc}\p{Cf}\p{Zl}\p{Zp}]/gu,
        (character) => `\\u{${character.codePointAt(0).toString(16)}}`,
      );
}
