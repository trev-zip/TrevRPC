// The Channel of Node.js: the browser's, with native QUIC and QMux over TLS as its transports, which
// trevrpc-rust runs. Everything else about it, such as how it reconnects, is the same.
import * as tls from "node:tls";

import { abortable } from "../async.js";
import { byteView } from "../bytes.js";
import { CallEngine } from "../call-engine.js";
import { checkTimeout } from "../call.js";
import { certificateHashesUrl, fetchServerCertificateHashes } from "../certificate-hashes.js";
import { Channel as BaseChannel, Transports, WithSession, connectTimeoutMs } from "../channel.js";
import { MaxTimerDelayMs } from "../response-limits.js";
import {
  TrevRpcError,
  cancelled,
  deadlineExceeded,
  failedPrecondition,
  invalidArgument,
} from "../status.js";
import { checked, nativeBridge } from "./bridge.js";
import { held } from "./keep-alive.js";
import { NativeSession, connectSession } from "./session.js";

const NativeTransports = Object.freeze(["quic", "qmux"]);
const DefaultIdleTimeoutMs = 30_000;

/** The backup paths of each channel with the `multipath` option, which its sessions share. */
const backupPaths = new WeakMap();

/**
 * A connection to a TrevRPC server that reconnects in the background after it is lost: native QUIC,
 * or QMux over TLS where UDP is blocked. With the `transports` option it can use those of the
 * browser too, where the runtime has them.
 */
export class Channel extends BaseChannel {
  #maxFrameSize;

  // A channel dials in the background, so whoever waits for it keeps the process running.

  static connect(url, options) {
    return held(super.connect(url, options));
  }

  waitUntilReady() {
    return held(super.waitUntilReady());
  }

  [WithSession](open) {
    const opened = super[WithSession](open);
    return this.state === "connecting" ? held(opened) : opened;
  }

  constructor(url, options = {}, extra) {
    super(url, options, extra);
    this.#maxFrameSize = options.maxFrameSize;
  }

  /** The largest message of calls that say nothing else, or undefined for the default. */
  get maxFrameSize() {
    return this.#maxFrameSize;
  }

  /** Called by the constructor of the base class, before this class has any fields. */
  [Transports](url, options) {
    const { candidates, preferred } = super[Transports](url, options);
    // The options of a page that brings an implementation of its own mean that implementation.
    const own = options.WebTransport !== undefined || options.WebSocket !== undefined;
    const names = options.transports ?? (own ? preferred : NativeTransports);
    if (!NativeTransports.some((name) => names.includes(name))) {
      return { candidates, preferred };
    }
    // Checked before dialing, as an invalid option would fail every attempt.
    const addonOptions = nativeOptions(url, options);
    const { addon } = nativeBridge();
    checked(() => addon.NativeChannel.check({ ...addonOptions, qmux: false }));
    const metadata = this.connectionMetadata;
    const backups = options.multipath === true ? new addon.NativeBackupPaths() : undefined;
    backupPaths.set(this, backups);
    const native = (qmux) => ({
      transport: qmux ? "qmux" : "quic",
      dial: async (signal) => {
        const settings = { ...(await withHashes(addonOptions, url, options, signal)), qmux };
        settings.compression = await compressionOptions(options.compression);
        if (signal?.aborted) {
          throw cancelled("connection cancelled", signal.reason);
        }
        return await connectSession(settings, metadata, qmux ? undefined : backups, signal);
      },
    });
    return {
      candidates: { ...candidates, quic: native(false), qmux: native(true) },
      preferred: NativeTransports,
      compressionFirst: true,
    };
  }

  /**
   * The session a call with `options` runs on, if it runs calls itself; see call-engine.js. While
   * the channel first connects, that is a promise, which the call's signal and timeout end.
   */
  [CallEngine](options) {
    const session = super[WithSession](nativeSession);
    return session instanceof Promise ? held(whileConnecting(session, options)) : session;
  }

  setBackupAddresses(addresses) {
    const backups = this.#backups();
    checked(() => backups.setAddresses([...addresses]));
  }

  setBackupInterfaces(names) {
    const backups = this.#backups();
    if (!checked(() => backups.setInterfaces([...names]))) {
      throw failedPrecondition("backup interfaces need Linux or macOS");
    }
  }

  #backups() {
    const backups = backupPaths.get(this);
    if (backups === undefined) {
      throw failedPrecondition('backup paths need the multipath option and the "quic" transport');
    }
    return backups;
  }

  /**
   * The bytes and datagrams of the current session's QUIC connections, for the interop and bench
   * clients.
   *
   * @internal
   */
  wire() {
    return this.state === "ready" ? this[WithSession](nativeSession)?.wire() : undefined;
  }

  async connectionStats() {
    const session = this.state === "ready" ? this[WithSession](nativeSession) : undefined;
    return session === undefined ? await super.connectionStats() : session.stats();
  }
}

function nativeSession(session) {
  return session instanceof NativeSession ? session : undefined;
}

/**
 * Settles like `connecting`, unless the signal or the timeout of a call that waits for it ends the
 * wait first.
 */
function whileConnecting(connecting, { signal, timeoutMs }) {
  let timer;
  const waits = [connecting];
  if (timeoutMs != null) {
    checkTimeout(timeoutMs);
    if (timeoutMs <= MaxTimerDelayMs) {
      waits.push(
        new Promise((_, reject) => {
          timer = setTimeout(reject, timeoutMs, deadlineExceeded("RPC deadline exceeded"));
        }),
      );
    }
  }
  const waiting = waits.length === 1 ? connecting : Promise.race(waits);
  return (signal == null ? waiting : abortable(waiting, signal))
    .catch((error) => {
      throw signal?.aborted && !(error instanceof TrevRpcError)
        ? cancelled("RPC cancelled", error)
        : error;
    })
    .finally(() => clearTimeout(timer));
}

/** What the addon connects with; see `ChannelOptions` there. */
function nativeOptions(url, options) {
  const { protocol, host, hostname } = new URL(url);
  if (protocol !== "https:") {
    throw invalidArgument(`channel URL ${JSON.stringify(String(url))} must be an https: URL`);
  }
  const { serverCertificateHashes, tcpAddress } = options;
  const { ca, cert, key, serverName, rejectUnauthorized = true } = options.tls ?? {};
  if ((cert === undefined) !== (key === undefined)) {
    throw invalidArgument("tls.cert and tls.key go together");
  }
  const { idleTimeoutMs = DefaultIdleTimeoutMs, tcpUserTimeoutMs = idleTimeoutMs } = options;
  checkTimeout(idleTimeoutMs, "idleTimeoutMs");
  checkTimeout(tcpUserTimeoutMs, "tcpUserTimeoutMs");
  // An IP address in brackets is none to the addon.
  const name = serverName ?? hostname.replace(/^\[(.*)\]$/u, "$1");
  return {
    url: `https://${host}`,
    serverName: name,
    tcpAddress,
    // The base class bounds the attempts. The addon also bounds what goes on of one after it
    // returned a connection that takes early data, before the server answered.
    connectTimeout: connectTimeoutMs(options),
    idleTimeout: idleTimeoutMs,
    tcpUserTimeout: tcpUserTimeoutMs,
    minQuicConnections: options.minQuicConnections,
    maxQuicConnections: options.maxQuicConnections,
    maxFrameSize: options.maxFrameSize,
    earlyData: options.earlyData === true,
    ca: ca === undefined ? extraCertificates() : bytesList(ca),
    mozilla: ca === undefined,
    certificateHashes: serverCertificateHashes?.map(hashBytes),
    verify: rejectUnauthorized !== false,
    cert: cert === undefined ? undefined : bytesOf(cert),
    key: key === undefined ? undefined : bytesOf(key),
    streamCompressionMemory: options.streamCompressionMemory,
    fieldCompression: options.fieldCompression !== false,
    congestionController: options.congestionController,
  };
}

/** `options` with the hashes a development server publishes, fetched for every attempt. */
async function withHashes(addonOptions, url, options, signal) {
  const hashesUrl = certificateHashesUrl(url, options);
  if (hashesUrl === undefined) {
    return addonOptions;
  }
  const fetched = await fetchServerCertificateHashes(hashesUrl, { signal });
  const hashes = [...(addonOptions.certificateHashes ?? []), ...fetched.map(hashBytes)];
  return hashes.length === 0 ? addonOptions : { ...addonOptions, certificateHashes: hashes };
}

function hashBytes({ algorithm, value }) {
  if (algorithm !== "sha-256") {
    throw invalidArgument(`unsupported certificate hash algorithm ${JSON.stringify(algorithm)}`);
  }
  return byteView(value);
}

/** The certificates that NODE_EXTRA_CA_CERTS adds to the ones Node.js trusts. */
function extraCertificates() {
  return tls.getCACertificates?.("extra").map(bytesOf) ?? [];
}

/** PEM as a string, or PEM or DER as bytes. */
export function bytesOf(value) {
  return typeof value === "string" ? new TextEncoder().encode(value) : byteView(value);
}

/** One value of `bytesOf()`, or an array of them. */
export function bytesList(values) {
  return (Array.isArray(values) ? values : [values]).map(bytesOf);
}

/**
 * The addon's compression settings of the `compression` option, whose promise the base class
 * reports if it rejects: the channel then goes on with the dictionaries of none.
 */
async function compressionOptions(compression) {
  let settings;
  try {
    settings = await compression;
  } catch {
    return undefined;
  }
  return nativeCompression(settings);
}

/** What the addon takes of the settings from createCompression(). */
export function nativeCompression(settings) {
  if (settings == null) {
    return undefined;
  }
  const { level, dictionaries } = settings.source ?? {};
  if (dictionaries === undefined) {
    throw invalidArgument("compression must come from createCompression()");
  }
  return { level, dictionaries };
}

/** Opens a channel to a TrevRPC server and waits for its first connection. */
export function connect(url, options = {}) {
  return Channel.connect(url, options);
}

/** Returns a channel to a TrevRPC server that connects in the background. */
export function createChannel(url, options = {}) {
  return new Channel(url, options);
}
