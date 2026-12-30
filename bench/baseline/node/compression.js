// The compressions of connect-node's client and server.
import { promisify } from "node:util";
import { constants, zstdCompress, zstdDecompress } from "node:zlib";

import { compressionBrotli, compressionGzip } from "@connectrpc/connect-node";

const compress = promisify(zstdCompress);
const decompress = promisify(zstdDecompress);

/**
 * zstd, which connect-node doesn't have, by Node.js's own, as compressionGzip is by its gzip. At
 * level 1, the level that TrevRPC compresses at.
 */
const compressionZstd = {
  name: "zstd",
  compress: (bytes) => compress(bytes, { params: { [constants.ZSTD_c_compressionLevel]: 1 } }),
  decompress: async (bytes, readMaxBytes) =>
    bytes.length === 0 ? new Uint8Array(0) : decompress(bytes, { maxOutputLength: readMaxBytes }),
};

/** The client's, by --compression mode. */
export const ClientCompressions = Object.freeze({
  gzip: compressionGzip,
  zstd: compressionZstd,
});
/** What the server takes. */
export const ServerCompressions = [compressionGzip, compressionBrotli, compressionZstd];
/** Every message is compressed, however small: connect-node otherwise leaves out those below 1 KiB. */
export const CompressMinBytes = 0;
