// The TCP connections of the load client, whose bytes are the result's wire_bytes_per_msg.
import { subscribe, unsubscribe } from "node:diagnostics_channel";

/** Where Node.js announces every socket that net.connect() makes. */
const Connections = "net.client.socket";

/**
 * The sockets that net.connect() makes until close(). The client connects to nothing but the server.
 * Both libraries run TLS on such a socket, so that its counters are of what TCP carries: TLS records
 * and HTTP/2 framing included.
 */
export class ClientSockets {
  /** How many there were. */
  count = 0;
  #open = new Set();
  #hasLost = false;
  #add = ({ socket }) => {
    this.count++;
    this.#open.add(socket);
    socket.once("close", () => {
      this.#open.delete(socket);
      this.#hasLost = true;
    });
  };

  constructor() {
    subscribe(Connections, this.#add);
  }

  /** The bytes they carried both ways, or undefined once one closed, whose count is over. */
  bytes() {
    if (this.#hasLost) {
      return undefined;
    }
    let total = 0;
    for (const socket of this.#open) {
      total += socket.bytesRead + socket.bytesWritten;
    }
    return total;
  }

  /** Closes the connections, which fails the calls on them. */
  destroy() {
    for (const socket of this.#open) {
      socket.destroy();
    }
  }

  close() {
    unsubscribe(Connections, this.#add);
  }
}
