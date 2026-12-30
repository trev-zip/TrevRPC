// The Echo scenarios of the load benchmark's JavaScript clients: the operations that measure() in
// measure.js runs, on any client with Echo's methods, and what they check of its answers. It imports
// nothing, as measure.js, for the Node.js baseline (bench/baseline/node).

/**
 * Echo's request around a payload message: the repeat and records payloads' text is its message,
 * and the structured payload's array its records.
 */
export const echoRequest = (message) =>
  typeof message === "string" ? { message } : { records: message };

/** The bytes of message a payload message carries, and the records. */
export const messageBytes = (message) => (typeof message === "string" ? message.length : 0);
export const messageRecords = (message) => (typeof message === "string" ? 0 : message.length);

/**
 * The unary scenario's operation, made for a worker from its payload: it sends the request that
 * requestOf makes around the next payload, with call(request), which answers as Echo.Unary does.
 */
export function unaryOperation(call, requestOf) {
  return (payload) =>
    once(async () => {
      const message = payload.next();
      expectEcho(await call(requestOf(message)), message);
      return 1;
    });
}

/**
 * The client-stream scenario's operation, made for a worker from its payload and its messages per
 * call: it opens a call with open(), which answers as Echo.ClientStream does, and sends it count
 * of the requests that requestOf makes around the payload.
 */
export function clientStreamOperation(open, requestOf) {
  return (payload, count) =>
    once(async (moved) => {
      const call = await open();
      try {
        let bytes = 0;
        let records = 0;
        for (let i = 0; i < count; i++) {
          const message = payload.next();
          bytes += messageBytes(message);
          records += messageRecords(message);
          await call.send(requestOf(message));
          moved();
        }
        const response = await call.closeAndRecv();
        expectCount(response.index, count);
        expectEchoOf(response, bytes, records);
        return count;
      } catch (error) {
        // A request that the client's validator rejects leaves the call open.
        call.close().catch(() => {});
        throw error;
      }
    });
}

/**
 * The scenarios' operations on an Echo client, each made for a worker from its payload and its
 * messages per streaming call or burst: `run` calls it and resolves with the messages it carried
 * (see measure). options go to every call.
 */
export function echoOperations(echo, options) {
  return {
    unary: unaryOperation((request) => echo.unary(request, options), echoRequest),
    "server-stream": (payload, count) =>
      once(async (moved) => {
        const message = payload.next();
        const stream = await echo.serverStream({ ...echoRequest(message), count }, options);
        let received = 0;
        for await (const response of stream) {
          expectEcho(response, message);
          received++;
          moved();
        }
        return expectCount(received, count);
      }),
    "client-stream": clientStreamOperation(() => echo.clientStream(options), echoRequest),
    bidi: (payload) => {
      const stream = keptBidi(() => echo.bidi(options));
      return {
        async run() {
          try {
            const call = await stream.open();
            const message = payload.next();
            await call.send(echoRequest(message));
            const response = await call.recv();
            if (response === undefined) {
              throw new Error("the stream ended");
            }
            expectEcho(response, message);
            return 1;
          } catch (error) {
            stream.close();
            throw error;
          }
        },
        close: stream.close,
      };
    },
    // One request asks for the whole burst, {message, count}; the stream is opened before the
    // burst begins, which measure times.
    "burst-stream": (payload, count) => {
      const stream = keptBidi(() => echo.bidi(options));
      return {
        open: stream.open,
        async run(moved) {
          try {
            const call = await stream.open();
            const message = payload.next();
            const request = stream.nextRequest();
            await call.send({ message, count });
            for (let i = 0; i < count; i++) {
              const response = await call.recv();
              if (response === undefined) {
                throw new Error("the stream ended inside a burst");
              }
              expectLength(response, message);
              expectIndex(response, request);
              moved();
            }
            return count;
          } catch (error) {
            stream.close();
            throw error;
          }
        },
        close: stream.close,
      };
    },
  };
}

/**
 * The scenarios' operations on a fetch client of Echo (connect-web, gRPC-Web or JSON), made as
 * echoOperations' are: only unary and server-stream, which fetch can call. options go to every
 * call.
 */
export function fetchOperations(client, options) {
  return {
    unary: (payload) =>
      once(async () => {
        const message = payload.next();
        expectEcho(await client.unary(echoRequest(message), options), message);
        return 1;
      }),
    "server-stream": (payload, count) =>
      once(async (moved) => {
        const message = payload.next();
        let received = 0;
        for await (const response of client.serverStream(
          { ...echoRequest(message), count },
          options,
        )) {
          expectEcho(response, message);
          received++;
          moved();
        }
        return expectCount(received, count);
      }),
  };
}

/**
 * A worker's Bidi stream, open across operations and opened again by the open that follows a
 * close.
 */
function keptBidi(openCall) {
  let call;
  // The requests sent on the current stream, which number its echoes' indexes.
  let sent = 0;
  return {
    open: async () => {
      call ??= await openCall();
      return call;
    },
    /** The number of the request about to be sent. */
    nextRequest: () => sent++,
    close: () => {
      call?.close().catch(() => {});
      call = undefined;
      sent = 0;
    },
  };
}

/** An operation that holds nothing across runs. */
export function once(run) {
  return { run, close: () => {} };
}

/** Throws unless response has as many bytes of message as message, a string. */
export function expectLength(response, message) {
  if (response.message.length !== message.length) {
    throw new Error(`response has ${response.message.length} bytes, want ${message.length}`);
  }
}

/**
 * Throws unless response echoes a payload message: the same number of bytes of message and of
 * records. A JSON response leaves its records out when it has none.
 */
export function expectEcho(response, message) {
  expectEchoOf(response, messageBytes(message), messageRecords(message));
}

/** Throws unless response has bytes bytes of message and records records. */
export function expectEchoOf(response, bytes, records) {
  const received = response.records?.length ?? 0;
  if (response.message.length !== bytes || received !== records) {
    throw new Error(
      `response has ${response.message.length} bytes and ${received} records, want ${bytes} and ${records}`,
    );
  }
}

function expectIndex(response, request) {
  if (response.index !== request) {
    throw new Error(`echo of request ${response.index}, want request ${request}`);
  }
}

export function expectCount(received, count) {
  if (received !== count) {
    throw new Error(`received ${received} responses, want ${count}`);
  }
  return received;
}
