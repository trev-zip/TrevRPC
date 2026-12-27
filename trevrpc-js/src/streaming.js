// What the streaming calls of every engine share: sending a whole stream of requests, and iterating
// over the responses.

/**
 * Sends every message of `requests`, an iterable or async iterable, on `call`, then closes its
 * request stream. If the server ends the call first, which `ended` tells, the rest is not sent and
 * nothing is thrown: the response side reports the outcome. A send that fails otherwise rejects as
 * the call's send() does, and requests that throw cancel the call with that error and reject with
 * it.
 */
export async function sendEach(call, requests, ended) {
  let sendFailure;
  try {
    for await (const request of requests) {
      try {
        await call.send(request);
      } catch (error) {
        if (ended()) {
          return; // the server ended the call; the response side reports how
        }
        sendFailure = error;
        throw error;
      }
    }
  } catch (error) {
    if (error !== sendFailure) {
      await call.close(error);
    }
    throw error;
  }
  await call.closeSend();
}

/**
 * An async iterator over what `receive` returns until it returns undefined. Leaving the loop early
 * closes `call`.
 */
export function iterateCall(call, receive) {
  return {
    next: async () => {
      const value = await receive();
      return value === undefined ? { done: true, value: undefined } : { done: false, value };
    },
    return: async () => {
      await call.close();
      return { done: true, value: undefined };
    },
    [Symbol.asyncIterator]() {
      return this;
    },
  };
}
