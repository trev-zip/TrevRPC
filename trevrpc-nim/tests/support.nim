## What the tests of servers share.

import chronos
import trevrpc

type Log* = AsyncQueue[string]
  ## What servers did, in order, which the tests wait for and compare.

const Patience* = 40.seconds
  ## Less than the tests' time limit, so that they say what is missing.

proc bytes*(text: string): seq[byte] =
  @(text.toOpenArrayByte(0, text.high))

proc text*(bytes: seq[byte]): string =
  result = newString(bytes.len)
  if bytes.len > 0:
    copyMem(addr result[0], unsafeAddr bytes[0], bytes.len)

template expectError*(expected: StatusCode, body: untyped): Status =
  var status: Status
  try:
    discard body
    doAssert false, "it should fail as " & $expected
  except RpcError as error:
    doAssert error.status.code == expected, error.msg
    status = error.status
  status

proc add*(log: Log, entry: string) {.gcsafe, raises: [].} =
  try:
    log.addLastNoWait(entry)
  except AsyncQueueFullError:
    raiseAssert "the log has no limit"

proc next*(log: Log): Future[string] {.async.} =
  try:
    return await log.popFirst().wait(Patience)
  except AsyncTimeoutError:
    raiseAssert "nothing more happened"

proc expect*(log: Log, expected: seq[string]) {.async.} =
  ## Waits until this happened, and nothing else before.
  for index, entry in expected:
    let actual = await log.next()
    doAssert actual == entry, actual & " instead of " & entry & ", number " & $index

proc waitForever*() {.async: (raises: [CancelledError]).} =
  await newAsyncEvent().wait()

proc newLocalServer*(certificate: DevelopmentCertificate): Server =
  newServer(ServerOptions(address: "127.0.0.1", developmentCertificate: certificate))

proc connect*(
    client: Client,
    server: Server,
    certificate: DevelopmentCertificate,
    transport = Quic,
): Future[RpcChannel] {.async.} =
  let port = if transport == Qmux: server.tcpPort else: server.port
  return await client.connect(
    "https://127.0.0.1:" & $port,
    ChannelOptions(
      rootCertificates: certificate.pem,
      onlyRootCertificates: true,
      transport: transport,
    ),
  )
