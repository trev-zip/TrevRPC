## Answers HTTP requests, which curl makes over HTTP/1.1, HTTP/2 and HTTP/3.

import std/[os, sequtils, strutils]
import chronos, chronos/asyncproc
import trevrpc
import ./support

let Echo = newMethod("/test.v1.Test/Echo", Unary)

const
  Large = 8 * 1024 * 1024 ## More than anything on the way holds.
  Versions = [Http1, Http2, Http3]

type
  Reply = object ## What curl got.
    exit: int ## 0 unless it says that something is wrong.
    status: int
    version: string
    head, body: string

  Seen = ref object
    waiting, cancelled: int
      ## Handlers that wait for nothing to come, and that were cancelled there.
    full: int ## Sends for which there was no room.
    parts, largest: int ## Of the bodies that `/count` read.
    errors: seq[string]
    kept: HttpRequest ## One whose client went away.
    seen: AsyncEvent ## Fires once the client has a part of the body.

  Curl = object
    server: Server
    roots: string ## The file with the certificate.

proc until(condition: proc(): bool {.gcsafe, raises: [].}) {.async.} =
  let started = Moment.now
  while not condition():
    doAssert Moment.now - started < 20.seconds
    await sleepAsync(1.milliseconds)

# The client.

proc start(
    curl: Curl, version: HttpVersion, path: string, arguments: seq[string] = @[]
): Future[AsyncProcessRef] {.async.} =
  let
    (flag, port) =
      case version
      of Http1:
        ("--http1.1", curl.server.tcpPort)
      of Http2:
        ("--http2", curl.server.tcpPort)
      of Http3:
        ("--http3-only", curl.server.port)
    common = @[
      "--silent", "--no-progress-meter", "--no-buffer", "--include", "--max-time", "40",
      "--cacert", curl.roots, flag,
    ]
  return await startProcess(
    "curl",
    arguments =
      common & arguments & @["https://127.0.0.1:" & $port & path.replace(" ", "%20")],
    options = {AsyncProcessOption.UsePath},
    stdinHandle = AsyncProcess.Pipe,
    stdoutHandle = AsyncProcess.Pipe,
  )

proc seePart(process: AsyncProcessRef) {.async.} =
  ## Waits for the part of the body that the handler sent.
  var read: array[4096, byte]
  discard await process.stdoutStream.readUntil(
    addr read[0], read.len, @(toOpenArrayByte("part", 0, 3))
  )

proc exit(process: AsyncProcessRef): Future[int] {.async.} =
  ## Waits for the end of the process. `waitForExit` waits for a signal that the system may give one of
  ## the library's threads instead.
  await until(
    proc(): bool =
      not process.running.get(false)
  )
  result = process.peekExitCode.get
  await process.closeWait()

proc finish(process: AsyncProcessRef): Future[Reply] {.async.} =
  let output = (await process.stdoutStream.read()).text
  result = Reply(exit: await process.exit())
  # What came before the final response says nothing here.
  var rest = output
  while true:
    let parts = rest.split("\r\n\r\n", maxsplit = 1)
    if parts.len < 2:
      return
    rest = parts[1]
    result.head = parts[0]
    result.body = parts[1]
    let line = parts[0].splitLines[0].splitWhitespace
    result.version = line[0]
    result.status = parseInt(line[1])
    if result.status >= 200:
      break

proc fetch(
    curl: Curl, version: HttpVersion, path: string, arguments: seq[string] = @[]
): Future[Reply] {.async.} =
  return await finish(await curl.start(version, path, arguments))

proc values(reply: Reply, name: string): seq[string] =
  ## Those of a header.
  for line in reply.head.splitLines:
    let parts = line.split(": ", maxsplit = 1)
    if parts.len == 2 and cmpIgnoreCase(parts[0], name) == 0:
      result.add parts[1]

# The server.

proc wait(seen: Seen) {.async: (raises: [CancelledError]).} =
  ## Until the handler is cancelled, which then takes a while to be done.
  inc seen.waiting
  try:
    await newAsyncEvent().wait()
  except CancelledError as error:
    await noCancel sleepAsync(20.milliseconds)
    inc seen.cancelled
    raise error
  finally:
    dec seen.waiting

proc describe(request: HttpRequest): Future[HttpResponse] {.async.} =
  var body: string
  while (let part = await request.receive(); part.isSome):
    doAssert part.get.len > 0
    body.add part.get.text
  return newHttpResponse(
    [
      request.httpMethod,
      $request.version,
      request.path,
      request.query,
      request.headers.header("X-Test"),
      $(request.headers.header("missing") == ""),
      request.peer.get.host,
      $(request.authority == "127.0.0.1:" & request.authority.split(':')[^1]),
      body,
    ].join("|"),
    status = 201,
    headers = @[("Set-Cookie", "a=1"), ("set-cookie", "b=2")],
  )

proc count(request: HttpRequest, seen: Seen) {.async.} =
  var total = 0
  while (let part = await request.receive(); part.isSome):
    total += part.get.len
    inc seen.parts
    seen.largest = max(seen.largest, part.get.len)
  request.respond(headers = @[("content-type", "text/plain")])
  doAssert request.responded
  doAssert await request.send($total)

proc download(request: HttpRequest, seen: Seen) {.async.} =
  # Without `respond`, which leaves it to the first part.
  var part = newSeq[byte](16 * 1024)
  for index in 0 ..< Large div part.len:
    part[0] = byte(index mod 251)
    case request.trySend(part)
    of Sent:
      discard
    of Full:
      inc seen.full
      doAssert await request.send(part)
    of Ended:
      doAssert request.httpMethod == "HEAD", "the client is there"
      return

proc handle(request: HttpRequest, seen: Seen) {.async.} =
  ## What needs no response as a whole.
  case request.path
  of "/count":
    await request.count(seen)
  of "/download":
    await request.download(seen)
  of "/endless":
    # Without a turn of the event loop unless `send` waits.
    while await request.send(newSeq[byte](1024)):
      discard
  of "/echo":
    request.respond()
    while (let part = await request.receive(); part.isSome):
      doAssert await request.send(part.get)
  of "/wait":
    await seen.wait()
  of "/wait-in-body":
    doAssert await request.send("part")
    seen.kept = request
    await seen.wait()
  of "/wait-for-body":
    doAssert (await request.receive()).isSome
    inc seen.waiting
    try:
      discard await request.receive()
      doAssert false, "it never comes"
    finally:
      dec seen.waiting
      inc seen.cancelled
  of "/crash":
    raise newException(ValueError, "a secret")
  of "/fail":
    raise newRpcError(NotFound, "a failure")
  of "/crash-in-body":
    doAssert await request.send("part")
    await seen.seen.wait()
    raise newException(ValueError, "too late")
  of "/twice":
    request.respond(200)
    request.respond(200)
  of "/silent":
    discard
  else:
    request.respond(404)

proc newTestServer(seen: Seen, options: ServerOptions): Server =
  result = newServer(options)
  result.onError = proc(call: Call, error: ref CatchableError) =
    doAssert call of HttpRequest
    # Without the trace of its future.
    seen.errors.add HttpRequest(call).path & " " & error.msg.splitLines[0]
  result.handle(Echo) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    return call.request
  result.handleHttp do(request: HttpRequest) {.async.}:
    await request.handle(seen)

# The tests.

proc testWhole(curl: Curl, version: HttpVersion) {.async.} =
  ## Against a server whose handler returns its responses.
  let reply = await curl.fetch(
    version,
    "/a b?query=1&more?",
    @["--data", "body", "--header", "X-Test: value", "--header", "x-test: later"],
  )
  doAssert reply.exit == 0 and reply.status == 201, $reply
  doAssert reply.body ==
    "POST|" & $version & "|/a%20b|query=1&more?|value|true|127.0.0.1|true|body", $reply
  doAssert reply.values("set-cookie") == @["a=1", "b=2"], $reply
  doAssert reply.values("content-length") == @[$reply.body.len], $reply
  doAssert reply.version == (
    case version
    of Http1: "HTTP/1.1"
    of Http2: "HTTP/2"
    of Http3: "HTTP/3"
  ), $reply

  # It says how long its body would be.
  let head = await curl.fetch(version, "/head", @["--head"])
  doAssert head.exit == 0 and head.status == 201 and head.body == "", $head
  doAssert parseInt(head.values("content-length")[0]) > 0, $head

proc testInvalid(
    curl: Curl, response: ref HttpResponse, errors: ref seq[string]
) {.async.} =
  for (invalid, message) in [
    (HttpResponse(status: 99), "status 99"),
    (HttpResponse(status: -1), "status -1"),
    (HttpResponse(headers: @[("no spaces", "")]), "status 200"),
    (HttpResponse(headers: @[("name", "line\nbreak")]), "status 200"),
  ]:
    response[] = invalid
    let reply = await curl.fetch(Http2, "/")
    doAssert reply.exit == 0 and reply.status == 500 and reply.body == "", $reply
    doAssert errors[].len == 1 and message in errors[][0], $errors[]
    errors[].setLen(0)
  response[] = HttpResponse(status: 204, body: @[1'u8])
  for version in Versions:
    let reply = await curl.fetch(version, "/")
    doAssert reply.exit == 0 and reply.status == 204 and reply.body == "", $reply
    doAssert reply.values("content-length").len == 0, $reply

proc testStreams(curl: Curl, version: HttpVersion, seen: Seen, file: string) {.async.} =
  # What the library reads ahead of the handler is bounded, and so is what it takes to send.
  (seen.parts, seen.largest) = (0, 0)
  let counted = await curl.fetch(version, "/count", @["--upload-file", file])
  doAssert counted.exit == 0 and counted.body == $Large, $counted.head
  doAssert counted.values("content-type") == @["text/plain"], counted.head
  doAssert seen.parts > 8 and seen.largest < Large div 8, $seen.largest

  seen.full = 0
  let download = await curl.fetch(version, "/download")
  doAssert download.exit == 0 and download.status == 200, download.head
  doAssert download.body.len == Large
  for index in 0 ..< Large div (16 * 1024):
    doAssert download.body[index * 16 * 1024] == char(index mod 251)
  doAssert seen.full > 0

  # Both ways at once.
  let echoed = await curl.fetch(version, "/echo", @["--upload-file", file])
  doAssert echoed.exit == 0 and echoed.body.len == Large, echoed.head
  doAssert echoed.body == readFile(file)

  let head = await curl.fetch(version, "/download", @["--head"])
  doAssert head.exit == 0 and head.status == 200 and head.body == "", $head
  # Nor does one that sends for as long as it can hold up the server.
  let endless = await curl.fetch(version, "/endless", @["--head"])
  doAssert endless.exit == 0 and endless.status == 200 and endless.body == "", $endless

proc testFailures(curl: Curl, version: HttpVersion, seen: Seen) {.async.} =
  for (path, message) in [
    ("/crash", "a secret"),
    ("/fail", "NotFound: a failure"),
    ("/silent", "the handler gave no response"),
  ]:
    let reply = await curl.fetch(version, path)
    doAssert reply.exit == 0 and reply.status == 500 and reply.body == "", $reply
    doAssert seen.errors == @[path & " " & message], $seen.errors
    seen.errors.setLen(0)

  # The client sees that the rest is missing.
  let cut = await curl.start(version, "/crash-in-body")
  await cut.seePart()
  seen.seen.fire()
  doAssert (await cut.finish()).exit != 0
  seen.seen.clear()
  doAssert seen.errors == @["/crash-in-body too late"], $seen.errors
  seen.errors.setLen(0)

  discard await curl.fetch(version, "/twice")
  doAssert seen.errors ==
    @["/twice FailedPrecondition: the request has a response already"], $seen.errors
  seen.errors.setLen(0)

proc testGone(curl: Curl, version: HttpVersion, seen: Seen) {.async.} =
  ## The handler of a client that goes away is cancelled, whatever it waits for.
  for path in ["/wait", "/wait-in-body", "/wait-for-body"]:
    let before = seen.cancelled
    # Its body is the standard input, which stays open, and which `.` does not wait for.
    let arguments =
      if path == "/wait-for-body":
        @["--upload-file", "."]
      else:
        @[]
    let process = await curl.start(version, path, arguments)
    if arguments.len > 0:
      # curl sends no request before it has something of the body.
      await process.stdinStream.write("part")
    await until(
      proc(): bool =
        seen.waiting == 1
    )
    if path == "/wait-in-body":
      # The part is there before the end of the body.
      await process.seePart()
    doAssert process.kill().isOk
    await until(
      proc(): bool =
        seen.cancelled == before + 1
    )
    discard await process.exit()
  doAssert seen.waiting == 0
  doAssert seen.errors.len == 0, $seen.errors
  # It is over for good.
  doAssert seen.kept.trySend(@[1'u8]) == Ended
  doAssert not await seen.kept.send("late")
  doAssert not await seen.kept.send(@[1'u8])
  try:
    seen.kept.respond()
    doAssert false, "it is over"
  except RpcError as error:
    doAssert error.status.code == Cancelled, error.msg

proc testStop(curl: Curl, version: HttpVersion, seen: Seen) {.async.} =
  ## Stopping cancels the handlers, and waits for them.
  await curl.server.start()
  let
    before = seen.cancelled
    waiting = await curl.start(version, "/wait")
    sending = await curl.start(version, "/wait-in-body")
  await until(
    proc(): bool =
      seen.waiting == 2
  )
  await sending.seePart()
  let started = Moment.now
  await curl.server.stop()
  # Not after the time that the server gives connections to close.
  doAssert Moment.now - started < 20.seconds
  doAssert seen.waiting == 0 and seen.cancelled == before + 2
  doAssert seen.errors.len == 0, $seen.errors
  let unanswered = await waiting.finish()
  # Over HTTP/3, it may see the connection close first.
  doAssert unanswered.status == 503 or version == Http3, $unanswered
  doAssert (await sending.finish()).exit != 0

proc testNone(curl: Curl, certificate: DevelopmentCertificate) {.async.} =
  ## Without a handler, a server answers nothing over HTTP, or says so at the port of browsers.
  for webTransport in [false, true]:
    let server = newServer(
      ServerOptions(
        address: "127.0.0.1",
        developmentCertificate: certificate,
        webTransport: webTransport,
      )
    )
    await server.start()
    let reply = await Curl(server: server, roots: curl.roots).fetch(Http1, "/")
    if webTransport:
      doAssert reply.exit == 0 and reply.status == 404, $reply
    else:
      doAssert reply.exit != 0 and reply.status == 0, $reply
    await server.stop()

proc testCall(server: Server, certificate: DevelopmentCertificate) {.async.} =
  ## Calls share the server with requests.
  let
    client = newClient()
    options =
      ChannelOptions(rootCertificates: certificate.pem, onlyRootCertificates: true)
    channel = await client.connect("https://127.0.0.1:" & $server.port, options)
  doAssert (await channel.unary(Echo, @[1'u8])).body == @[1'u8]
  await client.close()

proc testThreads(roots: string, options: ServerOptions) {.async.} =
  ## Those of a server that has several take the requests in turns.
  let server = newServer(options, 2) do(handlers: Handlers):
    handlers.handleHttp do(request: HttpRequest) -> Future[HttpResponse] {.async.}:
      return newHttpResponse($getThreadId())
  await server.start()
  let curl = Curl(server: server, roots: roots)
  for version in Versions:
    var threads: seq[string]
    for _ in 1 .. 4:
      let reply = await curl.fetch(version, "/")
      doAssert reply.exit == 0 and reply.status == 200, $reply
      threads.add reply.body
    doAssert threads[0 .. 1] == threads[2 .. 3] and threads[0] != threads[1], $threads
    doAssert $getThreadId() notin threads
  await server.stop()

proc main() {.async.} =
  let
    certificate = newDevelopmentCertificate()
    options = ServerOptions(address: "127.0.0.1", developmentCertificate: certificate)
    dir = getTempDir() / "trevrpc-nim-http-" & $getCurrentProcessId()
  createDir(dir)
  defer:
    removeDir(dir)
  let
    roots = dir / "roots.pem"
    file = dir / "large"
  writeFile(roots, certificate.pem)
  writeFile(file, toSeq(0 ..< Large).mapIt(char(it mod 253)).join(""))

  let
    whole = newServer(options)
    response = new HttpResponse
    errors = new seq[string]
  whole.onError = proc(call: Call, error: ref CatchableError) =
    errors[].add error.msg
  whole.handleHttp do(request: HttpRequest) -> Future[HttpResponse] {.async.}:
    if request.path == "/":
      return response[]
    return await request.describe()
  await whole.start()
  for version in Versions:
    await Curl(server: whole, roots: roots).testWhole(version)
  await Curl(server: whole, roots: roots).testInvalid(response, errors)
  await whole.stop()

  let
    seen = Seen(seen: newAsyncEvent())
    server = newTestServer(seen, options)
    curl = Curl(server: server, roots: roots)
  await server.start()
  await server.testCall(certificate)
  for version in Versions:
    await curl.testStreams(version, seen, file)
    await curl.testFailures(version, seen)
    # A client that is killed says nothing over UDP, which takes until the idle timeout to notice. Nor
    # does Wine always close the TCP connection of a program that is killed, as Windows does.
    if version != Http3 and getEnv("TREVRPC_WINE").len == 0:
      await curl.testGone(version, seen)
  await server.stop()
  for version in Versions:
    await curl.testStop(version, seen)
  await curl.testNone(certificate)
  await testThreads(roots, options)
  echo "ok"

waitFor main()
