## What limits calls, with the cases of trevrpc-rust/src/rate_limit.rs, and on a server.

import std/strutils
import chronos
import trevrpc, trevrpc/[ratelimit, siphash]

const
  Login = "/example.auth.Auth/Login"
  Search = "/example.search.Search/Query"
  Other = "/example.search.Search/Other"
  Neighbor = "192.0.2.2"
  Someone = "192.0.2.1"

type Clock = ref object ## One that tests move by hand.
  now: Moment

proc newClock(): Clock =
  Clock(now: Moment.init(1_000_000, Second))

proc read(clock: Clock): proc(): Moment {.gcsafe, raises: [].} =
  result = proc(): Moment =
    clock.now

func policy(requests: int, window: Duration): RatePolicy =
  RatePolicy(requests: requests, window: window)

func once(window = 1.minutes): Option[RatePolicy] =
  some(policy(1, window))

proc call(limiter: RateLimiter, path, address: string): Option[Status] =
  ## Has a client at an address, or at none, call a method, and returns why it may not.
  let
    limit = limiter.limitOf(path)
    peer =
      if address.len > 0:
        some(initTAddress(address, 4433))
      else:
        none(TransportAddress)
  if limit.isNil:
    return
  try:
    limiter.charge(limit, limiter.clientAt(peer))
  except RpcError as error:
    result = some(error.status)

proc allowed(limiter: RateLimiter, path, address: string, calls = 1) =
  for index in 1 .. calls:
    let status = limiter.call(path, address)
    doAssert status.isNone, path & " " & address & " " & $index & ": " & $status

proc rejected(limiter: RateLimiter, path, address: string, delay: Duration) =
  let status = limiter.call(path, address)
  doAssert status.isSome, path & " " & address
  doAssert status.get.code == ResourceExhausted
  doAssert status.get.retryDelay == some(delay), $status.get.retryDelay

proc testRefill() =
  # A token every second, up to three.
  let
    clock = newClock()
    limiter = newRateLimiter(
      RateLimitOptions(default: some(policy(3, 3.seconds)), clock: clock.read)
    )
  limiter.allowed(Search, Someone, 3)
  limiter.rejected(Search, Someone, 1.seconds)

  # A rejection takes nothing, and there is less to wait as time passes.
  clock.now += 400.milliseconds
  limiter.rejected(Search, Someone, 600.milliseconds)
  clock.now += 600.milliseconds
  limiter.allowed(Search, Someone)
  limiter.rejected(Search, Someone, 1.seconds)

  clock.now += 2.seconds
  limiter.allowed(Search, Someone, 2)
  limiter.rejected(Search, Someone, 1.seconds)

  # A client that was idle has all of them again, and no more.
  clock.now += 1.hours
  limiter.allowed(Search, Someone, 3)
  limiter.rejected(Search, Someone, 1.seconds)

proc testDelay() =
  # A token every 333,333,333 ns.
  let
    clock = newClock()
    limiter = newRateLimiter(
      RateLimitOptions(default: some(policy(3, 1.seconds)), clock: clock.read)
    )
  limiter.allowed(Search, Someone, 3)
  limiter.rejected(Search, Someone, 334.milliseconds)
  # It is always enough to wait that long.
  clock.now += 334.milliseconds
  limiter.allowed(Search, Someone)

proc testWhole() =
  ## A bucket has all of its requests, however its window divides and however long the server runs.
  for (requests, window) in [
    (7, 700.microseconds),
    (9, 1.seconds),
    (49, 1500.milliseconds),
    (1000, 60_001.milliseconds),
    (3, 400.days),
    (1, nanoseconds(int64.high - 1)),
    (int.high - 1, nanoseconds(int64.high - 1)),
  ]:
    for age in [ZeroDuration, 300.days, 36_500.days]:
      let
        clock = newClock()
        limiter = newRateLimiter(
          RateLimitOptions(default: some(policy(requests, window)), clock: clock.read)
        )
        calls = min(requests, 1000)
      clock.now += age
      limiter.allowed(Search, Someone, calls)
      if calls == requests:
        doAssert limiter.call(Search, Someone).isSome, $requests & " " & $window

proc testBackwards() =
  ## A clock that goes back does not make a full bucket take longer.
  let
    clock = newClock()
    limiter = newRateLimiter(
      RateLimitOptions(default: some(policy(2, 1.minutes)), clock: clock.read)
    )
  clock.now -= 1.minutes
  limiter.allowed(Search, Someone, 2)
  limiter.rejected(Search, Someone, 30.seconds)

proc testStatus() =
  for (window, text) in [
    (1.minutes, "60s"),
    (1500.milliseconds, "1.5s"),
    (1050.microseconds, "1.05ms"),
    (20.microseconds, "20µs"),
    (7.nanoseconds, "7ns"),
  ]:
    let limiter = newRateLimiter(
      RateLimitOptions(policies: @{Login: policy(1, window)}, clock: newClock().read)
    )
    limiter.allowed(Login, Someone)
    let status = limiter.call(Login, Someone).get
    doAssert status.message == "rate limit exceeded: 1 requests per " & text,
      status.message
    doAssert status.details.len == 1
    doAssert status.metadata.len == 0

proc testPolicies() =
  let limiter = newRateLimiter(
    RateLimitOptions(
      policies: @{Login: policy(1, 1.minutes)},
      default: some(policy(2, 1.minutes)),
      clock: newClock().read,
    )
  )
  limiter.allowed(Login, Someone)
  limiter.rejected(Login, Someone, 1.minutes)
  # Each method under the default has buckets of its own, as does each client.
  for path in [Search, Other]:
    limiter.allowed(path, Someone, 2)
    limiter.rejected(path, Someone, 30.seconds)
  limiter.allowed(Login, Neighbor)
  limiter.allowed(Search, Neighbor, 2)

  # So have methods with the same policy.
  let same = newRateLimiter(
    RateLimitOptions(
      policies: @{Login: once().get, Search: once().get}, clock: newClock().read
    )
  )
  same.allowed(Login, Someone)
  same.allowed(Search, Someone)
  same.rejected(Login, Someone, 1.minutes)

  # Without a default, the others are unlimited.
  let some = newRateLimiter(RateLimitOptions(policies: @{Login: once().get}))
  some.allowed(Search, Someone, 1000)
  doAssert some.len == 0

proc testAddresses() =
  let limiter =
    newRateLimiter(RateLimitOptions(default: once(), clock: newClock().read))
  limiter.allowed(Search, Someone)
  limiter.rejected(Search, Someone, 1.minutes)
  limiter.allowed(Search, Neighbor)
  # An IPv4 address counts as such in IPv6 too.
  limiter.rejected(Search, "::ffff:192.0.2.1", 1.minutes)
  limiter.rejected(Search, "::ffff:192.0.2.2", 1.minutes)
  limiter.allowed(Search, "::ffff:192.0.2.3")
  limiter.rejected(Search, "192.0.2.3", 1.minutes)

  # The addresses that begin with the same 64 bits are one client.
  limiter.allowed(Search, "2001:db8:1:2::1")
  limiter.rejected(Search, "2001:db8:1:2::2", 1.minutes)
  limiter.rejected(Search, "2001:db8:1:2:ffff:ffff:ffff:ffff", 1.minutes)
  limiter.allowed(Search, "2001:db8:1:3::1")
  limiter.rejected(Search, "2001:db8:1:3::99", 1.minutes)
  # Which is not the one without an address, nor an IPv4 one.
  limiter.allowed(Search, "::1")
  limiter.allowed(Search, "")
  limiter.allowed(Search, "0.0.0.0")

proc testPrefix() =
  proc limitTo(bits: int): RateLimiter =
    newRateLimiter(
      RateLimitOptions(default: once(), ipv6Prefix: bits, clock: newClock().read)
    )

  let network = limitTo(48)
  network.allowed(Search, "2001:db8:1:2::1")
  network.rejected(Search, "2001:db8:1:3::1", 1.minutes)
  network.rejected(Search, "2001:db8:1:ffff::1", 1.minutes)
  network.allowed(Search, "2001:db8:2::1")
  # One that ends within a byte.
  let within = limitTo(60)
  within.allowed(Search, "2001:db8:1:20::1")
  within.rejected(Search, "2001:db8:1:2f::1", 1.minutes)
  within.allowed(Search, "2001:db8:1:30::1")
  # Single addresses, and half of all of them.
  let single = limitTo(128)
  single.allowed(Search, "2001:db8:1:2::1")
  single.allowed(Search, "2001:db8:1:2::2")
  single.rejected(Search, "2001:db8:1:2::2", 1.minutes)
  let half = limitTo(1)
  half.allowed(Search, "2001:db8::1")
  half.rejected(Search, "7fff::", 1.minutes)
  half.allowed(Search, "8000::")

proc testUnknown() =
  let limiter = newRateLimiter(
    RateLimitOptions(default: some(policy(2, 1.minutes)), clock: newClock().read)
  )
  limiter.allowed(Search, "", 2)
  limiter.rejected(Search, "", 30.seconds)
  limiter.allowed(Other, "")
  # Clients that are known are none of them.
  limiter.allowed(Search, Someone, 2)

proc testBound() =
  for maxBuckets in [1, 5, 16, 100, 0]:
    let
      limiter = newRateLimiter(
        RateLimitOptions(
          policies: @{Login: once().get},
          default: once(),
          maxBuckets: maxBuckets,
          clock: newClock().read,
        )
      )
      bound = if maxBuckets == 0: 10_000 else: maxBuckets
      clients = bound + 500

    proc use(index: int): (string, string) =
      let path = if index mod 3 == 0: Login else: Search
      (path, "10.0." & $(index div 256) & "." & $(index mod 256))

    for index in 0 ..< clients:
      let (path, address) = use(index)
      limiter.allowed(path, address)
      doAssert limiter.len <= bound
    doAssert limiter.len == bound
    # Those that were used last are left, of any method.
    for index in 500 ..< clients:
      let (path, address) = use(index)
      limiter.rejected(path, address, 1.minutes)
    limiter.allowed(Login, "10.0.0.0")
    doAssert limiter.len == bound

proc testOldest() =
  let limiter = newRateLimiter(
    RateLimitOptions(default: once(), maxBuckets: 2, clock: newClock().read)
  )
  limiter.allowed(Search, Someone)
  limiter.allowed(Search, Neighbor)
  # Using the first one again, even in vain, makes the second the oldest.
  limiter.rejected(Search, Someone, 1.minutes)
  limiter.allowed(Search, "192.0.2.3")
  limiter.rejected(Search, Someone, 1.minutes)
  # Which was replaced, so that its client has a full one.
  limiter.allowed(Search, Neighbor)

proc testRefused() =
  template refused(reason: string, given: RateLimitOptions) =
    try:
      discard newRateLimit(given)
      doAssert false, "it should be refused: " & reason
    except AssertionDefect as error:
      doAssert reason in error.msg, error.msg

  for requests in [0, -1]:
    refused(
      "requests must be positive",
      RateLimitOptions(default: some(policy(requests, 1.seconds))),
    )
  for window in [ZeroDuration, nanoseconds(-1), InfiniteDuration]:
    refused(
      "window must be positive and finite",
      RateLimitOptions(policies: @{Login: policy(1, window)}),
    )
  refused(
    "a nanosecond for each request",
    RateLimitOptions(default: some(policy(3, 2.nanoseconds))),
  )
  for path in ["", "Login", "//Login", "/example.auth.Auth/", "/a/b/c", "a/b/c"]:
    refused(
      "must be /<service>/<method>", RateLimitOptions(policies: @{path: once().get})
    )
  refused(
    "two policies", RateLimitOptions(policies: @{Login: once().get, Login: once().get})
  )
  for bits in [-1, 129]:
    refused("between 1 and 128", RateLimitOptions(ipv6Prefix: bits))
  refused("maxBuckets must not be negative", RateLimitOptions(maxBuckets: -1))

proc testHash() =
  ## The values of the reference implementation, whose secret and data count up from zero.
  const expected = {
    0: 0x726fdb47dd0e0e31'u64,
    1: 0x74f839c593dc67fd'u64,
    7: 0xab0200f58b01d137'u64,
    8: 0x93f5f5799a932462'u64,
    15: 0xa129ca6149be45e5'u64,
  }
  for (length, value) in expected:
    var data: string
    for index in 0 ..< length:
      data.add char(index)
    let hashed = [0x0706050403020100'u64, 0x0f0e0d0c0b0a0908'u64].sipHash(data)
    doAssert hashed == value, $length & ": " & hashed.toHex

proc testServer() {.async.} =
  let
    Greet = newMethod("/test.v1.Test/Greet", Unary)
    List = newMethod("/test.v1.Test/List", ServerStreaming)
    Free = newMethod("/test.v1.Test/Free", Unary)
    certificate = newDevelopmentCertificate()
    server = newServer(
      ServerOptions(address: "127.0.0.1", developmentCertificate: certificate)
    )
    # Its time does not pass, so that the delays are exact.
    byAddress = newRateLimiter(
      RateLimitOptions(
        policies: @{Greet.path: policy(2, 1.hours)}, clock: newClock().read
      )
    )
    byUser = newRateLimiter(
      RateLimitOptions(
        policies: @{List.path: policy(1, 90.seconds)},
        key: proc(call: ServerCall): string =
          for (key, value) in call.metadata:
            if key == "user":
              return $value
          raise newException(ValueError, "nobody"),
        clock: newClock().read,
      )
    )
    handled = new int
    errors = new seq[string]
  server.onError = proc(call: Call, error: ref CatchableError) =
    errors[].add error.msg
  server.addInterceptor do(call: ServerCall) {.async.}:
    await byAddress.intercept(call)
  server.addInterceptor do(call: ServerCall) {.async.}:
    await byUser.intercept(call)
  for rpcMethod in [Greet, Free]:
    server.handle(rpcMethod) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
      inc handled[]
      return call.request
  server.handle(List) do(call: ServerCall) {.async.}:
    inc handled[]
    doAssert await call.send(call.request)

  await server.start()
  let
    client = newClient()
    channel = await client.connect(
      "https://127.0.0.1:" & $server.port,
      ChannelOptions(rootCertificates: certificate.pem, onlyRootCertificates: true),
    )

  template failure(body: untyped): Status =
    var status: Status
    try:
      discard body
      doAssert false, "it should fail"
    except RpcError as error:
      status = error.status
    status

  for _ in 1 .. 2:
    discard await channel.unary(Greet, @[1'u8])
  let limited = failure(await channel.unary(Greet, @[]))
  doAssert limited.code == ResourceExhausted
  doAssert limited.message == "rate limit exceeded: 2 requests per 3600s"
  doAssert limited.retryDelay == some(30.minutes)
  doAssert handled[] == 2
  # It was the address of the client that they counted against.
  byAddress.rejected(Greet.path, "127.0.0.1", 30.minutes)
  byAddress.allowed(Greet.path, "127.0.0.2", 2)
  for _ in 1 .. 10:
    discard await channel.unary(Free, @[])

  proc list(metadata: Metadata): Future[seq[byte]] {.async.} =
    let call = channel.stream(List, @[1'u8], CallOptions(metadata: metadata))
    result = (await call.receive()).get
    doAssert (await call.receive()).isNone

  handled[] = 0
  for user in 1'u8 .. 2'u8:
    doAssert (await list(@[("user", @[user])])) == @[1'u8]
  let again = failure(await list(@[("user", @[1'u8])]))
  doAssert again.code == ResourceExhausted
  doAssert again.retryDelay == some(90.seconds)
  # The key is all that names the client: another address with it would have the same bucket.
  let limit = byUser.limitOf(List.path)
  doAssert byUser.len == 2
  doAssert failure((byUser.charge(limit, $(@[1'u8])); 0)).code == ResourceExhausted
  byUser.charge(limit, $(@[3'u8]))

  # What the key raises fails the call, and the client does not hear what it was.
  let nobody = failure(await list(@[]))
  doAssert nobody.code == Internal and "nobody" notin nobody.message
  doAssert errors[] == @["nobody"]
  doAssert handled[] == 2

  # Another server of this thread that has the limit counts together with the first.
  let other =
    newServer(ServerOptions(address: "127.0.0.1", developmentCertificate: certificate))
  other.addInterceptor do(call: ServerCall) {.async.}:
    await byUser.intercept(call)
  # As a server has it, with the time of the machine.
  other.addInterceptor newRateLimit(
    RateLimitOptions(policies: @{Free.path: policy(1, 1.hours)})
  )
  other.handle(List) do(call: ServerCall) {.async.}:
    doAssert await call.send(call.request)
  other.handle(Free) do(call: ServerCall) -> Future[seq[byte]] {.async.}:
    return call.request
  await other.start()
  let second = await client.connect(
    "https://127.0.0.1:" & $other.port,
    ChannelOptions(rootCertificates: certificate.pem, onlyRootCertificates: true),
  )
  for (user, allowed) in [(2'u8, false), (4'u8, true)]:
    let call = second.stream(List, @[1'u8], CallOptions(metadata: @[("user", @[user])]))
    if allowed:
      doAssert (await call.receive()) == some(@[1'u8])
    else:
      doAssert failure(await call.receive()).code == ResourceExhausted
  discard await second.unary(Free, @[])
  doAssert failure(await second.unary(Free, @[])).code == ResourceExhausted

  await second.close()
  await channel.close()
  await client.close()
  await other.stop()
  await server.stop()

testRefill()
testDelay()
testWhole()
testBackwards()
testStatus()
testPolicies()
testAddresses()
testPrefix()
testUnknown()
testBound()
testOldest()
testRefused()
testHash()
waitFor testServer()
echo "ok"
