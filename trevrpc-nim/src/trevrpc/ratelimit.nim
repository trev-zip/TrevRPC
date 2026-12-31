## An interceptor that limits calls with a token bucket for each method and client, as those of the
## Go, Rust and Erlang servers do.

import std/[hashes, locks, options, strutils, sysrand, tables]
import chronos
import ./details, ./handlers, ./options, ./siphash, ./status, ./threads

{.push raises: [], gcsafe.}

const
  defaultIpv6Prefix = 64
  defaultMaxBuckets = 10_000
  noBucket = -1 ## The index of no bucket.

type
  RatePolicy* = object
    ## A bucket of tokens, of which each call takes one: a client may make `requests` calls at once, and
    ## gets one back every `window / requests`.
    requests*: int
    window*: Duration
      ## In which an empty bucket fills up. A nanosecond or more for each request.

  RateLimitOptions* = object
    ## Zero, or empty, is the default of each, with which nothing is limited.
    policies*: seq[tuple[path: string, policy: RatePolicy]]
      ## Of the methods at these paths, such as `@{GreeterGreet.path: policy}`. Each method has buckets
      ## of its own, also if several have the same policy.
    default*: Option[RatePolicy]
      ## Of every other method, each with buckets of its own. They are unlimited without one.
    key*: proc(call: ServerCall): string {.gcsafe, raises: [CatchableError].}
      ## Names the client of a call, instead of its address: such as the user that an earlier
      ## interceptor found, or an API key. A bucket keeps it, so it must not be text of any length that
      ## clients choose. What it raises fails the call, as in a handler.
    ipv6Prefix*: int
      ## How many bits of an IPv6 address name a client, 64 by default. A client often has all of the
      ## addresses that begin with those, so that limiting each would not limit it. IPv4 addresses
      ## count whole, also as IPv6 ones (`::ffff:192.0.2.1`).
    maxBuckets*: int
      ## How many buckets to keep, 10,000 by default. One more replaces the least recently used one,
      ## whose client then has a full one again.
    clock*: proc(): Moment {.gcsafe, raises: [].}
      ## Tells the time instead of `Moment.now`, for tests.

  RateLimit* = proc(call: ServerCall): Future[void].Raising([CatchableError]) {.
    gcsafe, raises: []
  .} ## An interceptor, for `addInterceptor`.

  Limit = ref object ## The policy of one method, in nanoseconds.
    rpcMethod: uint64 ## The method's number, which begins the keys of its buckets.
    interval: uint64 ## What a token takes to come back.
    burst: uint64 ## What a whole bucket does.
    message: string

  Key = object ## Whose bucket it is: the number of the method, and the client.
    text: string
    hash: Hash

  Bucket = object
    key: Key
    fullAt: uint64
      ## When it is full again, which is `interval` later for every token that it lacks.
    newer, older: int ## The buckets that were used after and before it.

  Buckets = object
    ## Those of a rate limit, which the threads of a server have in common. A thread that uses anything
    ## but the first three holds the lock.
    maxBuckets: int
    epoch: Moment ## What the times of the buckets count from.
    secret: SipKey
    lock: Lock
    policies: string ## What limits them, which is the same on every thread.
    numbers: Table[string, uint64]
      ## Those of the methods by path. One under the default joins with its first call. Interceptors only
      ## see methods that the server has, so clients cannot make this grow.
    buckets: seq[Bucket]
    indexes: Table[Key, int]
    newest, oldest: int

  OwnBuckets = object ## Those of a limiter that shares them with no other thread.
    buckets: ptr Buckets

  RateLimiter* = ref object ## Private, as are its procs: what a `RateLimit` does.
    options: RateLimitOptions
    limits: Table[string, Limit]
      ## Of the methods that this thread had calls of, by path.
    buckets: ptr Buckets
    own: OwnBuckets

proc freeBuckets(buckets: pointer) {.nimcall.} =
  let buckets = cast[ptr Buckets](buckets)
  deinitLock(buckets.lock)
  reset(buckets[])
  deallocShared(buckets)

proc `=copy`(target: var OwnBuckets, source: OwnBuckets) {.error.}
proc `=destroy`(own: OwnBuckets) =
  if not own.buckets.isNil:
    freeBuckets(own.buckets)

func hash(key: Key): Hash =
  key.hash

func isMethodPath(path: string): bool =
  let parts = path.split('/')
  parts.len == 3 and parts[0].len == 0 and parts[1].len > 0 and parts[2].len > 0

func inUnits(window: Duration): string =
  ## As the Rust server writes it, such as `60s` or `1.5ms`.
  const units =
    [("s", 1_000_000_000'i64, 9), ("ms", 1_000_000, 6), ("µs", 1000, 3), ("ns", 1, 0)]
  for (name, size, digits) in units:
    let nanos = window.nanoseconds
    if nanos >= size:
      result = $(nanos div size)
      if nanos mod size > 0:
        result.add '.'
        result.add align($(nanos mod size), digits, '0').strip(
          leading = false, chars = {'0'}
        )
      result.add name
      return

proc newLimit(policy: RatePolicy, rpcMethod: uint64): Limit =
  doAssert policy.requests > 0, "rate limit: requests must be positive"
  doAssert policy.window > ZeroDuration and not policy.window.isInfinite,
    "rate limit: window must be positive and finite"
  let interval = uint64(policy.window.nanoseconds) div uint64(policy.requests)
  doAssert interval > 0,
    "rate limit: window must be at least a nanosecond for each request"
  Limit(
    rpcMethod: rpcMethod,
    interval: interval,
    burst: interval * uint64(policy.requests),
    message:
      "rate limit exceeded: " & $policy.requests & " requests per " &
      policy.window.inUnits,
  )

func text(policy: RatePolicy): string =
  $policy.requests & "/" & $policy.window.nanoseconds

proc newBuckets(options: RateLimitOptions, policies: string): ptr Buckets =
  result = createShared(Buckets)
  result.maxBuckets = options.maxBuckets
  result.epoch = options.clock()
  var random: array[sizeof(SipKey), byte]
  doAssert urandom(random), "rate limit: the system has no random numbers"
  result.secret = cast[SipKey](random)
  initLock(result.lock)
  result.policies = policies
  result.newest = noBucket
  result.oldest = noBucket

proc numberOf(buckets: ptr Buckets, path: string): uint64 =
  ## The number of a method, which every thread has for it.
  withLock buckets.lock:
    result = buckets.numbers.mgetOrPut(path, uint64(buckets.numbers.len))

proc newRateLimiter*(options: RateLimitOptions): RateLimiter =
  var options = options
  if options.ipv6Prefix == 0:
    options.ipv6Prefix = defaultIpv6Prefix
  if options.maxBuckets == 0:
    options.maxBuckets = defaultMaxBuckets
  if options.clock.isNil:
    options.clock = proc(): Moment =
      Moment.now()
  doAssert options.ipv6Prefix in 1 .. 128,
    "rate limit: ipv6Prefix must be between 1 and 128"
  doAssert options.maxBuckets > 0, "rate limit: maxBuckets must not be negative"
  var policies = $options.maxBuckets
  if options.default.isSome:
    # Checked now instead of with the first call.
    discard newLimit(options.default.get, 0)
    policies.add " " & options.default.get.text
  var limited: Table[string, RatePolicy]
  for (path, policy) in options.policies:
    doAssert path.isMethodPath,
      "rate limit: the policy's method " & path & " must be /<service>/<method>"
    doAssert not limited.hasKeyOrPut(path, policy),
      "rate limit: two policies for " & path
    policies.add " " & path & " " & policy.text

  result = RateLimiter(options: options)
  let shared = sharedBySetUps(
    proc(): pointer =
      newBuckets(options, policies),
    freeBuckets,
  )
  if shared.isNil:
    result.buckets = newBuckets(options, policies)
    result.own.buckets = result.buckets
  else:
    result.buckets = cast[ptr Buckets](shared)
    withLock result.buckets.lock:
      doAssert result.buckets.policies == policies,
        "rate limit: the policies must be the same on each thread of a server"
  for path, policy in limited:
    result.limits[path] = newLimit(policy, result.buckets.numberOf(path))

proc len*(limiter: RateLimiter): int =
  ## How many buckets there are.
  withLock limiter.buckets.lock:
    result = limiter.buckets.buckets.len

proc limitOf*(limiter: RateLimiter, path: string): Limit =
  ## The limit of a method, or nil if it has none.
  result = limiter.limits.getOrDefault(path)
  if result.isNil and limiter.options.default.isSome:
    result = newLimit(limiter.options.default.get, limiter.buckets.numberOf(path))
    limiter.limits[path] = result

func clientAt*(limiter: RateLimiter, peer: Option[TransportAddress]): string =
  ## The client at an address: the bytes of an IPv4 one, or the first bits of an IPv6 one. Those whose
  ## address is not known are one.
  const mapped = [0'u8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff]
  if peer.isNone:
    return
  case peer.get.family
  of AddressFamily.IPv4:
    for value in peer.get.address_v4:
      result.add char(value)
  of AddressFamily.IPv6:
    let address = peer.get.address_v6
    if address[0 ..< mapped.len] == mapped:
      for value in address[mapped.len .. ^1]:
        result.add char(value)
      return
    for index, value in address:
      let bits = clamp(limiter.options.ipv6Prefix - 8 * index, 0, 8)
      result.add char(value and uint8(0xff00 shr bits and 0xff))
  else:
    discard

# The buckets are linked in the order in which they were used, so that the oldest is at hand.

proc unlink(buckets: var Buckets, index: int) =
  let
    newer = buckets.buckets[index].newer
    older = buckets.buckets[index].older
  if newer == noBucket:
    buckets.newest = older
  else:
    buckets.buckets[newer].older = older
  if older == noBucket:
    buckets.oldest = newer
  else:
    buckets.buckets[older].newer = newer

proc link(buckets: var Buckets, index: int) =
  ## Makes a bucket the newest one.
  buckets.buckets[index].newer = noBucket
  buckets.buckets[index].older = buckets.newest
  if buckets.newest == noBucket:
    buckets.oldest = index
  else:
    buckets.buckets[buckets.newest].newer = index
  buckets.newest = index

proc add(buckets: var Buckets, key: Key, now: uint64): int =
  ## Makes a full bucket, instead of the oldest one if there are too many.
  let bucket = Bucket(key: key, fullAt: now)
  if buckets.buckets.len < buckets.maxBuckets:
    result = buckets.buckets.len
    buckets.buckets.add bucket
  else:
    result = buckets.oldest
    buckets.unlink(result)
    buckets.indexes.del(buckets.buckets[result].key)
    buckets.buckets[result] = bucket
  buckets.indexes[key] = result

proc take(buckets: var Buckets, limit: Limit, key: Key, now: uint64): uint64 =
  ## Takes a token out of a bucket, or returns in how many nanoseconds there is one.
  var index = buckets.indexes.getOrDefault(key, noBucket)
  if index == noBucket:
    index = buckets.add(key, now)
  else:
    buckets.unlink(index)
  buckets.link(index)

  # The generic cell rate algorithm: a call puts off when the bucket is full by an interval, which
  # must leave that no further away than a whole bucket takes. None of these sums overflows, as
  # `now` and `burst` are below 2^63.
  let
    missing = max(buckets.buckets[index].fullAt, now) - now
    room = limit.burst - limit.interval
  if missing > room:
    return missing - room
  buckets.buckets[index].fullAt = now + missing + limit.interval

proc wait(limiter: RateLimiter, limit: Limit, client: string): uint64 =
  ## Takes a token of the client, or returns in how many nanoseconds there is one.
  let
    buckets = limiter.buckets
    now = uint64((limiter.options.clock() - buckets.epoch).nanoseconds)
  var key = Key(text: newStringOfCap(sizeof(limit.rpcMethod) + client.len))
  for value in cast[array[sizeof(limit.rpcMethod), char]](limit.rpcMethod):
    key.text.add value
  key.text.add client
  key.hash = cast[Hash](buckets.secret.sipHash(key.text))
  withLock buckets.lock:
    result = buckets[].take(limit, key, now)

proc charge*(
    limiter: RateLimiter, limit: Limit, client: string
) {.raises: [CatchableError].} =
  ## Takes a token of the client for a call, or fails the call.
  const milli = 1_000_000'u64
  let wait = limiter.wait(limit, client)
  if wait > 0:
    # Rounded up to a millisecond, which is what JavaScript clients count in, so that nobody who waits
    # as long comes back too soon.
    let delay = min((wait + milli - 1) div milli * milli, uint64(int64.high))
    raise newRpcError(
      Status(
        code: ResourceExhausted,
        message: limit.message,
        details: @[newRetryInfo(nanoseconds(int64(delay)))],
      )
    )

proc intercept*(
    limiter: RateLimiter, call: ServerCall
) {.async: (raises: [CatchableError]).} =
  let limit = limiter.limitOf(call.rpcMethod.path)
  if not limit.isNil:
    limiter.charge(
      limit,
      if limiter.options.key.isNil:
        limiter.clientAt(call.info.peer)
      else:
        limiter.options.key(call),
    )

proc newRateLimit*(options: RateLimitOptions): RateLimit =
  ## An interceptor that fails the calls of clients that make too many, as `ResourceExhausted`, with
  ## the time until the next one may come, which `retryDelay` reads. Options that make no sense, such as
  ## a policy without requests, are an assertion that fails here.
  ##
  ## A client is its address by default, of which a load balancer has one for all of its clients
  ## unless `trustedUdpProxies` and `trustedTcpProxies` name it. Calls that came as early data may be
  ## replayed from any address, so limit these by another key.
  ##
  ## Somebody who has many addresses can push the bucket that they emptied out of `maxBuckets`, so
  ## that should be more than the clients that a server expects.
  ##
  ## The threads of a server that has some for its handlers count together, if its set-up proc makes the
  ## rate limit: with the same policies on each of them, in the same order if there are several. Otherwise
  ## a rate limit belongs to the thread that made it, as a server does. Servers of that thread can share
  ## one, and then count together. Those that different threads make count on their own.
  let limiter = newRateLimiter(options)
  return proc(
      call: ServerCall
  ): Future[void] {.async: (raises: [CatchableError], raw: true).} =
    limiter.intercept(call)
