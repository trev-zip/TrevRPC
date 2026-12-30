## The wall clock, which the live scenarios of the load benchmarks share between the client and the
## server.

import std/times

proc wallMicros*(): int64 {.gcsafe, raises: [].} =
  ## Microseconds since the Unix epoch.
  let now = getTime()
  now.toUnix * 1_000_000 + now.nanosecond div 1000
