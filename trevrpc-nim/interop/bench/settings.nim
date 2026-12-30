## The settings of a cell of the load benchmarks, from the command line of `bench` in
## bench/README.md.

import std/[math, options, strutils, tables]
import trevrpc
import ../flags

type
  Scenario* {.pure.} = enum
    Unary = "unary"
    ServerStream = "server-stream"
    ClientStream = "client-stream"
    Bidi = "bidi"
    UnreliableServerStream = "unreliable-server-stream"
    UnreliableClientStream = "unreliable-client-stream"
    Paced = "paced"
    UnreliablePaced = "unreliable-paced"
    PacedBulk = "paced-bulk"
    PacedBackground = "paced-background"
    BurstStream = "burst-stream"
    ValidationUnary = "validation-unary"
    ValidationClientStream = "validation-client-stream"
    Live = "live"
    LiveDroppable = "live-droppable"
    LiveVideo = "live-video"
    LiveVideoLayers = "live-video-layers"
    LiveVideoUrgent = "live-video-urgent"
    FirstCall = "first-call"
    FirstCallResumed = "first-call-resumed"
    FirstCallEarly = "first-call-early"

  PayloadKind* {.pure.} = enum
    Repeat = "repeat"
    Records = "records"
    Structured = "structured"

  Compression* {.pure.} = enum
    None = "none"
    Dictionary = "dictionary"
    Stream = "stream"
    StreamZstd = "stream-zstd" ## Stream compression without field compression.
    StreamDictionary = "stream-dictionary"

  Validation* {.pure.} = enum ## The rules of the requests of the validation scenarios.
    None = "none"
    Standard = "standard"
    Cel = "cel"

  Switch {.pure.} = enum
    Off = "off"
    On = "on"

  MetadataScope* {.pure.} = enum
    Call = "call"
    Connection = "connection"

  Settings* = object
    tcpAddress*: tuple[host: string, port: uint16]
    address*, rootCertificates*, serverName*, dictionary*: string
    transport*: Transport ## `Quic` or `Qmux`.
    scenario*: Scenario
    size*, concurrency*, connections*, messages*, metadataSize*: int
    duration*, warmup*, pause*, rate*: float ## In seconds, and per second.
    metadataScope*: MetadataScope
    payload*: PayloadKind
    compression*: Compression
    validation*: Validation
    clientValidation*: bool ## Whether the client checks the requests too.
    slowUs*, timelineMs*: int ## 0 for none.
    minQuicConnections*, maxQuicConnections*: int ## 0 for the default.

const
  pacedScenarios* = {
    Scenario.Paced, Scenario.UnreliablePaced, Scenario.PacedBulk,
    Scenario.PacedBackground,
  }
  bulkScenarios* = {Scenario.PacedBulk, Scenario.PacedBackground}
    ## Those with a bulk call on every channel next to the paced workers.
  videoScenarios* =
    {Scenario.LiveVideo, Scenario.LiveVideoLayers, Scenario.LiveVideoUrgent}
    ## Those whose frames are in groups of pictures and count once they can be decoded.
  liveScenarios* = {Scenario.Live, Scenario.LiveDroppable} + videoScenarios
  validationScenarios* = {Scenario.ValidationUnary, Scenario.ValidationClientStream}
  firstCallScenarios* =
    {Scenario.FirstCall, Scenario.FirstCallResumed, Scenario.FirstCallEarly}
  structuredScenarios =
    {Scenario.Unary, Scenario.ServerStream, Scenario.ClientStream, Scenario.Bidi}
  compressedScenarios = {Scenario.Unary, Scenario.ClientStream, Scenario.Bidi}
  streamCompressions* =
    {Compression.Stream, Compression.StreamZstd, Compression.StreamDictionary}
  dictionaryCompressions = {Compression.Dictionary, Compression.StreamDictionary}

  keyframeScale* = 4 ## How many times as large as a delta frame a keyframe is.
  maxFrameSize* = 4 shl 20 ## Of a frame of the live scenarios.
  minFrameRate* = 0.001
  maxFrameRate* = 1e6
  maxMetadataSize = 8 * 1024 ## The most that TrevRPC allows for a value.
  maxPause = 86400.0

  benchFlags* = [
    "addr", "tcp-addr", "ca", "server-name", "transport", "scenario", "size",
    "concurrency", "connections", "duration", "warmup", "messages", "rate", "pause",
    "metadata-size", "metadata-scope", "payload", "compression", "dictionary",
    "validation", "client-validation", "slow-us", "timeline-ms", "min-quic-connections",
    "max-quic-connections",
  ]

proc choice[T: enum](flags: Flags, name: string, default: T): T =
  if name notin flags:
    return default
  let value = flags.getOrDefault(name)
  var names: seq[string]
  for choice in T:
    if value == $choice:
      return choice
    names.add $choice
  refuse("--" & name & " must be one of " & names.join(", "))

proc whole(flags: Flags, name: string, default: int): int =
  if name notin flags:
    return default
  try:
    parseInt(flags.getOrDefault(name))
  except ValueError:
    refuse("--" & name & " takes a whole number")

proc number(flags: Flags, name: string, default: float): float =
  if name notin flags:
    return default
  try:
    result = parseFloat(flags.getOrDefault(name))
  except ValueError:
    refuse("--" & name & " takes a number")
  if result.classify in {fcNan, fcInf, fcNegInf}:
    refuse("--" & name & " takes a finite number")

proc check(settings: Settings) =
  ## Refuses settings that make no cell.
  let scenario = settings.scenario
  if scenario notin validationScenarios and
      (settings.validation != Validation.None or settings.clientValidation):
    refuse("--validation and --client-validation run the validation scenarios only")
  if settings.compression != Compression.None and scenario notin compressedScenarios:
    refuse("--compression " & $settings.compression & " does not run " & $scenario)
  if (settings.compression in dictionaryCompressions) != (settings.dictionary.len > 0):
    refuse("--compression " & $settings.compression & " and --dictionary go together")
  if (scenario in liveScenarios and settings.payload != PayloadKind.Repeat) or (
    scenario notin structuredScenarios and settings.payload == PayloadKind.Structured
  ):
    refuse("--payload " & $settings.payload & " does not run " & $scenario)
  if settings.size < 0:
    refuse("--size must not be negative")
  if scenario in firstCallScenarios:
    if settings.transport != Quic:
      refuse($scenario & " runs over --transport quic only")
    if settings.connections != 1:
      refuse("--connections must be 1 for " & $scenario)
  if scenario in liveScenarios:
    let largest =
      if scenario in videoScenarios:
        maxFrameSize div keyframeScale
      else:
        maxFrameSize
    if settings.size > largest:
      refuse("--size must be at most " & $largest & " for " & $scenario)
    if settings.rate < minFrameRate or settings.rate > maxFrameRate:
      refuse("--rate must be between 0.001 and 1000000 for " & $scenario)
  if settings.metadataSize notin 0 .. maxMetadataSize:
    refuse("--metadata-size must be between 0 and " & $maxMetadataSize)
  if settings.concurrency < 1:
    refuse("--concurrency must be at least 1")
  if settings.connections notin 1 .. settings.concurrency:
    refuse("--connections must be between 1 and --concurrency")
  if settings.messages notin 1 .. int(high(uint32)):
    refuse("--messages must be between 1 and 2^32-1")
  if settings.rate <= 0:
    refuse("--rate must be positive")
  if settings.pause < 0 or settings.pause > maxPause:
    refuse("--pause must be between 0 and 86400")
  if settings.duration <= 0:
    refuse("--duration must be positive")
  if settings.warmup < 0:
    refuse("--warmup must not be negative")
  if settings.slowUs < 0:
    refuse("--slow-us must not be negative")
  if settings.timelineMs < 0:
    refuse("--timeline-ms must not be negative")
  for (name, count) in {
    "min-quic-connections": settings.minQuicConnections,
    "max-quic-connections": settings.maxQuicConnections,
  }:
    if count < 0:
      refuse("--" & name & " must not be negative")

proc readSettings*(flags: Flags): Settings =
  result = Settings(
    address: flags.required("addr"),
    rootCertificates: flags.required("ca"),
    serverName: flags.getOrDefault("server-name", "localhost"),
    dictionary: flags.getOrDefault("dictionary"),
    size: flags.whole("size", 64),
    concurrency: flags.whole("concurrency", 1),
    connections: flags.whole("connections", 1),
    messages: flags.whole("messages", 100),
    metadataSize: flags.whole("metadata-size", 0),
    duration: flags.number("duration", 5),
    warmup: flags.number("warmup", 1),
    pause: flags.number("pause", 1),
    rate: flags.number("rate", 100),
    metadataScope: flags.choice("metadata-scope", MetadataScope.Call),
    payload: flags.choice("payload", PayloadKind.Repeat),
    compression: flags.choice("compression", Compression.None),
    slowUs: flags.whole("slow-us", 0),
    timelineMs: flags.whole("timeline-ms", 0),
    minQuicConnections: flags.whole("min-quic-connections", 0),
    maxQuicConnections: flags.whole("max-quic-connections", 0),
  )
  discard result.address.splitAddress("addr")
  result.tcpAddress =
    flags.getOrDefault("tcp-addr", result.address).splitAddress("tcp-addr")
  result.transport =
    case flags.required("transport")
    of "quic":
      Quic
    of "tcp":
      Qmux
    else:
      refuse("--transport must be quic or tcp")
  discard flags.required("scenario")
  result.scenario = flags.choice("scenario", Scenario.Unary)
  result.validation = flags.choice("validation", Validation.None)
  result.clientValidation = flags.choice("client-validation", Switch.Off) == Switch.On
  result.check()

proc videoGroup*(settings: Settings): int =
  ## The frames of a group of pictures of the video scenarios: a keyframe a second.
  max(int(round(settings.rate)), 1)

proc meanSize*(settings: Settings): float =
  ## The mean payload of a message, of which the video scenarios have larger ones.
  if settings.scenario in videoScenarios:
    let group = float(settings.videoGroup)
    float(settings.size) * (group - 1 + float(keyframeScale)) / group
  else:
    float(settings.size)
