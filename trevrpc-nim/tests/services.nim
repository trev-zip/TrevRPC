## Serves a service that is imported from a proto, and calls it. With `generated`, its modules are those
## that the plugins of protoc wrote.

import std/tables
import chronos
import trevrpc
import ./others

when defined(generated):
  import protobuf_nim/google/protobuf/empty_pb
  import names_pb, names_trevrpc, notes_pb, notes_trevrpc
else:
  importProto("proto/notes.proto", roots = ["proto", "../../proto"])
  importProto "google/protobuf/empty.proto"
  importProto("proto/names.proto", roots = ["proto", "../../proto"])

const fields = Fields(
  encode: @[1'u8],
  encoded: @[2'u8],
  decode: @[3'u8],
  decoded: @[4'u8],
  protoName: "name",
  encodeMessage: @[5'u8],
  decodeMessage: @[6'u8],
)

proc newNotesServer(
    certificate: DevelopmentCertificate, unwatched: Future[void]
): Server =
  let notes = newTable[uint32, Note]()
  result =
    newServer(ServerOptions(address: "127.0.0.1", developmentCertificate: certificate))
  result.handle(NotesGet) do(call: ServerCall, request: GetRequest) -> Future[Note] {.
    async
  .}:
    # What the schema says, unless the client says otherwise.
    doAssert call.info.priority ==
      some(trevrpc.Priority(urgency: uint8(call.metadata.len + 1), incremental: true))
    if request.id notin notes:
      raise newRpcError(NotFound, "no such note")
    return notes[request.id]
  result.handle(NotesAdd) do(call: RequestStream[Note]) -> Future[Added] {.async.}:
    var added: Added
    while (let note = await call.receive(); note.isSome):
      notes[note.get.id] = note.get
      added.ids.add note.get.id
    return added
  result.handle(NotesList) do(call: ResponseStream[Note], request: Empty) {.async.}:
    for id in 1'u32 .. uint32(notes.len):
      doAssert await call.send(notes[id])
  result.handle(NotesSync) do(call: MessageStream[Note, Note]) {.async.}:
    while (let note = await call.receive(); note.isSome):
      var answer = Note(id: note.get.id, text: note.get.text & "!")
      # `trevrpc` has all that a map takes.
      for tag, count in note.get.tags:
        answer.tags[tag] = count + 1
      doAssert await call.send(answer)

  result.handle(NamesRepeat) do(call: ServerCall, request: Fields) -> Future[Fields] {.
    async
  .}:
    return request
  result.handle(NamesRepeatAll) do(call: MessageStream[Fields, Fields]) {.async.}:
    while (let request = await call.receive(); request.isSome):
      doAssert await call.send(request.get)
  result.handle(NamesCollect) do(call: RequestStream[Fields]) -> Future[Fields] {.
    async
  .}:
    while (let request = await call.receive(); request.isSome):
      result = request.get
  result.handle(ChatLineMethod) do(
    call: ServerCall, request: ChatLine
  ) -> Future[ChatRoom] {.async.}:
    return ChatRoom(topic: ChatRoomTopic(kind: ChatRoomTopicKind.name, name: "nim"))
  result.serveOthers()
  # Sends what is no message, then one, and has more to come.
  result.handle(NamesWatch.raw) do(call: ServerCall) {.async.}:
    doAssert await call.send(@[0xff'u8])
    doAssert await call.send(newSeq[byte]())
    try:
      await sleepAsync(1.hours)
    finally:
      unwatched.complete()

template expectError(expected: StatusCode, body: untyped) =
  try:
    discard body
    doAssert false, "it should fail as " & $expected
  except RpcError as error:
    doAssert error.status.code == expected, error.msg

proc main() {.async.} =
  let
    certificate = newDevelopmentCertificate()
    unwatched = newFuture[void]("unwatched")
    server = newNotesServer(certificate, unwatched)
    client = newClient()
  await server.start()
  let
    channel = await client.connect(
      "https://127.0.0.1:" & $server.port,
      ChannelOptions(rootCertificates: certificate.pem, onlyRootCertificates: true),
    )
    notes = NotesClient(channel: channel)

  # What the schema says about the methods.
  doAssert NotesGet.raw.kind == Unary
  doAssert NotesGet.raw.priority == some(
    trevrpc.Priority(urgency: 1, incremental: true)
  )
  doAssert NotesSync.raw.kind == BidirectionalStreaming
  # Which names them where the library takes paths.
  doAssert [NotesGet.path, NotesAdd.path, NotesList.path, NotesSync.path] == [
    "/notes.v1.Notes/Get", "/notes.v1.Notes/Add", "/notes.v1.Notes/List",
    "/notes.v1.Notes/Sync",
  ]

  # Names that the library has too.
  let names = NamesClient(channel: channel)
  expectError(Unimplemented, await names.channelMethod(names_pb.Priority()))
  let ended = names.`proc`()
  ended.cancel()
  doAssert (await names.repeat(fields)).message == fields
  let repeating = names.repeatAll()
  doAssert await repeating.send(fields)
  repeating.finish()
  doAssert (await repeating.receive()) == some(fields)
  doAssert (await repeating.receive()).isNone
  let collecting = names.collect()
  doAssert await collecting.send(fields)
  collecting.finish()
  doAssert (await collecting.receive()) == some(fields)

  let chat = ChatClientService(channel: channel)
  doAssert (await chat.line(ChatLine())).message.topic.name == "nim"
  doAssert ChatRoomTopicMethod.raw.kind == Unary
  doAssert ChatRoomMethod.raw.kind == Unary
  doAssert ServerCallMethod.raw.kind == Unary
  await channel.callOthers()

  # A response that is no message ends the call, on the server too.
  let watching = names.watch(fields)
  expectError(Internal, await watching.receive())
  await unwatched
  expectError(Internal, await watching.receive())

  expectError(NotFound, await notes.get(GetRequest(id: 1)))
  let adding = notes.add()
  for id in 1'u32 .. 3'u32:
    doAssert await adding.send(Note(id: id, text: "note " & $id))
  adding.finish()
  doAssert (await adding.receive()) == some(Added(ids: @[1'u32, 2, 3]))
  doAssert (await adding.receive()).isNone

  let got: Note = (await notes.get(GetRequest(id: 2))).message
  doAssert got == Note(id: 2, text: "note 2")
  let ranked = trevrpc.CallOptions(
    metadata: @[("rank", @[2'u8])],
    priority: some(trevrpc.Priority(urgency: 2, incremental: true)),
  )
  doAssert (await notes.get(GetRequest(id: 2), ranked)).message == got
  let listing = notes.list(Empty())
  for id in 1'u32 .. 3'u32:
    doAssert (await listing.receive()).get.id == id
  doAssert (await listing.receive()).isNone

  let syncing = notes.sync()
  # There are none, which it knows once a message arrives.
  let headers = syncing.raw.receiveHeaders()
  doAssert await syncing.send(
    Note(id: 9, text: "hi", tags: {"a": 1'u32, "b": 2}.toProtoMap)
  )
  doAssert (await headers).len == 0
  let synced = await syncing.receive()
  doAssert synced ==
    some(Note(id: 9, text: "hi!", tags: {"a": 2'u32, "b": 3}.toProtoMap))
  doAssert synced.get.tags["b"] == 3 and "c" notin synced.get.tags
  # Nor once that was received, though the call goes on.
  doAssert (await syncing.raw.receiveHeaders()).len == 0
  syncing.finish()
  doAssert (await syncing.receive()).isNone

  # Bytes that are no message are the client's fault.
  expectError(InvalidArgument, await channel.unary(NotesGet.raw, @[0xff'u8]))

  # Another channel can resume the session of this one, and it says what it carried.
  let
    resumed = await client.connect(
      "https://127.0.0.1:" & $server.port,
      ChannelOptions(
        rootCertificates: certificate.pem,
        onlyRootCertificates: true,
        transport: Quic,
        session: await channel.session(),
      ),
    )
    again = NotesClient(channel: resumed)
  doAssert (await again.get(GetRequest(id: 2))).message == got
  doAssert resumed.wire.bytesSent > 0 and resumed.wire.bytesReceived > 0
  await resumed.close()
  expectError(Cancelled, await resumed.session())

  await client.close()
  await server.stop()
  echo "ok"

waitFor main()
