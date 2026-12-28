## Serves a service that is imported from a proto, and calls it.

import std/tables
import chronos
import trevrpc

importProto("proto/notes.proto", roots = ["proto", "../../proto"])
importProto "google/protobuf/empty.proto"
importProto("proto/names.proto", roots = ["proto", "../../proto"])

proc newNotesServer(certificate: DevelopmentCertificate): Server =
  let notes = newTable[uint32, Note]()
  result =
    newServer(ServerOptions(address: "127.0.0.1", developmentCertificate: certificate))
  result.handle(NotesGet) do(call: ServerCall, request: GetRequest) -> Future[Note] {.
    async
  .}:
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
      doAssert await call.send(Note(id: note.get.id, text: note.get.text & "!"))

template expectError(expected: StatusCode, body: untyped) =
  try:
    discard body
    doAssert false, "it should fail as " & $expected
  except RpcError as error:
    doAssert error.status.code == expected, error.msg

proc main() {.async.} =
  let
    certificate = newDevelopmentCertificate()
    server = newNotesServer(certificate)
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

  # Names that the library has too.
  let names = NamesClient(channel: channel)
  expectError(Unimplemented, await names.channelMethod(names_pb.Priority()))
  let ended = names.`proc`()
  ended.cancel()

  expectError(NotFound, await notes.get(GetRequest(id: 1)))
  let adding = notes.add()
  for id in 1'u32 .. 3'u32:
    doAssert await adding.send(Note(id: id, text: "note " & $id))
  adding.finish()
  doAssert (await adding.receive()) == some(Added(ids: @[1'u32, 2, 3]))
  doAssert (await adding.receive()).isNone

  let got: Note = (await notes.get(GetRequest(id: 2))).message
  doAssert got == Note(id: 2, text: "note 2")
  let listing = notes.list(Empty())
  for id in 1'u32 .. 3'u32:
    doAssert (await listing.receive()).get.id == id
  doAssert (await listing.receive()).isNone

  let syncing = notes.sync()
  doAssert await syncing.send(Note(id: 9, text: "hi"))
  doAssert (await syncing.receive()) == some(Note(id: 9, text: "hi!"))
  syncing.finish()
  doAssert (await syncing.receive()).isNone

  # Bytes that are no message are the client's fault.
  expectError(InvalidArgument, await channel.unary(NotesGet.raw, @[0xff'u8]))

  await client.close()
  await server.stop()
  echo "ok"

waitFor main()
