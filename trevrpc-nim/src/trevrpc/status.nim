## How calls end.

{.push raises: [], gcsafe.}

type
  StatusCode* = enum
    ## Numbered as gRPC's.
    Ok = 0
    Cancelled = 1
    Unknown = 2
    InvalidArgument = 3
    DeadlineExceeded = 4
    NotFound = 5
    AlreadyExists = 6
    PermissionDenied = 7
    ResourceExhausted = 8
    FailedPrecondition = 9
    Aborted = 10
    OutOfRange = 11
    Unimplemented = 12
    Internal = 13
    Unavailable = 14
    DataLoss = 15
    Unauthenticated = 16

  Metadata* = seq[tuple[key: string, value: seq[byte]]]

  StatusDetail* = object
    typeName*: string ## The full protobuf name of the message.
    value*: seq[byte] ## The encoded message.

  Status* = object
    code*: StatusCode
    message*: string
    metadata*: Metadata ## The trailing metadata.
    details*: seq[StatusDetail]

  RpcError* = object of CatchableError ## A call or a connection that failed.
    status*: Status

func toStatusCode*(code: uint32): StatusCode =
  if code <= uint32(high(StatusCode).ord):
    StatusCode(code)
  else:
    Unknown

proc newRpcError*(status: Status): ref RpcError =
  (ref RpcError)(msg: $status.code & ": " & status.message, status: status)

proc newRpcError*(code: StatusCode, message: string): ref RpcError =
  newRpcError(Status(code: code, message: message))
