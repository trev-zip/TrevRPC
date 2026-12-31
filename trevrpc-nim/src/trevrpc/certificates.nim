## The certificates of servers and of their clients, and self-signed ones for local development.

import ./ffi, ./status

{.push raises: [], gcsafe.}

type
  CertificateObj = object
    raw: ptr FfiDevelopmentCertificate

  DevelopmentCertificate* = ref CertificateObj
    ## Replaces itself before it expires. Browsers take it by its hash, and other clients as a root.

  NamedCertificate* = object
    ## A certificate of a server for the clients that ask for one name.
    name*: string
      ## A DNS name, or one such as `*.example.com` for all names with one label in place of the `*` that
      ## have no certificate of their own.
    certificate*, privateKey*: string
      ## The certificate and those that signed it, and its key, in PEM.

  ClientCertificates* = object
    ## Has a server ask its clients for a certificate, and refuse those with one that none of these
    ## authorities issued.
    authorities*: string
      ## Their certificates, in PEM. A server does not start without any.
    optional*: bool ## Whether to let in clients without a certificate, too.

proc `=copy`(target: var CertificateObj, source: CertificateObj) {.error.}
proc `=destroy`(certificate: CertificateObj) =
  trevrpc_development_certificate_free(certificate.raw)

proc view*(named: seq[NamedCertificate]): seq[FfiNamedCertificate] =
  ## Private. Points at `named`, which must outlive it.
  result = newSeqOfCap[FfiNamedCertificate](named.len)
  for index in 0 ..< named.len:
    result.add FfiNamedCertificate(
      server_name: named[index].name.view,
      certificate: named[index].certificate.view,
      private_key: named[index].privateKey.view,
    )

proc isFor*(certificate: openArray[byte], name: string): bool =
  ## Whether a certificate, in DER, is for a DNS name or an IP address, by its subject alternative names.
  ## This tells the clients of a server apart, whose `clientCertificates` it verified, and verifies nothing
  ## itself. One for `*.example.com` is for `a.example.com` too.
  trevrpc_certificate_is_for(certificate.view, name.view) != 0

proc newDevelopmentCertificate*(
    hosts: seq[string] = @[]
): DevelopmentCertificate {.raises: [RpcError].} =
  ## A certificate for DNS names and IP addresses, or for `localhost`, `127.0.0.1` and `::1`.
  let names = hosts.views
  let certificate = DevelopmentCertificate()
  if trevrpc_development_certificate_new(
    names.first, csize_t(names.len), addr certificate.raw
  ) != resOk:
    raise newRpcError(InvalidArgument, "no certificate for these hosts")
  certificate

proc raw*(certificate: DevelopmentCertificate): ptr FfiDevelopmentCertificate =
  ## Private.
  if certificate.isNil: nil else: certificate.raw

proc check(res: FfiResult) {.raises: [RpcError].} =
  if res != resOk:
    raise newRpcError(Internal, "the certificate could not be replaced")

proc pem*(certificate: DevelopmentCertificate): string {.raises: [RpcError].} =
  ## The current certificate and the next one, in PEM.
  var len: csize_t
  var pem = ""
  while true:
    let capacity = csize_t(pem.len)
    check trevrpc_development_certificate_pem(
      certificate.raw,
      if pem.len > 0:
        cast[ptr byte](addr pem[0])
      else:
        nil,
      capacity,
      addr len,
    )
    pem.setLen(int(len))
    if len <= capacity:
      return pem

proc hashes*(
    certificate: DevelopmentCertificate
): array[2, array[hashLen, byte]] {.raises: [RpcError].} =
  ## The SHA-256 hashes of the current certificate and the next one, for the
  ## `serverCertificateHashes` of browsers.
  check trevrpc_development_certificate_hashes(certificate.raw, addr result[0][0])
