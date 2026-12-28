## Self-signed certificates for local development.

import ./ffi, ./status

{.push raises: [], gcsafe.}

type
  CertificateObj = object
    raw: ptr FfiDevelopmentCertificate

  DevelopmentCertificate* = ref CertificateObj
    ## Replaces itself before it expires. Browsers take it by its hash, and other clients as a root.

proc `=copy`(target: var CertificateObj, source: CertificateObj) {.error.}
proc `=destroy`(certificate: CertificateObj) =
  trevrpc_development_certificate_free(certificate.raw)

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
