## Serves the files of a directory, such as the page of the browser interop client, as the other
## servers do.

import std/[os, strutils, uri]
import chronos
import trevrpc

const
  PlainText = "text/plain; charset=utf-8"
  ContentTypes = {
    # A module script must arrive as JavaScript.
    ".html": "text/html; charset=utf-8",
    ".js": "text/javascript; charset=utf-8",
    ".mjs": "text/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".json": "application/json",
    ".wasm": "application/wasm",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".txt": PlainText,
  }

proc contentType(path: string): string =
  let extension = path.splitFile.ext.toLowerAscii
  for (known, content) in ContentTypes:
    if known == extension:
      return content
  "application/octet-stream"

proc filePath(root, path: string): string =
  ## The file that a request path names in `root`, or an empty one if it leaves that.
  let parts = path.decodeUrl(decodePlus = false).split('/')
  result = root
  for part in parts:
    if part == ".." or '\0' in part or '\\' in part:
      return ""
    if part.len > 0:
      result = result / part
  if dirExists(result):
    result = result / "index.html"

proc serveFile(root: string, request: HttpRequest): HttpResponse {.raises: [IOError].} =
  if request.httpMethod notin ["GET", "HEAD"]:
    return newHttpResponse(
      "method not allowed\n",
      405,
      @[("allow", "GET, HEAD"), ("content-type", PlainText)],
    )
  let path = root.filePath(request.path)
  if path.len == 0 or not fileExists(path):
    return newHttpResponse("not found\n", 404, @[("content-type", PlainText)])
  newHttpResponse(readFile(path), headers = @[("content-type", path.contentType)])

proc serveFiles*(handlers: Handlers, root: string) =
  ## Answers the HTTP requests that are no calls with the files in `root`.
  handlers.handleHttp do(request: HttpRequest) -> Future[HttpResponse] {.async.}:
    return root.serveFile(request)
