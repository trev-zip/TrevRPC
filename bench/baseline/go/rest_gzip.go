package main

import (
	"bytes"
	"compress/gzip"
	"net/http"
	"strings"
	"sync"
)

// gzip on the REST transports, as Content-Encoding in each direction. No
// HTTP client compresses request bodies by itself, so the client gzips each
// one (gzipBody), and net/http's Transport asks for gzip responses and
// decompresses them. net/http's server compresses nothing, and the standard
// library has no middleware that does, so gzipContent is the small one a Go
// service writes. Both use Go's default gzip level (6), as grpc-go's and
// connect-go's gzip do.

// gzipWriters keeps gzip writers for reuse, as grpc-go's and connect-go's gzip
// do: a new writer allocates about 800 KiB.
var gzipWriters = sync.Pool{New: func() any { return gzip.NewWriter(nil) }}

// gzipReaders keeps gzip readers for reuse; a nil entry is made on first use,
// since gzip.NewReader needs a stream to read the header from.
var gzipReaders sync.Pool

// gzipBody returns body gzipped.
func gzipBody(body []byte) []byte {
	var out bytes.Buffer
	writer := gzipWriters.Get().(*gzip.Writer)
	writer.Reset(&out)
	_, _ = writer.Write(body)
	_ = writer.Close()
	gzipWriters.Put(writer)
	return out.Bytes()
}

// gzipContent wraps next with gzip: it decompresses a request whose
// Content-Encoding is gzip, refuses any other encoding, and compresses the
// response when the request's Accept-Encoding takes gzip, flushing the
// compressed stream whenever next flushes.
func gzipContent(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch encoding := strings.ToLower(r.Header.Get("Content-Encoding")); encoding {
		case "", "identity":
		case "gzip":
			reader, err := newGzipReader(r)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			defer gzipReaders.Put(reader)
			r.Body = reader
			r.Header.Del("Content-Encoding")
			r.ContentLength = -1
		default:
			http.Error(w, "unsupported Content-Encoding "+encoding, http.StatusUnsupportedMediaType)
			return
		}
		header := w.Header()
		header.Add("Vary", "Accept-Encoding")
		if !acceptsGzip(r.Header.Values("Accept-Encoding")) {
			next.ServeHTTP(w, r)
			return
		}
		header.Set("Content-Encoding", "gzip")
		writer := gzipWriters.Get().(*gzip.Writer)
		writer.Reset(w)
		defer func() {
			_ = writer.Close()
			gzipWriters.Put(writer)
		}()
		next.ServeHTTP(&gzipResponseWriter{ResponseWriter: w, gzip: writer}, r)
	})
}

// newGzipReader returns a reader of r's gzipped body, reusing a pooled one.
func newGzipReader(r *http.Request) (*gzip.Reader, error) {
	if reader, ok := gzipReaders.Get().(*gzip.Reader); ok {
		if err := reader.Reset(r.Body); err != nil {
			gzipReaders.Put(reader)
			return nil, err
		}
		return reader, nil
	}
	return gzip.NewReader(r.Body)
}

// acceptsGzip reports whether Accept-Encoding header values take gzip: they
// name gzip, or *, without q=0. Coding names are case-insensitive.
func acceptsGzip(values []string) bool {
	for _, value := range values {
		for coding := range strings.SplitSeq(value, ",") {
			name, params, _ := strings.Cut(coding, ";")
			name = strings.ToLower(strings.TrimSpace(name))
			if name != "gzip" && name != "*" {
				continue
			}
			q, _ := strings.CutPrefix(strings.ReplaceAll(params, " ", ""), "q=")
			if strings.Trim(q, "0.") != "" || q == "" {
				return true
			}
		}
	}
	return false
}

// gzipResponseWriter compresses what a handler writes.
type gzipResponseWriter struct {
	http.ResponseWriter
	gzip *gzip.Writer
}

func (w *gzipResponseWriter) Write(p []byte) (int, error) {
	return w.gzip.Write(p)
}

// FlushError writes out what the compressor holds and flushes the response,
// for http.ResponseController.
func (w *gzipResponseWriter) FlushError() error {
	if err := w.gzip.Flush(); err != nil {
		return err
	}
	return http.NewResponseController(w.ResponseWriter).Flush()
}

// Unwrap gives http.ResponseController the response's other controls.
func (w *gzipResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}
