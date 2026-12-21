package main

import (
	"bytes"
	"compress/gzip"
	"io"
	"sync"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"github.com/klauspost/compress/zstd"
	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
)

// The --compression modes of bench/README.md. Each compresses every message
// on its own, which is all gRPC and Connect offer; gzip and zstd run the unary,
// client-stream and bidi scenarios.
var (
	compressions        = []string{"none", "gzip", "zstd"}
	compressedScenarios = []string{"unary", "client-stream", "bidi"}
	// grpcCompressors are the gRPC compressors of the modes, by mode, which is
	// also their grpc-encoding.
	grpcCompressors = map[string]encoding.Compressor{gzipName: newGRPCGzip(), zstdName: grpcZstd{sharedZstd}}
	// registerMu serializes registerGRPCCompressors.
	registerMu sync.Mutex
)

// gzipName and zstdName are the grpc-encoding and Content-Encoding of gzip and
// zstd. zstd runs at klauspost's fastest level, the closest to the zstd level
// 1 TrevRPC compresses at; gzip keeps each library's default level.
const (
	gzipName = "gzip"
	zstdName = "zstd"
)

// registerGRPCCompressors registers the gRPC compressors of the modes with
// grpc-go, unless they are registered already. A grpc-go client advertises
// every registered compressor in grpc-accept-encoding, and servers such as
// tonic and grpcbox then compress their responses with one of them, so the
// client registers only its own mode's (and none without compression), and the
// server every mode's, to answer each request with its encoding. Registering is
// why the gzip compressor is grpcGzip rather than grpc-go's encoding/gzip,
// which registers itself in every process that imports it; and
// experimental.AcceptCompressors cannot narrow the header to identity, since
// with no names (or "identity" alone) it advertises every registered
// compressor too. A compressor that is registered already is left alone, so
// the in-process tests, whose server registered every one, do not write the
// registry while calls read it.
func registerGRPCCompressors(modes ...string) {
	registerMu.Lock()
	defer registerMu.Unlock()
	for _, mode := range modes {
		if c, ok := grpcCompressors[mode]; ok && encoding.GetCompressor(c.Name()) == nil {
			encoding.RegisterCompressor(c)
		}
	}
}

// grpcGzip is grpc-go's encoding/gzip compressor, at Go's default gzip level,
// with the same pools of writers and readers: a copy that registers only when
// registerGRPCCompressors asks for it.
type grpcGzip struct {
	writers sync.Pool
	readers sync.Pool
}

func newGRPCGzip() *grpcGzip {
	c := &grpcGzip{}
	c.writers.New = func() any { return &gzipWriter{Writer: gzip.NewWriter(io.Discard), pool: &c.writers} }
	return c
}

func (*grpcGzip) Name() string { return gzipName }

func (c *grpcGzip) Compress(w io.Writer) (io.WriteCloser, error) {
	z := c.writers.Get().(*gzipWriter)
	z.Reset(w)
	return z, nil
}

func (c *grpcGzip) Decompress(r io.Reader) (io.Reader, error) {
	z, ok := c.readers.Get().(*gzipReader)
	if !ok {
		reader, err := gzip.NewReader(r)
		if err != nil {
			return nil, err
		}
		return &gzipReader{Reader: reader, pool: &c.readers}, nil
	}
	if err := z.Reset(r); err != nil {
		c.readers.Put(z)
		return nil, err
	}
	return z, nil
}

// gzipWriter goes back to its pool when it is closed.
type gzipWriter struct {
	*gzip.Writer
	pool *sync.Pool
}

func (z *gzipWriter) Close() error {
	defer z.pool.Put(z)
	return z.Writer.Close()
}

// gzipReader goes back to its pool when it is closed, which grpc-go does once
// it has read the message.
type gzipReader struct {
	*gzip.Reader
	pool *sync.Pool
}

func (z *gzipReader) Close() error {
	defer z.pool.Put(z)
	return z.Reader.Close()
}

// sharedZstd compresses every zstd message of both baselines.
var sharedZstd = newZstdCodec()

// connectZstd is connect-go's zstd compressor.
var connectZstd connect.Compressor = connectZstdCompressor{sharedZstd}

// zstdCodec compresses each message on its own, as the libraries' gzip does.
// One encoder and one decoder serve every call: klauspost's EncodeAll and
// DecodeAll are safe for concurrent use, so there is no pool to refill and
// nothing waits on finalizers. The window is 512 KiB, more than any benchmark
// message, since klauspost's default of 8 MiB costs memory for every
// concurrent encode; and the decoder caps the memory a message may decompress
// to.
type zstdCodec struct {
	encoder *zstd.Encoder
	decoder *zstd.Decoder
}

func newZstdCodec() *zstdCodec {
	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithWindowSize(512<<10))
	if err != nil {
		panic(err)
	}
	decoder, err := zstd.NewReader(nil, zstd.WithDecoderMaxMemory(64<<20))
	if err != nil {
		panic(err)
	}
	return &zstdCodec{encoder: encoder, decoder: decoder}
}

func (c *zstdCodec) compress(w io.Writer) io.WriteCloser {
	return &zstdMessageWriter{encoder: c.encoder, out: w}
}

func (c *zstdCodec) decompress(r io.Reader) (*bytes.Reader, error) {
	compressed, err := io.ReadAll(r)
	if err != nil {
		return nil, err
	}
	message, err := c.decoder.DecodeAll(compressed, nil)
	if err != nil {
		return nil, err
	}
	return bytes.NewReader(message), nil
}

// zstdMessageWriter collects one message and compresses it on Close.
type zstdMessageWriter struct {
	encoder *zstd.Encoder
	out     io.Writer
	message bytes.Buffer
}

func (w *zstdMessageWriter) Write(p []byte) (int, error) { return w.message.Write(p) }

func (w *zstdMessageWriter) Close() error {
	_, err := w.out.Write(w.encoder.EncodeAll(w.message.Bytes(), nil))
	return err
}

// grpcZstd is gRPC's zstd compressor.
type grpcZstd struct{ codec *zstdCodec }

func (grpcZstd) Name() string { return zstdName }

func (c grpcZstd) Compress(w io.Writer) (io.WriteCloser, error) { return c.codec.compress(w), nil }

func (c grpcZstd) Decompress(r io.Reader) (io.Reader, error) { return c.codec.decompress(r) }

// connectZstdCompressor is connect-go's zstd compressor.
type connectZstdCompressor struct{ codec *zstdCodec }

func (connectZstdCompressor) Name() string { return zstdName }

func (c connectZstdCompressor) Compress(w io.Writer) (io.WriteCloser, error) {
	return c.codec.compress(w), nil
}

func (c connectZstdCompressor) Decompress(r io.Reader) (io.ReadCloser, error) {
	message, err := c.codec.decompress(r)
	if err != nil {
		return nil, err
	}
	return io.NopCloser(message), nil
}

// grpcCallOptions returns the call options that compress every request of a
// call in the compression mode, and registers the mode's compressor, the only
// one the client then accepts. The server answers with the request's encoding.
func grpcCallOptions(compression string) []grpc.CallOption {
	registerGRPCCompressors(compression)
	if _, ok := grpcCompressors[compression]; ok {
		return []grpc.CallOption{grpc.UseCompressor(compression)}
	}
	return nil
}

// connectClientOptions returns the connect-go transport options of the
// compression mode. The client registers only that encoding, so the handler
// compresses its responses with it; without compression it registers none,
// since connect-go otherwise gzips every response.
func connectClientOptions(compression string) []connecthttp.Option {
	switch compression {
	case "gzip":
		return []connecthttp.Option{connecthttp.WithSendGzip()}
	case "zstd":
		return []connecthttp.Option{
			connecthttp.WithCompressors(connectZstd),
			connecthttp.WithSendCompression(zstdName),
		}
	default:
		return []connecthttp.Option{connecthttp.WithCompressors()}
	}
}
