package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"

	"trev.zip/llc/trevrpc/bench/baseline/go/echopb"
)

// The REST transports of bench/baseline/README.md: the JSON API of
// echo_json.go over HTTP/2 on one connection, as gRPC and Connect run, and
// over HTTP/1.1 with a keep-alive pool, as many REST clients still talk.
const (
	restTransport   = "rest"
	restH1Transport = "rest-h1"
)

var (
	// restScenarios are the scenarios the REST transports run: a REST
	// service streams no requests, so there is no client-stream or bidi.
	restScenarios = []string{"unary", "server-stream", "first-call", "first-call-resumed"}
	// restCompressions are the --compression modes of the REST transports:
	// gzip as Content-Encoding, which every HTTP stack has (see rest_gzip.go).
	restCompressions = []string{"none", "gzip"}
)

// isREST reports whether transport is a REST transport.
func isREST(transport string) bool {
	return transport == restTransport || transport == restH1Transport
}

// errNoRequestStreams is the error of the request streams of a REST client,
// which parseBenchFlags keeps it from opening.
var errNoRequestStreams = errors.New("REST has no request streams")

// newREST returns a REST client of cfg.transport that has not connected: its
// first call connects. It is net/http's client with its defaults, except
// that:
//
//   - rest speaks HTTP/2 only, and waits for a free stream instead of opening
//     a second connection once the server's stream limit (250 in net/http) is
//     reached, as the Connect client does, so that every worker shares one
//     connection;
//   - rest-h1 speaks HTTP/1.1 only, with a pool of at most --concurrency
//     connections, all of which it keeps idle between calls instead of 2:
//     otherwise most calls would open a connection, and even with enough
//     idle ones a call that starts before net/http has put its worker's last
//     connection back in the pool would open one more;
//   - without gzip it does not ask for gzip responses, which net/http's
//     Transport otherwise does on every request.
func newREST(cfg benchConfig, tlsConfig *tls.Config) connection {
	counter := &wireCounter{}
	var protocols http.Protocols
	transport := &http.Transport{
		DialContext:        counter.dialNetwork,
		TLSClientConfig:    tlsConfig,
		Protocols:          &protocols,
		DisableCompression: cfg.compression != "gzip",
	}
	protoMajor := 2
	if cfg.transport == restTransport {
		protocols.SetHTTP2(true)
		transport.HTTP2 = &http.HTTP2Config{StrictMaxConcurrentRequests: true}
	} else {
		protocols.SetHTTP1(true)
		transport.MaxConnsPerHost = cfg.concurrency
		transport.MaxIdleConnsPerHost = cfg.concurrency
		protoMajor = 1
	}
	client := &restClient{
		client:     &http.Client{Transport: transport},
		base:       "https://" + cfg.addr,
		pad:        pad(cfg),
		gzip:       cfg.compression == "gzip",
		protoMajor: protoMajor,
	}
	return connection{client: client, wire: counter, close: transport.CloseIdleConnections}
}

// dialREST is newREST connected: one call establishes the connection the
// workers will share, or for rest-h1 the first of the pool's, whose others
// open during the warmup.
func dialREST(ctx context.Context, cfg benchConfig, tlsConfig *tls.Config) (connection, error) {
	conn := newREST(cfg, tlsConfig)
	if _, err := conn.client.Unary(ctx, &echopb.EchoRequest{}); err != nil {
		conn.close()
		return connection{}, fmt.Errorf("could not connect to %s: %w", cfg.addr, err)
	}
	return conn, nil
}

// restClient calls the JSON API with encoding/json on the generated message
// structs, whose json tags name the fields as the API does: they are plain Go
// structs to encoding/json, as a REST service's own types are.
type restClient struct {
	client *http.Client
	base   string
	pad    string // the bench-pad header's value, or empty without --metadata-size
	gzip   bool
	// protoMajor is the HTTP version every response must come over, so that a
	// cell never measures another one than its transport says.
	protoMajor int
}

// post sends req as JSON to path and returns the response, once its status
// says it succeeded.
func (c *restClient) post(ctx context.Context, path string, req *echopb.EchoRequest) (*http.Response, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, err
	}
	if c.gzip {
		body = gzipBody(body)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	request.Header.Set("Content-Type", "application/json")
	if c.gzip {
		request.Header.Set("Content-Encoding", "gzip")
	}
	if c.pad != "" {
		request.Header.Set(padKey, c.pad)
	}
	response, err := c.client.Do(request)
	if err != nil {
		return nil, err
	}
	switch {
	case response.ProtoMajor != c.protoMajor:
		err = fmt.Errorf("the response came over %s, not HTTP/%d", response.Proto, c.protoMajor)
	case response.StatusCode != http.StatusOK:
		text, _ := io.ReadAll(io.LimitReader(response.Body, 512))
		err = fmt.Errorf("%s answered %s: %q", path, response.Status, text)
	}
	if err != nil {
		_ = response.Body.Close()
		return nil, err
	}
	return response, nil
}

func (c *restClient) Unary(ctx context.Context, req *echopb.EchoRequest) (*echopb.EchoResponse, error) {
	response, err := c.post(ctx, jsonUnaryPath, req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = response.Body.Close() }()
	// Read to the end, so that an HTTP/1.1 connection goes back to the pool.
	body, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, err
	}
	var resp echopb.EchoResponse
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, err
	}
	return &resp, nil
}

func (c *restClient) ServerStream(ctx context.Context, req *echopb.EchoRequest) (responseStream, error) {
	response, err := c.post(ctx, jsonServerStreamPath, req) //nolint:bodyclose // the stream closes it
	if err != nil {
		return nil, err
	}
	return &restResponseStream{body: response.Body, decoder: json.NewDecoder(response.Body)}, nil
}

func (*restClient) ClientStream(context.Context) (requestStream, error) {
	return nil, errNoRequestStreams
}

func (*restClient) Bidi(context.Context) (bidiStream, error) {
	return nil, errNoRequestStreams
}

// restResponseStream reads a server stream's newline-delimited JSON, one
// response per line, as each arrives.
type restResponseStream struct {
	body    io.ReadCloser
	decoder *json.Decoder
}

// Recv returns the next response, or io.EOF once the body ended. At the end,
// or on an error, it closes the body, which over rest-h1 puts a fully read
// connection back in the pool.
func (s *restResponseStream) Recv() (*echopb.EchoResponse, error) {
	var resp echopb.EchoResponse
	err := s.decoder.Decode(&resp)
	if err == nil {
		return &resp, nil
	}
	_ = s.body.Close()
	return nil, err
}

// Close closes the body, which Recv has done already if it reached the end.
// Over rest-h1, closing a body that is not fully read closes its connection,
// freeing its place in the pool.
func (s *restResponseStream) Close() { _ = s.body.Close() }

// checkRESTFlags returns the error of a REST bench that asks for a scenario
// or a compression mode REST does not have.
func checkRESTFlags(cfg benchConfig) error {
	switch {
	case !slices.Contains(restScenarios, cfg.scenario):
		return fmt.Errorf("--transport %s does not run the %s scenario", cfg.transport, cfg.scenario)
	case !slices.Contains(restCompressions, cfg.compression):
		return fmt.Errorf("--transport %s does not have --compression %s", cfg.transport, cfg.compression)
	}
	return nil
}
