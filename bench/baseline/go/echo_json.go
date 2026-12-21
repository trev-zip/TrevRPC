package main

import (
	"encoding/json"
	"io"
	"net/http"
)

// The routes of the JSON API, which the browser benchmark's json lanes call
// with plain fetch and the rest and rest-h1 bench clients with net/http: the
// way most web apps and services get data from a server, with no RPC framework
// on either end.
const (
	jsonUnaryPath        = "/json/unary"
	jsonServerStreamPath = "/json/server-stream"
)

// jsonRequest and jsonResponse are EchoRequest and EchoResponse as the JSON
// API spells them, with only the fields the benchmark uses. The structured
// payload's records are an array of objects, decoded into Go structs as a
// REST service decodes its data; the other payloads leave it out.
type jsonRequest struct {
	Message string       `json:"message"`
	Count   uint32       `json:"count,omitempty"`
	Records []jsonRecord `json:"records,omitempty"`
}

type jsonResponse struct {
	Message string       `json:"message"`
	Index   uint32       `json:"index"`
	Records []jsonRecord `json:"records,omitempty"`
}

// jsonRecord is LogRecord as the JSON API spells it, with the keys of a line
// of the records payload.
type jsonRecord struct {
	TS        uint64 `json:"ts"`
	Service   string `json:"service"`
	Region    string `json:"region"`
	Method    string `json:"method"`
	Route     string `json:"route"`
	Status    uint32 `json:"status"`
	LatencyMS uint32 `json:"latency_ms"`
	Trace     string `json:"trace"`
	User      uint32 `json:"user"`
}

// mountJSON adds the JSON API to mux, written as a typical net/http service
// is: encoding/json in each direction, uncompressed. POST /json/unary echoes
// the request's message and records; POST /json/server-stream answers with count
// responses as newline-delimited JSON, flushing each line as it is written,
// as connect-go flushes each streamed message.
func mountJSON(mux *http.ServeMux) {
	mux.HandleFunc("POST "+jsonUnaryPath, func(w http.ResponseWriter, r *http.Request) {
		req, ok := decodeJSONRequest(w, r)
		if !ok {
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(jsonResponse{Message: req.Message, Records: req.Records})
	})
	mux.HandleFunc("POST "+jsonServerStreamPath, func(w http.ResponseWriter, r *http.Request) {
		req, ok := decodeJSONRequest(w, r)
		if !ok {
			return
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
		encoder := json.NewEncoder(w)
		flusher := http.NewResponseController(w)
		resp := jsonResponse{Message: req.Message, Records: req.Records}
		for i := range req.Count {
			resp.Index = i
			if encoder.Encode(resp) != nil || flusher.Flush() != nil {
				return
			}
		}
	})
}

// newRESTHandler returns the JSON API of the rest and rest-h1 transports
// (see bench/baseline/README.md): mountJSON's routes, which also take and
// answer gzip (see gzipContent). The browsers' JSON lanes call the same routes
// on the Connect server, uncompressed, since a browser asks for gzip on every
// fetch.
func newRESTHandler() http.Handler {
	mux := http.NewServeMux()
	mountJSON(mux)
	return gzipContent(mux)
}

// decodeJSONRequest reads r's body as a jsonRequest, or answers 400 and
// reports false when it is not one. It reads the body to its end, past the
// JSON value: over HTTP/2, a handler that answers before the request's
// END_STREAM has arrived makes net/http reset the stream, twice once the
// client's last frame lands, and a client that sends END_STREAM in a frame
// of its own, as AsyncHTTPClient does, would then draw two resets for every
// call, which swift-nio-http2 closes the connection over.
func decodeJSONRequest(w http.ResponseWriter, r *http.Request) (jsonRequest, bool) {
	var req jsonRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return req, false
	}
	if _, err := io.Copy(io.Discard, r.Body); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return req, false
	}
	return req, true
}
