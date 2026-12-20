package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
)

// flushRecorder records a response and, at each flush, how many complete
// lines had been written.
type flushRecorder struct {
	*httptest.ResponseRecorder

	flushedLines []int
}

func (r *flushRecorder) Flush() {
	r.flushedLines = append(r.flushedLines, bytes.Count(r.Body.Bytes(), []byte("\n")))
	r.ResponseRecorder.Flush()
}

// TestJSONServerStreamFlushesEachLine checks that the server stream flushes
// after every line, as connect-go flushes every streamed message, rather
// than leaving lines in net/http's buffer until the handler returns.
func TestJSONServerStreamFlushesEachLine(t *testing.T) {
	mux := http.NewServeMux()
	mountJSON(mux)
	recorder := &flushRecorder{ResponseRecorder: httptest.NewRecorder()}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, jsonServerStreamPath,
		strings.NewReader(`{"message":"s","count":5}`))
	mux.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf("answered %d: %q", recorder.Code, recorder.Body)
	}
	if want := []int{1, 2, 3, 4, 5}; !slices.Equal(recorder.flushedLines, want) {
		t.Fatalf("flushed after lines %v, want after each of %v", recorder.flushedLines, want)
	}
}

// TestJSONEchoesStructuredRecords checks that both routes echo the records of
// the structured payload as JSON objects with the records payload's keys, and
// leave them out of the other payloads' answers.
func TestJSONEchoesStructuredRecords(t *testing.T) {
	mux := http.NewServeMux()
	mountJSON(mux)
	record := `{"ts":1790000000011,"service":"gateway","region":"us-east-1","method":"GET","route":"/api/v1/cart","status":201,"latency_ms":368,"trace":"abe53deff85f9dfaed43fdd75acd2693","user":938593}`
	for _, test := range []struct{ path, body, want string }{
		{jsonUnaryPath, `{"message":"","records":[` + record + `]}`, `{"message":"","index":0,"records":[` + record + "]}\n"},
		{jsonServerStreamPath, `{"message":"","count":2,"records":[` + record + `]}`,
			`{"message":"","index":0,"records":[` + record + "]}\n" + `{"message":"","index":1,"records":[` + record + "]}\n"},
		{jsonUnaryPath, `{"message":"m"}`, `{"message":"m","index":0}` + "\n"},
	} {
		recorder := httptest.NewRecorder()
		mux.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodPost, test.path, strings.NewReader(test.body)))
		if recorder.Code != http.StatusOK || recorder.Body.String() != test.want {
			t.Errorf("%s %s answered %d %q, want %q", test.path, test.body, recorder.Code, recorder.Body, test.want)
		}
	}
}
