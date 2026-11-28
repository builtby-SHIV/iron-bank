package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"iron-bank/storage"
)

func TestHTTPServerAPI(t *testing.T) {
	lsm, err := storage.Open(t.TempDir(), 1024)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}
	defer lsm.Close()

	srv := &Server{lsm: lsm}

	putReq := httptest.NewRequest("POST", "/put", strings.NewReader(`{"key":"hello","val":"world"}`))
	putRec := httptest.NewRecorder()
	srv.add(putRec, putReq)
	if putRec.Code != http.StatusCreated {
		t.Fatalf("expected 201 Created, got %d", putRec.Code)
	}

	getReq := httptest.NewRequest("GET", "/get", strings.NewReader(`{"key":"hello"}`))
	getRec := httptest.NewRecorder()
	srv.get(getRec, getReq)
	if getRec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", getRec.Code)
	}
	if !bytes.Contains(getRec.Body.Bytes(), []byte("world")) {
		t.Fatalf("expected body containing world, got %s", getRec.Body.String())
	}

	getReq2 := httptest.NewRequest("GET", "/get?key=hello", nil)
	getRec2 := httptest.NewRecorder()
	srv.get(getRec2, getReq2)
	if getRec2.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", getRec2.Code)
	}

	getReq3 := httptest.NewRequest("GET", "/get?key=unknown", nil)
	getRec3 := httptest.NewRecorder()
	srv.get(getRec3, getReq3)
	if getRec3.Code != http.StatusNotFound {
		t.Fatalf("expected 404 NotFound, got %d", getRec3.Code)
	}

	delReq := httptest.NewRequest("DELETE", "/del?key=hello", nil)
	delRec := httptest.NewRecorder()
	srv.delete(delRec, delReq)
	if delRec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", delRec.Code)
	}

	getReq4 := httptest.NewRequest("GET", "/get?key=hello", nil)
	getRec4 := httptest.NewRecorder()
	srv.get(getRec4, getReq4)
	if getRec4.Code != http.StatusNotFound {
		t.Fatalf("expected 404 NotFound after delete, got %d", getRec4.Code)
	}
}

func TestHTTPServerRoundTrip(t *testing.T) {
	lsm, err := storage.Open(t.TempDir(), 1024)
	if err != nil {
		t.Fatalf("open failed: %v", err)
	}
	defer lsm.Close()

	srv := &Server{lsm: lsm}

	for _, kv := range []struct{ k, v string }{
		{"name", "tyrion"}, {"house", "lannister"}, {"city", "braavos"},
	} {
		body, _ := json.Marshal(AddRequest{Key: kv.k, Val: kv.v})
		rec := httptest.NewRecorder()
		srv.add(rec, httptest.NewRequest("POST", "/put", bytes.NewReader(body)))
		if rec.Code != http.StatusCreated {
			t.Fatalf("PUT %s: expected 201, got %d", kv.k, rec.Code)
		}
	}

	for _, kv := range []struct{ k, v string }{
		{"name", "tyrion"}, {"house", "lannister"}, {"city", "braavos"},
	} {
		rec := httptest.NewRecorder()
		srv.get(rec, httptest.NewRequest("GET", "/get?key="+kv.k, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s: expected 200, got %d", kv.k, rec.Code)
		}
		if !bytes.Contains(rec.Body.Bytes(), []byte(kv.v)) {
			t.Fatalf("GET %s: expected %s, got %s", kv.k, kv.v, rec.Body.String())
		}
	}
}
