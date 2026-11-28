package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"iron-bank/storage"
)

type Response struct {
	Message string
}

type AddRequest struct {
	Key string
	Val string
}

type NonAddRequest struct {
	Key string
}

type Server struct {
	lsm *storage.LSMTree
}

func (s *Server) add(w http.ResponseWriter, r *http.Request) {
	var req AddRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	if err := s.lsm.PUT(req.Key, []byte(req.Val)); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(Response{Message: "Key-Val pair created"})
}

func (s *Server) get(w http.ResponseWriter, r *http.Request) {
	var req NonAddRequest
	var nf *storage.NotFoundError
	if key := r.URL.Query().Get("key"); key != "" {
		req.Key = key
	} else if r.Body != nil {
		_ = json.NewDecoder(r.Body).Decode(&req)
	}
	if req.Key == "" {
		http.Error(w, "missing key", http.StatusBadRequest)
		return
	}
	v, err := s.lsm.GET(req.Key)
	if err != nil {
		if errors.As(err, &nf) {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{req.Key: v})
}

func (s *Server) delete(w http.ResponseWriter, r *http.Request) {
	var req NonAddRequest
	if key := r.URL.Query().Get("key"); key != "" {
		req.Key = key
	} else if r.Body != nil {
		_ = json.NewDecoder(r.Body).Decode(&req)
	}
	if req.Key == "" {
		http.Error(w, "missing key", http.StatusBadRequest)
		return
	}

	if err := s.lsm.DELETE(req.Key); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{"msg": "Key successfully deleted"})
}

func main() {
	httpFlag := flag.String("http", ":8080", "HTTP listen address (e.g. :8080)")
	dataDirFlag := flag.String("data", "./data", "Storage directory")
	flag.Parse()

	httpAddr := strings.TrimSpace(*httpFlag)
	dataDir := strings.TrimSpace(*dataDirFlag)

	if httpAddr == "" {
		log.Fatal("[startup] --http is required")
	}

	if err := os.MkdirAll(dataDir, 0755); err != nil {
		log.Fatalf("[startup] create data dir %s: %v", dataDir, err)
	}

	sstableDir := filepath.Join(dataDir, "sstable")
	if err := os.MkdirAll(sstableDir, 0755); err != nil {
		log.Fatalf("[startup] create sstable dir %s: %v", sstableDir, err)
	}
	lsm, err := storage.Open(sstableDir, 4096)
	if err != nil {
		log.Fatalf("[startup] open LSM at %s: %v", sstableDir, err)
	}
	defer lsm.Close()

	log.Printf("[lsm] storage engine opened at %s", sstableDir)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv := &Server{lsm: lsm}
	mux := http.NewServeMux()

	mux.HandleFunc("POST /put", srv.add)
	mux.HandleFunc("GET /get", srv.get)
	mux.HandleFunc("DELETE /del", srv.delete)

	httpServer := &http.Server{Addr: httpAddr, Handler: mux}
	go func() {
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("[http] %v", err)
		}
	}()
	log.Printf("[http] listening on %s", httpAddr)

	<-ctx.Done()

	log.Println("[shutdown] shutting down...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpServer.Shutdown(shutdownCtx)
}
