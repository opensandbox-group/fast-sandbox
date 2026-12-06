package main

import (
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"sync"
)

func main() {
	var mu sync.Mutex
	var marker string
	mux := http.NewServeMux()
	mux.HandleFunc("PUT /", func(w http.ResponseWriter, r *http.Request) {
		value, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 128))
		if err != nil || len(value) == 0 {
			http.Error(w, "invalid marker", http.StatusBadRequest)
			return
		}
		mu.Lock()
		marker = string(value)
		mu.Unlock()
	})
	mux.HandleFunc("GET /infra", func(w http.ResponseWriter, r *http.Request) {
		data, err := os.ReadFile("/.fast/bin/sandbox-init")
		if err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		_, _ = w.Write(data)
	})
	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		fmt.Fprint(w, marker)
	})
	listener, err := net.Listen("tcp4", ":18080")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println("FSEP_HTTP_LISTENING")
	log.Fatal(http.Serve(listener, mux))
}
