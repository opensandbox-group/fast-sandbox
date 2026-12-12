package main

import (
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"syscall"
	"unicode/utf8"
)

const (
	markerPath  = "/marker"
	markerLimit = 128
)

type witness struct {
	mu     sync.Mutex
	memory string
	bootID string
}

type state struct {
	Memory string `json:"memory"`
	Disk   string `json:"disk"`
	BootID string `json:"bootID"`
}

func (g *witness) readState() (state, error) {
	g.mu.Lock()
	defer g.mu.Unlock()

	// Full snapshots also restore the guest page cache and inode metadata.
	// Read the marker from the backing disk on both sides of the snapshot.
	syscall.Sync()
	if err := os.WriteFile("/proc/sys/vm/drop_caches", []byte("3\n"), 0); err != nil {
		return state{}, err
	}
	disk, err := os.ReadFile(markerPath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return state{}, err
	}
	return state{Memory: g.memory, Disk: string(disk), BootID: g.bootID}, nil
}

func (g *witness) getState(w http.ResponseWriter, _ *http.Request) {
	s, err := g.readState()
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(s); err != nil {
		log.Printf("encode state: %v", err)
	}
}

func (g *witness) postState(w http.ResponseWriter, r *http.Request) {
	marker, err := io.ReadAll(http.MaxBytesReader(w, r.Body, markerLimit))
	if err != nil {
		var limitErr *http.MaxBytesError
		if errors.As(err, &limitErr) {
			http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if !utf8.Valid(marker) {
		http.Error(w, "marker must be UTF-8 text", http.StatusBadRequest)
		return
	}
	if err := g.setMarker(marker); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (g *witness) setMarker(marker []byte) error {
	g.mu.Lock()
	defer g.mu.Unlock()

	dir, err := os.Open("/")
	if err != nil {
		return err
	}
	defer dir.Close()

	f, err := os.CreateTemp("/", ".marker-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if _, err := f.Write(marker); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(f.Name(), markerPath); err != nil {
		return err
	}
	g.memory = string(marker)
	return dir.Sync()
}

func main() {
	if os.Getpid() != 1 {
		log.Fatal("guest witness must run as PID 1")
	}
	for _, mount := range []struct{ path, fs string }{
		{"/proc", "proc"},
		{"/dev", "devtmpfs"},
		{"/run", "tmpfs"},
	} {
		if err := syscall.Mount(mount.fs, mount.path, mount.fs, 0, ""); err != nil && !errors.Is(err, syscall.EBUSY) {
			log.Fatalf("mount %s: %v", mount.path, err)
		}
	}
	bootID, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		log.Fatal(err)
	}
	guest := witness{bootID: strings.TrimSpace(string(bootID))}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ping", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /state", guest.getState)
	mux.HandleFunc("POST /state", guest.postState)
	listener, err := net.Listen("tcp4", "0.0.0.0:44772")
	if err != nil {
		log.Fatal(err)
	}
	log.Fatal(http.Serve(listener, mux))
}
