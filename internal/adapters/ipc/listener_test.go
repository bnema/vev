package ipc

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"bnema.dev/libnefer/mux/unixsock"
	"bnema.dev/vev/internal/protocol/wire"
)

// real I/O: binds and dials real unix sockets in temp directories.
func TestListenAcceptRoundTrip(t *testing.T) {
	dir := shortSocketDir(t, "vev")

	ln, err := Listen(dir)
	if err != nil {
		t.Fatalf("Listen() error = %v", err)
	}
	defer func() { _ = ln.Close() }()

	wantPath := filepath.Join(dir, "daemon.sock")
	if ln.Addr() != wantPath {
		t.Fatalf("Addr() = %q, want %q", ln.Addr(), wantPath)
	}

	fi, err := os.Stat(wantPath)
	if err != nil {
		t.Fatalf("stat socket: %v", err)
	}
	if perm := fi.Mode().Perm(); perm != 0o600 {
		t.Fatalf("socket perm = %o, want 0600", perm)
	}

	errCh := make(chan error, 1)
	go func() {
		conn, err := net.Dial("unix", wantPath)
		if err != nil {
			errCh <- err
			return
		}
		defer func() { _ = conn.Close() }()
		client := NewTransport(conn)
		errCh <- client.Send(wire.Envelope{Payload: []byte("ping envelope stays exact")})
	}()

	transport, err := ln.Accept()
	if err != nil {
		t.Fatalf("Accept() error = %v", err)
	}
	defer func() { _ = transport.Close() }()

	got, err := transport.Recv()
	if err != nil {
		t.Fatalf("Recv() error = %v", err)
	}
	if string(got.Payload) != "ping envelope stays exact" {
		t.Fatalf("Recv() payload = %q, want ping envelope", got.Payload)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("client dial/send error = %v", err)
	}
}

// real I/O: binds and dials real unix sockets in temp directories.
func TestListenMkdirsSocketDir(t *testing.T) {
	dir := shortSocketDir(t, "nested", "socketdir")

	ln, err := Listen(dir)
	if err != nil {
		t.Fatalf("Listen() error = %v", err)
	}
	defer func() { _ = ln.Close() }()

	fi, err := os.Stat(dir)
	if err != nil {
		t.Fatalf("stat dir: %v", err)
	}
	if !fi.IsDir() {
		t.Fatalf("%s is not a directory", dir)
	}
	if perm := fi.Mode().Perm(); perm != 0o700 {
		t.Fatalf("dir perm = %o, want 0700", perm)
	}
}

// real I/O: binds and dials real unix sockets in temp directories.
func TestListenRejectsHostileSocketDir(t *testing.T) {
	dir := shortSocketDir(t, "socketdir")
	if err := os.MkdirAll(dir, 0o777); err != nil {
		t.Fatalf("mkdir hostile socket dir: %v", err)
	}
	if err := os.Chmod(dir, 0o777); err != nil {
		t.Fatalf("chmod hostile socket dir: %v", err)
	}

	ln, err := Listen(dir)
	if err == nil {
		_ = ln.Close()
		t.Fatal("Listen() error = nil, want hostile directory rejection")
	}
	if !strings.Contains(err.Error(), dir) {
		t.Fatalf("Listen() error = %q, want mention of %q", err, dir)
	}
}

// real I/O: binds and dials real unix sockets in temp directories.
func TestListenStaleSocketCleanedUp(t *testing.T) {
	dir := shortSocketDir(t, "vev")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatalf("mkdir safe socket dir: %v", err)
	}
	sockPath := filepath.Join(dir, "daemon.sock")

	// Create a socket file with nobody listening behind it: bind, then
	// close without unlinking, to simulate a daemon that died without
	// cleaning up after itself.
	addr, err := net.ResolveUnixAddr("unix", sockPath)
	if err != nil {
		t.Fatalf("ResolveUnixAddr() error = %v", err)
	}
	dead, err := net.ListenUnix("unix", addr)
	if err != nil {
		t.Fatalf("ListenUnix() error = %v", err)
	}
	dead.SetUnlinkOnClose(false)
	if err := dead.Close(); err != nil {
		t.Fatalf("closing dead listener: %v", err)
	}
	if _, err := os.Stat(sockPath); err != nil {
		t.Fatalf("expected stale socket file to exist: %v", err)
	}

	// A real Listen() should detect the dead peer and recover.
	ln, err := Listen(dir)
	if err != nil {
		t.Fatalf("Listen() over stale socket error = %v, want success", err)
	}
	defer func() { _ = ln.Close() }()
}

// real I/O: binds and dials real unix sockets in temp directories.
func TestListenLiveDaemonRejected(t *testing.T) {
	dir := shortSocketDir(t, "vev")

	first, err := Listen(dir)
	if err != nil {
		t.Fatalf("first Listen() error = %v", err)
	}
	defer func() { _ = first.Close() }()

	_, err = Listen(dir)
	if !errors.Is(err, ErrDaemonRunning) {
		t.Fatalf("second Listen() error = %v, want ErrDaemonRunning", err)
	}
}

// TestLiveEndpointReportsDaemonRunning pins the sentinel and the user-visible
// text both listeners report for a live owner.
// real I/O: binds and dials real unix sockets in temp directories.
func TestLiveEndpointReportsDaemonRunning(t *testing.T) {
	const running = "ipc: a daemon is already listening on this socket"
	tests := []struct {
		name   string
		listen func(dir string) (interface{ Close() error }, error)
		prefix func(dir string) string
	}{
		{
			name:   "Listen",
			listen: func(dir string) (interface{ Close() error }, error) { return Listen(dir) },
			prefix: func(dir string) string { return "ipc: listen on " + filepath.Join(dir, "daemon.sock") },
		},
		{
			name: "ListenMux",
			listen: func(dir string) (interface{ Close() error }, error) {
				return ListenMux(filepath.Join(dir, "mux.sock"))
			},
			prefix: func(dir string) string { return "ipc: listen on mux socket " + filepath.Join(dir, "mux.sock") },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := shortSocketDir(t, "vev")
			first, err := tt.listen(dir)
			if err != nil {
				t.Fatalf("first listen: %v", err)
			}
			defer func() { _ = first.Close() }()

			_, err = tt.listen(dir)
			if !errors.Is(err, ErrDaemonRunning) {
				t.Fatalf("second listen error = %v, want ErrDaemonRunning", err)
			}
			if want := tt.prefix(dir) + ": " + running; err.Error() != want {
				t.Fatalf("second listen error = %q, want %q", err, want)
			}
		})
	}
}

// TestListenForeignPathIsNotAMuxError proves the public endpoint keeps its own
// refusal of a non-socket path and leaves the file alone.
// real I/O: reads and writes real files in temp directories.
func TestListenForeignPathIsNotAMuxError(t *testing.T) {
	dir := shortSocketDir(t, "vev")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatalf("mkdir socket dir: %v", err)
	}
	path := filepath.Join(dir, "daemon.sock")
	if err := os.WriteFile(path, []byte("caller data"), 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}

	ln, err := Listen(dir)
	if err == nil {
		_ = ln.Close()
		t.Fatal("Listen() error = nil, want foreign path refusal")
	}
	if errors.Is(err, ErrMuxForeignPath) {
		t.Fatalf("Listen() error = %v, must not match ErrMuxForeignPath", err)
	}
	if want := "ipc: listen on " + path + ": ipc: " + path + " exists and is not a socket"; err.Error() != want {
		t.Fatalf("Listen() error = %q, want %q", err, want)
	}
	if got, readErr := os.ReadFile(path); readErr != nil || string(got) != "caller data" {
		t.Fatalf("foreign file changed: %q, %v", got, readErr)
	}
}

func TestSocketDirUsesXDGRuntimeDir(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", "/tmp/example-xdg")

	got := SocketDir()
	want := "/tmp/example-xdg/vev"
	if got != want {
		t.Fatalf("SocketDir() = %q, want %q", got, want)
	}
}

// real I/O: reads and writes real files in temp directories.
func TestSocketDirFallsBackWithoutXDGRuntimeDir(t *testing.T) {
	t.Setenv("XDG_RUNTIME_DIR", "")

	got := SocketDir()
	uid := os.Getuid()

	runUser := filepath.Join("/run/user", strconv.Itoa(uid))
	var want string
	if fi, err := os.Stat(runUser); err == nil && fi.IsDir() {
		want = filepath.Join(runUser, "vev")
	} else {
		want = "/tmp/vev-" + strconv.Itoa(uid)
	}

	if got != want {
		t.Fatalf("SocketDir() = %q, want %q", got, want)
	}
}

func TestSocketDirLongXDGRoot(t *testing.T) {
	// Production broker uses the longest suffix; the daemon mux must resolve
	// through the same short directory, not the user's ordinary live runtime.
	for _, length := range []int{103, 104, 250} {
		t.Run(strconv.Itoa(length), func(t *testing.T) {
			root := "/" + strings.Repeat("x", length-len("/vev/broker/broker.sock")-1)
			t.Setenv("XDG_RUNTIME_DIR", root)
			dir := SocketDir()
			if length == 103 && dir != filepath.Join(root, "vev") {
				t.Fatal("portable path should not move")
			}
			for _, suffix := range []string{"broker/broker.sock", "daemonmux.sock", "daemon.sock"} {
				if err := unixsock.ValidatePath(filepath.Join(dir, suffix)); err != nil {
					t.Fatal(err)
				}
			}
			if SocketDir() != dir {
				t.Fatal("runtime mapping is not stable")
			}
			t.Setenv("XDG_RUNTIME_DIR", root+"y")
			if SocketDir() == dir {
				t.Fatal("distinct environments share a runtime")
			}
		})
	}
}
