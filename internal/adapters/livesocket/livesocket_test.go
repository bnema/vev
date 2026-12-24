package livesocket

import (
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
)

var (
	sessionOne = domain.IncarnationID{1}
	sessionTwo = domain.IncarnationID{2}
)

// shortTempDir keeps addresses under the unix socket path limit, which
// t.TempDir and TMPDIR can exceed, on macOS in particular.
func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "ls")
	require.NoError(t, err)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func listenUnix(t *testing.T, path string) string {
	t.Helper()
	ln, err := net.Listen("unix", path)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	return path
}

func requireTarget(t *testing.T, address, want string) {
	t.Helper()
	got, err := os.Readlink(address)
	require.NoError(t, err)
	require.Equal(t, want, got)
}

// real I/O: real unix sockets and symlinks.
func TestLinkRepointsStableAddress(t *testing.T) {
	runtimeDir := shortTempDir(t)
	first := listenUnix(t, filepath.Join(runtimeDir, "wayland-0"))
	second := listenUnix(t, filepath.Join(runtimeDir, "wayland-1"))
	s := New(filepath.Join(shortTempDir(t), "vev"))

	address, err := s.Link(sessionOne, ports.LiveSocketWayland, runtimeDir, "wayland-0")
	require.NoError(t, err)
	require.Equal(t, filepath.Join(s.root, sessionOne.String(), "wayland"), address)
	requireTarget(t, address, first)

	again, err := s.Link(sessionOne, ports.LiveSocketWayland, "", second)
	require.NoError(t, err)
	require.Equal(t, address, again)
	requireTarget(t, address, second)

	other, err := s.Link(sessionTwo, ports.LiveSocketWayland, runtimeDir, first)
	require.NoError(t, err)
	require.NotEqual(t, address, other)
	requireTarget(t, address, second)

	entries, err := os.ReadDir(filepath.Dir(address))
	require.NoError(t, err)
	require.Len(t, entries, 1, "no temporary link is left behind")
	info, err := os.Stat(filepath.Dir(address))
	require.NoError(t, err)
	require.Equal(t, os.FileMode(0o700), info.Mode().Perm())
}

// real I/O: real unix sockets and symlinks.
func TestLinkResolvesLiveAddresses(t *testing.T) {
	tests := []struct {
		name string
		// value prepares links and returns the value linked for sessionOne's
		// agent, which already points at current.
		value   func(t *testing.T, s *Sockets, own, other, current, next string) string
		want    func(current, next string) string
		wantErr bool
	}{
		{
			name:  "own address keeps the real target",
			value: func(_ *testing.T, _ *Sockets, own, _, _, _ string) string { return own },
			want:  func(current, _ string) string { return current },
		},
		{
			name: "another session's address resolves to its target",
			value: func(t *testing.T, s *Sockets, _, other, _, next string) string {
				_, err := s.Link(sessionTwo, ports.LiveSocketSSHAgent, "", next)
				require.NoError(t, err)
				return other
			},
			want: func(_, next string) string { return next },
		},
		{
			name: "an alias of the live directory is still recognized",
			value: func(t *testing.T, s *Sockets, own, _, _, _ string) string {
				alias := filepath.Join(shortTempDir(t), "alias")
				require.NoError(t, os.Symlink(s.dir, alias))
				rel, err := filepath.Rel(s.dir, own)
				require.NoError(t, err)
				return filepath.Join(alias, rel)
			},
			want: func(current, _ string) string { return current },
		},
		{
			name: "a user symlink into the live directory resolves",
			value: func(t *testing.T, _ *Sockets, own, _, _, _ string) string {
				link := filepath.Join(shortTempDir(t), "agent")
				require.NoError(t, os.Symlink(own, link))
				return link
			},
			want: func(current, _ string) string { return current },
		},
		{
			name: "the own address keeps a link whose target is gone",
			value: func(t *testing.T, _ *Sockets, own, _, current, _ string) string {
				require.NoError(t, os.Remove(own))
				require.NoError(t, os.Symlink(current+"-gone", own))
				return own
			},
			want: func(current, _ string) string { return current + "-gone" },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sockets := shortTempDir(t)
			current := listenUnix(t, filepath.Join(sockets, "a"))
			next := listenUnix(t, filepath.Join(sockets, "b"))
			s := New(shortTempDir(t))
			own, err := s.Link(sessionOne, ports.LiveSocketSSHAgent, "", current)
			require.NoError(t, err)
			other := filepath.Join(s.root, sessionTwo.String(), "ssh-agent")

			value := tt.value(t, s, own, other, current, next)
			address, err := s.Link(sessionOne, ports.LiveSocketSSHAgent, "", value)
			require.NoError(t, err)
			require.Equal(t, own, address)
			requireTarget(t, address, tt.want(current, next))
		})
	}
}

// real I/O: real filesystem.
func TestLinkFailures(t *testing.T) {
	tests := []struct {
		name       string
		dir        func(t *testing.T) string
		runtimeDir string
		value      func(s *Sockets) string
	}{
		{
			name:  "relative target without a runtime directory",
			value: func(*Sockets) string { return "wayland-0" },
		},
		{
			name:       "empty target",
			runtimeDir: "/run",
			value:      func(*Sockets) string { return "" },
		},
		{
			name: "address over the unix socket path limit",
			dir: func(t *testing.T) string {
				return filepath.Join(shortTempDir(t), strings.Repeat("d", 100))
			},
			value: func(*Sockets) string { return "/run/agent" },
		},
		{
			name: "socket directory is not private",
			dir: func(t *testing.T) string {
				dir := shortTempDir(t)
				require.NoError(t, os.Chmod(dir, 0o755))
				return dir
			},
			value: func(*Sockets) string { return "/run/agent" },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := shortTempDir(t)
			if tt.dir != nil {
				dir = tt.dir(t)
			}
			s := New(dir)
			address, err := s.Link(sessionOne, ports.LiveSocketSSHAgent, tt.runtimeDir, tt.value(s))
			require.Error(t, err)
			require.Empty(t, address)
		})
	}
}

// real I/O: real filesystem.
func TestUnlink(t *testing.T) {
	s := New(shortTempDir(t))
	require.NoError(t, s.Unlink(sessionOne, ports.LiveSocketWayland), "nothing to remove")
	address, err := s.Link(sessionOne, ports.LiveSocketWayland, "", "/run/gone")
	require.NoError(t, err)
	require.NoError(t, s.Unlink(sessionOne, ports.LiveSocketWayland))
	_, err = os.Lstat(address)
	require.ErrorIs(t, err, os.ErrNotExist)
}

// real I/O: real unix sockets.
func TestDiscoverWayland(t *testing.T) {
	tests := []struct {
		name    string
		sockets []string
		files   []string
		want    string
	}{
		{name: "lowest number wins", sockets: []string{"wayland-10", "wayland-2"}, want: "wayland-2"},
		{name: "lock and plain files are ignored", sockets: []string{"wayland-1"}, files: []string{"wayland-0", "wayland-0.lock", "wayland-1.lock"}, want: "wayland-1"},
		{name: "other sockets are ignored", sockets: []string{"bus", "wayland-proxy"}},
		{name: "headless host"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runtimeDir := shortTempDir(t)
			for _, name := range tt.sockets {
				listenUnix(t, filepath.Join(runtimeDir, name))
			}
			for _, name := range tt.files {
				require.NoError(t, os.WriteFile(filepath.Join(runtimeDir, name), nil, 0o600))
			}
			path, found, err := New(shortTempDir(t)).DiscoverWayland(runtimeDir)
			require.NoError(t, err)
			require.Equal(t, tt.want != "", found)
			if tt.want != "" {
				require.Equal(t, filepath.Join(runtimeDir, tt.want), path)
			}
		})
	}
}

// real I/O: real filesystem.
func TestPrune(t *testing.T) {
	outside := shortTempDir(t)
	alive := filepath.Join(outside, "alive")
	require.NoError(t, os.WriteFile(alive, nil, 0o600))
	tests := []struct {
		name  string
		entry string
		build func(t *testing.T, path string)
		kept  bool
	}{
		{
			name: "empty session directory", entry: domain.IncarnationID{1}.String(),
			build: func(t *testing.T, path string) { require.NoError(t, os.Mkdir(path, 0o700)) },
		},
		{
			name: "only dangling links", entry: domain.IncarnationID{2}.String(),
			build: func(t *testing.T, path string) {
				require.NoError(t, os.Mkdir(path, 0o700))
				require.NoError(t, os.Symlink(filepath.Join(outside, "gone"), filepath.Join(path, "wayland")))
			},
		},
		{
			name: "one live link keeps the directory", entry: domain.IncarnationID{3}.String(), kept: true,
			build: func(t *testing.T, path string) {
				require.NoError(t, os.Mkdir(path, 0o700))
				require.NoError(t, os.Symlink(filepath.Join(outside, "gone"), filepath.Join(path, "wayland")))
				require.NoError(t, os.Symlink(alive, filepath.Join(path, "ssh-agent")))
			},
		},
		{
			name: "dangling links and the environment file", entry: domain.IncarnationID{6}.String(),
			build: func(t *testing.T, path string) {
				require.NoError(t, os.Mkdir(path, 0o700))
				require.NoError(t, os.Symlink(filepath.Join(outside, "gone"), filepath.Join(path, "wayland")))
				require.NoError(t, os.WriteFile(filepath.Join(path, "env"), nil, 0o600))
			},
		},
		{
			name: "only the environment file", entry: domain.IncarnationID{7}.String(),
			build: func(t *testing.T, path string) {
				require.NoError(t, os.Mkdir(path, 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(path, "env"), nil, 0o600))
			},
		},
		{
			name: "the hook script is not a session directory", entry: "vev.fish", kept: true,
			build: func(t *testing.T, path string) { require.NoError(t, os.WriteFile(path, nil, 0o600)) },
		},
		{
			name: "leftover temporary file and link", entry: domain.IncarnationID{8}.String(),
			build: func(t *testing.T, path string) {
				require.NoError(t, os.Mkdir(path, 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(path, ".tmp-1"), nil, 0o600))
				require.NoError(t, os.Symlink(filepath.Join(outside, "gone"), filepath.Join(path, ".tmp-2")))
			},
		},
		{
			name: "a temporary file beside a live link", entry: domain.IncarnationID{9}.String(), kept: true,
			build: func(t *testing.T, path string) {
				require.NoError(t, os.Mkdir(path, 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(path, ".tmp-1"), nil, 0o600))
				require.NoError(t, os.Symlink(alive, filepath.Join(path, "ssh-agent")))
			},
		},
		{
			name: "a leftover temporary file in the live root", entry: ".tmp-3",
			build: func(t *testing.T, path string) { require.NoError(t, os.WriteFile(path, nil, 0o600)) },
		},
		{
			name: "a regular file keeps the directory", entry: domain.IncarnationID{4}.String(), kept: true,
			build: func(t *testing.T, path string) {
				require.NoError(t, os.Mkdir(path, 0o700))
				require.NoError(t, os.WriteFile(filepath.Join(path, "notes"), nil, 0o600))
			},
		},
		{
			name: "a foreign directory is left alone", entry: "other", kept: true,
			build: func(t *testing.T, path string) { require.NoError(t, os.Mkdir(path, 0o700)) },
		},
		{
			name: "a linked directory is not followed", entry: domain.IncarnationID{5}.String(), kept: true,
			build: func(t *testing.T, path string) { require.NoError(t, os.Symlink(shortTempDir(t), path)) },
		},
	}
	s := New(shortTempDir(t))
	require.NoError(t, s.Prune(), "nothing to prune before the first link")
	require.NoError(t, os.Mkdir(s.root, 0o700))
	for _, tt := range tests {
		tt.build(t, filepath.Join(s.root, tt.entry))
	}
	require.NoError(t, s.Prune())
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := os.Lstat(filepath.Join(s.root, tt.entry))
			if tt.kept {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, os.ErrNotExist)
			}
		})
	}
	require.FileExists(t, alive)
}

// real I/O: real filesystem.
func TestPublishEnvironment(t *testing.T) {
	s := New(shortTempDir(t))
	path := filepath.Join(s.root, sessionOne.String(), "env")
	for _, content := range []string{"A=1\nB=2\n", "A=3\n", ""} {
		require.NoError(t, s.PublishEnvironment(sessionOne, []byte(content)))
		got, err := os.ReadFile(path)
		require.NoError(t, err)
		require.Equal(t, content, string(got))
		info, err := os.Lstat(path)
		require.NoError(t, err)
		require.Equal(t, os.FileMode(0o600), info.Mode())
		entries, err := os.ReadDir(filepath.Dir(path))
		require.NoError(t, err)
		require.Len(t, entries, 1, "no temporary file is left behind")
	}
}

// real I/O: real filesystem.
func TestFishHook(t *testing.T) {
	parent := shortTempDir(t)
	dir := filepath.Join(parent, `it's a \ dir`)
	require.NoError(t, os.Mkdir(dir, 0o700))
	s := New(dir)
	require.NoError(t, s.ensureDirs(s.root))
	require.NoError(t, os.WriteFile(filepath.Join(s.root, "vev.fish"), []byte("stale"), 0o600))
	_, ok := s.FishHook(sessionOne)
	require.False(t, ok, "a script from an earlier daemon is not offered")

	require.NoError(t, s.WriteFishHook())
	written, err := os.ReadFile(filepath.Join(s.root, "vev.fish"))
	require.NoError(t, err)
	require.Equal(t, fishHook, written)
	command, ok := s.FishHook(sessionOne)
	require.True(t, ok)
	require.Equal(t, "source '"+parent+`/it\'s a \\ dir/live/vev.fish' '`+parent+`/it\'s a \\ dir/live/01000000000000000000000000000000/env'`, command)
}

// real I/O: real unix sockets and symlinks.
func TestLinkStoresTheEndOfAUserSymlinkChain(t *testing.T) {
	tests := []struct {
		name string
		// build returns the user's symlink, leading to agent.
		build func(t *testing.T, dir, agent string) string
	}{
		{
			name: "absolute link",
			build: func(t *testing.T, dir, agent string) string {
				link := filepath.Join(dir, "sock")
				require.NoError(t, os.Symlink(agent, link))
				return link
			},
		},
		{
			name: "relative link in a symlinked directory",
			build: func(t *testing.T, dir, agent string) string {
				rel, err := filepath.Rel(dir, agent)
				require.NoError(t, err)
				require.NoError(t, os.Symlink(rel, filepath.Join(dir, "sock")))
				alias := filepath.Join(shortTempDir(t), "a", "b")
				require.NoError(t, os.MkdirAll(filepath.Dir(alias), 0o700))
				require.NoError(t, os.Symlink(dir, alias))
				return filepath.Join(alias, "sock")
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			agent := listenUnix(t, filepath.Join(shortTempDir(t), "agent"))
			user := tt.build(t, shortTempDir(t), agent)
			s := New(shortTempDir(t))
			address, err := s.Link(sessionOne, ports.LiveSocketSSHAgent, "", user)
			require.NoError(t, err)

			// A shell rc file points the user's symlink at the pane address.
			require.NoError(t, os.Remove(user))
			require.NoError(t, os.Symlink(address, user))
			requireDial(t, address, user)

			again, err := s.Link(sessionOne, ports.LiveSocketSSHAgent, "", user)
			require.NoError(t, err)
			require.Equal(t, address, again)
			requireDial(t, address, user)
		})
	}
}

// real I/O: real filesystem.
func TestLinkStoresAMissingEndOfChain(t *testing.T) {
	dir := shortTempDir(t)
	missing := filepath.Join(dir, "later")
	user := filepath.Join(dir, "sock")
	require.NoError(t, os.Symlink(missing, user))
	address, err := New(shortTempDir(t)).Link(sessionOne, ports.LiveSocketSSHAgent, "", user)
	require.NoError(t, err)
	requireTarget(t, address, missing)
}

func requireDial(t *testing.T, paths ...string) {
	t.Helper()
	for _, path := range paths {
		conn, err := net.Dial("unix", path)
		require.NoError(t, err)
		require.NoError(t, conn.Close())
	}
}

// real I/O: real filesystem.
func TestLinkReportsDeadLiveAddresses(t *testing.T) {
	tests := []struct {
		name string
		// value prepares and returns a live address leading nowhere. other is
		// sessionTwo's agent address.
		value func(t *testing.T, s *Sockets, other string) string
	}{
		{
			name:  "another session without a directory",
			value: func(_ *testing.T, _ *Sockets, other string) string { return other },
		},
		{
			name: "another session without the link",
			value: func(t *testing.T, s *Sockets, other string) string {
				require.NoError(t, s.ensureDirs(filepath.Dir(other)))
				return other
			},
		},
		{
			name: "another session with a dangling link",
			value: func(t *testing.T, s *Sockets, other string) string {
				_, err := s.Link(sessionTwo, ports.LiveSocketSSHAgent, "", "/run/gone")
				require.NoError(t, err)
				return other
			},
		},
		{
			name: "another session in a cycle",
			value: func(t *testing.T, s *Sockets, other string) string {
				require.NoError(t, s.ensureDirs(filepath.Dir(other)))
				require.NoError(t, os.Symlink(other, other))
				return other
			},
		},
		{
			name: "a user symlink to another session",
			value: func(t *testing.T, _ *Sockets, other string) string {
				link := filepath.Join(shortTempDir(t), "sock")
				require.NoError(t, os.Symlink(other, link))
				return link
			},
		},
		{
			name: "the own address without a link",
			value: func(_ *testing.T, s *Sockets, _ string) string {
				return filepath.Join(s.root, sessionOne.String(), "ssh-agent")
			},
		},
	}
	for _, tt := range tests {
		for _, existing := range []bool{false, true} {
			// The own address keeps an existing link instead.
			if existing && tt.name == "the own address without a link" {
				continue
			}
			t.Run(fmt.Sprintf("%s/existing link %t", tt.name, existing), func(t *testing.T) {
				s := New(shortTempDir(t))
				if existing {
					_, err := s.Link(sessionOne, ports.LiveSocketSSHAgent, "", "/run/previous")
					require.NoError(t, err)
				}
				value := tt.value(t, s, filepath.Join(s.root, sessionTwo.String(), "ssh-agent"))
				address, err := s.Link(sessionOne, ports.LiveSocketSSHAgent, "", value)
				require.ErrorIs(t, err, ports.ErrDeadLiveAddress)
				require.Empty(t, address)
			})
		}
	}
}

// real I/O: real filesystem.
func TestLinkReportsDeadLiveAddressBeforeOtherFailures(t *testing.T) {
	tests := []struct {
		name string
		dir  func(t *testing.T) string
	}{
		{
			name: "address over the unix socket path limit",
			dir: func(t *testing.T) string {
				return filepath.Join(shortTempDir(t), strings.Repeat("d", 100))
			},
		},
		{
			name: "socket directory is not private",
			dir: func(t *testing.T) string {
				dir := shortTempDir(t)
				require.NoError(t, os.Chmod(dir, 0o755))
				return dir
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := New(tt.dir(t))
			other := filepath.Join(s.root, sessionTwo.String(), "ssh-agent")
			_, err := s.Link(sessionOne, ports.LiveSocketSSHAgent, "", other)
			require.ErrorIs(t, err, ports.ErrDeadLiveAddress)
		})
	}
}

// The client's value does not exist when it is linked, and an rc file then
// makes it a symlink to the address.
// real I/O: real unix sockets and symlinks.
func TestLinkReportsACycleClosedAfterLinking(t *testing.T) {
	dir := shortTempDir(t)
	user := filepath.Join(dir, "sock")
	s := New(shortTempDir(t))
	address, err := s.Link(sessionOne, ports.LiveSocketSSHAgent, "", user)
	require.NoError(t, err)
	require.NoError(t, os.Symlink(address, user))

	again, err := s.Link(sessionOne, ports.LiveSocketSSHAgent, "", user)
	require.ErrorIs(t, err, ports.ErrDeadLiveAddress)
	require.Empty(t, again)

	agent := listenUnix(t, filepath.Join(dir, "agent"))
	repaired, err := s.Link(sessionOne, ports.LiveSocketSSHAgent, "", agent)
	require.NoError(t, err)
	require.Equal(t, address, repaired)
	requireDial(t, address, user)
}
