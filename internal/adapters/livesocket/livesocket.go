// Package livesocket implements ports.LiveSockets under a private directory:
// <dir>/live/<session incarnation>/{wayland,ssh-agent,env}, the sockets being
// symlinks, and <dir>/live/vev.fish, the fish prompt hook that reads env.
package livesocket

import (
	"crypto/rand"
	_ "embed"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"

	"bnema.dev/libnefer/mux/safedir"
	"bnema.dev/libnefer/mux/unixsock"

	"bnema.dev/vev/internal/domain"
	"bnema.dev/vev/internal/ports"
)

const (
	liveDirName = "live"
	// maxLinkHops bounds symlink resolution, matching the kernel's ELOOP limit.
	maxLinkHops   = 40
	waylandPrefix = "wayland-"
	envFileName   = "env"
	// tempPrefix marks files and links not yet renamed into place; a daemon
	// that dies can leave them behind.
	tempPrefix   = ".tmp-"
	fishHookName = "vev.fish"
)

//go:embed vev.fish
var fishHook []byte

// Sockets manages the live socket links of one daemon.
type Sockets struct {
	dir  string
	root string
	// hookWritten records that this daemon published its own fish hook, so a
	// script left by an earlier one is never offered.
	hookWritten atomic.Bool
}

var _ ports.LiveSockets = (*Sockets)(nil)

// New returns the live sockets rooted in dir, the daemon's socket directory.
// Nothing is created until the first link.
func New(dir string) *Sockets {
	if abs, err := filepath.Abs(dir); err == nil {
		dir = abs
	}
	return &Sockets{dir: dir, root: filepath.Join(dir, liveDirName)}
}

func socketName(socket ports.LiveSocket) (string, error) {
	switch socket {
	case ports.LiveSocketWayland:
		return "wayland", nil
	case ports.LiveSocketSSHAgent:
		return "ssh-agent", nil
	default:
		return "", fmt.Errorf("livesocket: unknown socket %d", socket)
	}
}

func (s *Sockets) address(session domain.IncarnationID, socket ports.LiveSocket) (string, error) {
	name, err := socketName(socket)
	if err != nil {
		return "", err
	}
	return filepath.Join(s.root, session.String(), name), nil
}

// Link implements ports.LiveSockets.
func (s *Sockets) Link(session domain.IncarnationID, socket ports.LiveSocket, runtimeDir, value string) (string, error) {
	address, err := s.address(session, socket)
	if err != nil {
		return "", err
	}
	if value == "" {
		return "", errors.New("livesocket: empty target")
	}
	if !filepath.IsAbs(value) {
		if !filepath.IsAbs(runtimeDir) {
			return "", fmt.Errorf("livesocket: relative target %q without an absolute runtime directory", value)
		}
		value = filepath.Join(runtimeDir, value)
	}
	// A dead address is reported before anything else can fail: after any other
	// error the daemon hands out the raw value.
	end := s.resolve(session, filepath.Clean(value))
	keep := false
	if end.dead() {
		// The session's own link survives a missing end, never a cycle.
		if end.own && !end.cycle {
			info, err := os.Lstat(address)
			keep = err == nil && info.Mode()&fs.ModeSymlink != 0
		}
		if !keep {
			return "", fmt.Errorf("livesocket: %s: %w", value, ports.ErrDeadLiveAddress)
		}
	}
	if len(address) > unixsock.MaxPathLen {
		return "", fmt.Errorf("livesocket: address %s exceeds the unix socket path limit", address)
	}
	if err := s.ensureDirs(filepath.Dir(address)); err != nil {
		return "", err
	}
	if keep {
		return address, nil
	}
	if end.target == "" {
		return "", fmt.Errorf("livesocket: cannot resolve %s", value)
	}
	target := end.target
	if current, err := os.Readlink(address); err == nil && current == target {
		return address, nil
	}
	temp := filepath.Join(filepath.Dir(address), tempPrefix+rand.Text())
	if err := os.Symlink(target, temp); err != nil {
		return "", fmt.Errorf("livesocket: creating link: %w", err)
	}
	if err := os.Rename(temp, address); err != nil {
		_ = os.Remove(temp)
		return "", fmt.Errorf("livesocket: replacing link: %w", err)
	}
	return address, nil
}

// realDir returns the directory holding path with its symlinks resolved, or as
// spelled when it does not exist.
func realDir(path string) string {
	dir := filepath.Dir(path)
	if real, err := filepath.EvalSymlinks(dir); err == nil {
		return real
	}
	return dir
}

// isLiveAddress reports whether path has the shape of an address under the live
// root. It compares directories, not spellings, so an alias of the runtime
// directory cannot make a link point at itself.
func (s *Sockets) isLiveAddress(path string) bool {
	// The spelled form also covers a live root that does not exist.
	if filepath.Dir(filepath.Dir(path)) == s.root {
		return true
	}
	root, err := os.Stat(s.root)
	if err != nil {
		return false
	}
	parent, err := os.Stat(filepath.Dir(realDir(path)))
	return err == nil && os.SameFile(root, parent)
}

// chainEnd is where a symlink chain leads.
type chainEnd struct {
	// target is the final path, empty on a cycle or a chain that cannot be used.
	target string
	// live and own report that the chain passed a live address, and one of the
	// linking session.
	live, own bool
	// cycle reports a chain that never ends, as opposed to a missing end.
	cycle bool
}

func (e chainEnd) dead() bool { return e.live && e.target == "" }

// resolve follows target's symlink chain to the path to link, which may not
// exist yet. No link ever points at an existing symlink, so one that the user
// later points back at a live address closes no loop; the price is that a
// repointed user symlink is followed only at the next Link. A target that did
// not exist and is later created as such a symlink does close one, which the
// next Link reports. A cycle, or a chain through the live root that ends
// nowhere, has no target.
func (s *Sockets) resolve(session domain.IncarnationID, target string) chainEnd {
	path := target
	var end chainEnd
	for range maxLinkHops {
		inRoot := s.isLiveAddress(path)
		if inRoot {
			end.live = true
			end.own = end.own || filepath.Base(realDir(path)) == session.String()
		}
		info, err := os.Lstat(path)
		if err != nil {
			end.cycle = errors.Is(err, syscall.ELOOP)
			if !end.live && !end.cycle {
				end.target = path
			}
			return end
		}
		if info.Mode()&fs.ModeSymlink == 0 {
			if !inRoot {
				end.target = path
			}
			return end
		}
		next, err := os.Readlink(path)
		if err != nil {
			return end
		}
		if !filepath.IsAbs(next) {
			next = filepath.Join(realDir(path), next)
		}
		path = next
	}
	end.cycle = true
	return end
}

// PublishEnvironment implements ports.LiveSockets.
func (s *Sockets) PublishEnvironment(session domain.IncarnationID, data []byte) error {
	return s.writeFile(filepath.Join(s.root, session.String(), envFileName), data)
}

// WriteFishHook publishes the fish prompt hook. Call it at daemon startup;
// FishHook reports no hook until it succeeded.
func (s *Sockets) WriteFishHook() error {
	if err := s.writeFile(filepath.Join(s.root, fishHookName), fishHook); err != nil {
		return err
	}
	s.hookWritten.Store(true)
	return nil
}

// FishHook implements ports.LiveSockets.
func (s *Sockets) FishHook(session domain.IncarnationID) (string, bool) {
	script := filepath.Join(s.root, fishHookName)
	if info, err := os.Lstat(script); !s.hookWritten.Load() || err != nil || !info.Mode().IsRegular() {
		return "", false
	}
	env := filepath.Join(s.root, session.String(), envFileName)
	return "source " + FishQuote(script) + " " + FishQuote(env), true
}

// FishQuote quotes value as one fish word.
func FishQuote(value string) string {
	return "'" + strings.NewReplacer(`\`, `\\`, `'`, `\'`).Replace(value) + "'"
}

func (s *Sockets) ensureDirs(dir string) error {
	dirs := []string{s.dir, s.root}
	if dir != s.root {
		dirs = append(dirs, dir)
	}
	for _, dir := range dirs {
		if err := safedir.EnsurePrivate(dir); err != nil {
			return fmt.Errorf("livesocket: securing directory: %w", err)
		}
	}
	return nil
}

// writeFile atomically replaces path, a file directly in the live root or in a
// session directory, with a 0600 file holding data.
func (s *Sockets) writeFile(path string, data []byte) (retErr error) {
	if err := s.ensureDirs(filepath.Dir(path)); err != nil {
		return err
	}
	temp, err := os.CreateTemp(filepath.Dir(path), tempPrefix+"*")
	if err != nil {
		return fmt.Errorf("livesocket: creating file: %w", err)
	}
	defer func() {
		if retErr != nil {
			_ = os.Remove(temp.Name())
		}
	}()
	_, writeErr := temp.Write(data)
	if err := errors.Join(writeErr, temp.Close()); err != nil {
		return fmt.Errorf("livesocket: writing file: %w", err)
	}
	if err := os.Rename(temp.Name(), path); err != nil {
		return fmt.Errorf("livesocket: replacing file: %w", err)
	}
	return nil
}

// Unlink implements ports.LiveSockets.
func (s *Sockets) Unlink(session domain.IncarnationID, socket ports.LiveSocket) error {
	address, err := s.address(session, socket)
	if err != nil {
		return err
	}
	if err := os.Remove(address); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("livesocket: removing link: %w", err)
	}
	return nil
}

// DiscoverWayland implements ports.LiveSockets.
func (s *Sockets) DiscoverWayland(runtimeDir string) (string, bool, error) {
	if !filepath.IsAbs(runtimeDir) {
		return "", false, nil
	}
	entries, err := os.ReadDir(runtimeDir)
	if errors.Is(err, fs.ErrNotExist) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("livesocket: reading runtime directory: %w", err)
	}
	var found string
	var lowest uint64
	for _, entry := range entries {
		suffix, ok := strings.CutPrefix(entry.Name(), waylandPrefix)
		if !ok {
			continue
		}
		// A non-numeric suffix also excludes the compositor's .lock files.
		number, err := strconv.ParseUint(suffix, 10, 32)
		if err != nil || found != "" && number >= lowest {
			continue
		}
		path := filepath.Join(runtimeDir, entry.Name())
		if info, err := os.Stat(path); err != nil || info.Mode()&fs.ModeSocket == 0 {
			continue
		}
		found, lowest = path, number
	}
	return found, found != "", nil
}

// Prune removes leftover temporary files and the session directories that hold
// nothing but dangling links, temporary files and the environment file. It
// never removes anything else and never descends through a link. Call
// it only at daemon startup, before any link is made. The directory of an ended
// session stays at least until the next daemon start, and as long as one of its
// links still works, because panes moved to another session still use its
// addresses.
func (s *Sockets) Prune() error {
	if info, err := os.Lstat(s.root); errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return fmt.Errorf("livesocket: inspecting %s: %w", s.root, err)
	} else if !info.IsDir() {
		return fmt.Errorf("livesocket: %s is not a directory", s.root)
	}
	entries, err := os.ReadDir(s.root)
	if err != nil {
		return fmt.Errorf("livesocket: reading %s: %w", s.root, err)
	}
	var errs []error
	for _, entry := range entries {
		if isTempFile(entry) {
			if err := os.Remove(filepath.Join(s.root, entry.Name())); err != nil {
				errs = append(errs, fmt.Errorf("livesocket: pruning temporary file: %w", err))
			}
			continue
		}
		var session domain.IncarnationID
		if !entry.IsDir() || session.UnmarshalText([]byte(entry.Name())) != nil {
			continue
		}
		errs = append(errs, pruneSession(filepath.Join(s.root, entry.Name())))
	}
	return errors.Join(errs...)
}

func isTempFile(entry fs.DirEntry) bool {
	return strings.HasPrefix(entry.Name(), tempPrefix) && entry.Type().IsRegular()
}

func pruneSession(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("livesocket: reading %s: %w", dir, err)
	}
	for _, entry := range entries {
		if entry.Name() == envFileName && entry.Type().IsRegular() || isTempFile(entry) {
			continue
		}
		if entry.Type()&fs.ModeSymlink == 0 {
			return nil
		}
		if _, err := os.Stat(filepath.Join(dir, entry.Name())); !errors.Is(err, fs.ErrNotExist) {
			return nil
		}
	}
	for _, entry := range entries {
		if err := os.Remove(filepath.Join(dir, entry.Name())); err != nil {
			return fmt.Errorf("livesocket: pruning entry: %w", err)
		}
	}
	if err := os.Remove(dir); err != nil {
		return fmt.Errorf("livesocket: pruning directory: %w", err)
	}
	return nil
}
