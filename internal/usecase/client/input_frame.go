package client

import "bytes"

// inputFrameLimit bounds one tracked escape sequence, like the key
// normalizer's own bound: associated text makes a key event long.
const inputFrameLimit = 4096

// inputFrame follows escape sequences and bracketed pastes across terminal
// reads, so input that must be dropped is dropped up to the end of the
// sequence or paste it started.
type inputFrame struct {
	paste   bool
	partial []byte
}

// open reports whether a sequence or paste is still unfinished.
func (f *inputFrame) open() bool { return f.paste || len(f.partial) != 0 }

// advance follows data and returns how many of its leading bytes belong to the
// sequence or paste that earlier reads left open.
func (f *inputFrame) advance(data []byte) int {
	held, continued := len(f.partial), f.open()
	buf := data
	if held != 0 {
		buf = append(f.partial, data...)
		f.partial = nil
	}
	tail := 0
	closeAt := func(end int) {
		if continued {
			continued = false
			tail = max(0, end-held)
		}
	}
	hold := func(rest []byte) {
		if len(rest) != 0 {
			f.partial = bytes.Clone(rest)
		}
	}
scan:
	for i := 0; i < len(buf); {
		rest := buf[i:]
		switch {
		case f.paste:
			end := bytes.Index(rest, []byte(pasteCloseMarker))
			if end < 0 {
				hold(rest[len(rest)-markerPrefixLen(rest, pasteCloseMarker):])
				break scan
			}
			i += end + len(pasteCloseMarker)
			f.paste = false
			closeAt(i)
		case rest[0] != 0x1b:
			next := bytes.IndexByte(rest, 0x1b)
			if next < 0 {
				break scan
			}
			i += next
		case bytes.HasPrefix(rest, []byte(pasteOpenMarker)):
			i += len(pasteOpenMarker)
			f.paste = true
		default:
			size := escapeSequenceLen(rest)
			if size == 0 {
				hold(rest)
				break scan
			}
			i += size
			closeAt(i)
		}
	}
	if continued {
		return len(data)
	}
	return tail
}

// markerPrefixLen returns the length of the longest suffix of data that is a
// strict prefix of marker.
func markerPrefixLen(data []byte, marker string) int {
	for n := min(len(data), len(marker)-1); n > 0; n-- {
		if string(data[len(data)-n:]) == marker[:n] {
			return n
		}
	}
	return 0
}

// escapeSequenceLen returns the length of the CSI or SS3 sequence at the start
// of data, 1 for an Escape that starts neither, and 0 when more bytes decide.
func escapeSequenceLen(data []byte) int {
	if len(data) == 1 {
		return 0
	}
	switch data[1] {
	case 'O':
		if len(data) < 3 {
			return 0
		}
		return 3
	case '[':
		for i := 2; i < len(data) && i < inputFrameLimit; i++ {
			switch b := data[i]; {
			case b < 0x20:
				return i
			case b >= 0x40:
				return i + 1
			}
		}
		if len(data) < inputFrameLimit {
			return 0
		}
	}
	return 1
}
