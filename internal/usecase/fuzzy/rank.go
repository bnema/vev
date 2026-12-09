package fuzzy

import "unicode"

// Rank scoring: a match earns points per matched rune, more when it starts a
// word or continues a run, and loses points for the gaps between runs. The
// weights follow fzf's v1 algorithm so typing a word's initials or a word's
// start ranks above a scattered subsequence.
const (
	scoreMatch        = 16
	scoreGapStart     = -3
	scoreGapExtension = -1
	// bonusBoundary rewards a match at the first rune or after a separator.
	bonusBoundary = scoreMatch / 2
	// bonusConsecutive rewards a match right after the previous one.
	bonusConsecutive = 4
	// bonusFirstMultiplier weighs the first needle rune's bonus.
	bonusFirstMultiplier = 2
)

// RankBufferLen is the buffer length Rank needs to stay allocation-free for
// a needle of n runes.
func RankBufferLen(n int) int { return 2 * n }

// Rank scores the folded needle against the folded text and reports the
// matched rune positions. Every needle rune must appear in order. Among the
// candidate windows it keeps the best scoring one, preferring the earliest on
// ties. buf is scratch storage: with len(buf) >= RankBufferLen(len(needle))
// Rank does not allocate, and the returned positions alias buf.
func Rank(text, needle []rune, buf []int) (score int, positions []int, ok bool) {
	m := len(needle)
	if m == 0 {
		return 0, nil, true
	}
	if m > len(text) {
		return 0, nil, false
	}
	if len(buf) < RankBufferLen(m) {
		buf = make([]int, RankBufferLen(m))
	}
	best, current := buf[:m], buf[m:2*m]
	bestScore, found := 0, false
	lastStart := -1
	for start := 0; start <= len(text)-m; start++ {
		if text[start] != needle[0] {
			continue
		}
		end, ok := forwardEnd(text, needle, start)
		if !ok {
			// No later start can complete the needle either.
			break
		}
		// Tighten the window from its end: the latest start that still
		// completes the needle before end.
		tight := backwardStart(text, needle, end)
		// Every start up to tight reaches the same end and the same tight
		// window, so the scan resumes after it.
		if tight > start {
			start = tight
		}
		if tight <= lastStart {
			continue
		}
		lastStart = tight
		fillPositions(text, needle, tight, current)
		s := scorePositions(text, current)
		if !found || s > bestScore {
			bestScore, found = s, true
			best, current = current, best
		}
	}
	if !found {
		return 0, nil, false
	}
	return bestScore, best, true
}

// forwardEnd reports the index of the rune completing needle when matched
// greedily from start.
func forwardEnd(text, needle []rune, start int) (int, bool) {
	next := 0
	for i := start; i < len(text); i++ {
		if text[i] == needle[next] {
			next++
			if next == len(needle) {
				return i, true
			}
		}
	}
	return 0, false
}

// backwardStart matches needle backwards from end and reports where its
// first rune lands.
func backwardStart(text, needle []rune, end int) int {
	next := len(needle) - 1
	for i := end; i >= 0; i-- {
		if text[i] == needle[next] {
			if next == 0 {
				return i
			}
			next--
		}
	}
	return 0
}

// fillPositions writes the positions of needle matched greedily from start.
// The caller guarantees the needle completes.
func fillPositions(text, needle []rune, start int, out []int) {
	next := 0
	for i := start; i < len(text) && next < len(needle); i++ {
		if text[i] == needle[next] {
			out[next] = i
			next++
		}
	}
}

// scorePositions scores one candidate window. A run of consecutive matches
// inherits the boundary bonus of its first rune, so typing the start of a
// word beats picking scattered initials.
func scorePositions(text []rune, positions []int) int {
	score := 0
	prev, runBonus := -1, 0
	for k, pos := range positions {
		score += scoreMatch
		bonus := 0
		if pos == 0 || isSeparator(text[pos-1]) {
			bonus = bonusBoundary
		}
		if prev >= 0 && pos == prev+1 {
			bonus = max(bonus, runBonus, bonusConsecutive)
		} else {
			if prev >= 0 {
				score += scoreGapStart + scoreGapExtension*(pos-prev-2)
			}
			runBonus = bonus
		}
		if k == 0 {
			score += bonus * bonusFirstMultiplier
		} else {
			score += bonus
		}
		prev = pos
	}
	return score
}

func isSeparator(r rune) bool {
	return !unicode.IsLetter(r) && !unicode.IsDigit(r)
}
