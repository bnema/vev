package daemon

import (
	"errors"
	"slices"
	"strings"
	"time"

	"bnema.dev/vev/internal/domain"
)

func (d *Daemon) toggleMark(sess *session, tb *tab, note string, color domain.MarkColor) error {
	if tb == nil {
		return errors.New("tab required")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.sessions[sess.id] != sess {
		return errors.New("daemon: session closed")
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if !slices.Contains(sess.tabs, tb) {
		return errors.New("tab not found")
	}
	tb.marked = !tb.marked
	if tb.marked {
		tb.markedAt = d.daemonNow()
		tb.markNote = sanitizeMarkNote(note)
		tb.markColor = validMarkColor(color)
		tb.markColoredAt = coloredAt(tb.markColor, tb.markedAt)
	} else {
		tb.markNote = ""
		tb.markColor = domain.MarkColorNone
		tb.markColoredAt = time.Time{}
		tb.markedAt = time.Time{}
	}
	d.publishSessionMarkLocked(sess)
	sess.invalidateViewsLocked()
	return nil
}

// coloredAt is the markColoredAt for color: zero for None, else now.
func coloredAt(color domain.MarkColor, now time.Time) time.Time {
	if color == domain.MarkColorNone {
		return time.Time{}
	}
	return now
}

// validMarkColor maps an undefined color to None.
func validMarkColor(c domain.MarkColor) domain.MarkColor {
	if !c.Valid() {
		return domain.MarkColorNone
	}
	return c
}

func sanitizeMarkNote(note string) string {
	note = strings.TrimSpace(stripANSIAndControls(strings.ToValidUTF8(note, "")))
	runes := []rune(note)
	if len(runes) > 120 {
		note = string(runes[:120])
	}
	return note
}

func (e paletteExec) markTab() *tab {
	if e.ac == nil {
		return nil
	}
	return e.sess.tabForAttachment(e.ac)
}

func (e paletteExec) ToggleMark() error {
	tb := e.markTab()
	if tb == nil {
		return nil
	}
	e.sess.mu.Lock()
	if !slices.Contains(e.sess.tabs, tb) {
		e.sess.mu.Unlock()
		return errMoveStaleTarget
	}
	marked := tb.marked
	e.sess.mu.Unlock()
	target := daemonActionTarget{session: e.sess, tab: tb, attachment: e.ac}
	if marked {
		return e.runAction(daemonActionRequest{kind: daemonActionToggleMark, target: target})
	}
	e.d.enterMarkPrompt(e.sess, e.ac, " Mark tab (note optional) ", "", domain.MarkColorNone, func(note string, color domain.MarkColor) error {
		return e.sess.runMutation(func() error {
			e.sess.mu.Lock()
			if !slices.Contains(e.sess.tabs, tb) {
				e.sess.mu.Unlock()
				return errMoveStaleTarget
			}
			marked := tb.marked
			e.sess.mu.Unlock()
			if marked {
				return nil
			}
			return e.runAction(daemonActionRequest{kind: daemonActionToggleMark, target: target, name: note, markColor: color})
		})
	})
	return nil
}

func (e paletteExec) JumpMark() error {
	if e.effect != nil {
		e.effect.bindActionEnd(e.d, "jump-mark")
	}
	return e.d.jumpMark(e.sess, e.ac, e.effect)
}

func (e paletteExec) EditMark() error {
	tb := e.markTab()
	if tb == nil {
		return nil
	}
	e.sess.mu.Lock()
	if !slices.Contains(e.sess.tabs, tb) {
		e.sess.mu.Unlock()
		return errMoveStaleTarget
	}
	marked, note, color := tb.marked, tb.markNote, tb.markColor
	e.sess.mu.Unlock()
	if !marked {
		e.d.publishAttachmentInfo(e.sess, e.ac, "Tab is not marked")
		e.d.repaintForNotice(e.ac)
		return nil
	}
	e.d.enterMarkPrompt(e.sess, e.ac, " Edit tab mark ", note, color, func(note string, color domain.MarkColor) error {
		return e.sess.runMutation(func() error {
			return e.runAction(daemonActionRequest{kind: daemonActionSaveMark, target: daemonActionTarget{session: e.sess, tab: tb, attachment: e.ac}, name: note, markColor: color})
		})
	})
	return nil
}

func (d *Daemon) saveMark(sess *session, tb *tab, note string, color domain.MarkColor) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.sessions[sess.id] != sess {
		return errors.New("daemon: session closed")
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if !slices.Contains(sess.tabs, tb) {
		return errors.New("tab not found")
	}
	if tb.marked {
		tb.markNote = sanitizeMarkNote(note)
		if color = validMarkColor(color); color != tb.markColor {
			tb.markColor = color
			tb.markColoredAt = coloredAt(color, d.daemonNow())
		}
		d.publishSessionMarkLocked(sess)
		sess.invalidateViewsLocked()
	}
	return nil
}

// resolveSessionMarks projects only live local state; route snapshots remain unchanged.
func (d *Daemon) resolveSessionMarks(entries []recentRouteDisplay) {
	if d == nil {
		return
	}
	for i := range entries {
		value, ok := d.sessionMarks.Load(entries[i].lifecycle)
		color, _ := value.(domain.MarkColor)
		entries[i].marked = entries[i].kind == recentRouteLocal && ok
		entries[i].markColor = domain.MarkColorNone
		if entries[i].marked {
			entries[i].markColor = color
		}
	}
}

// sessionMarkColor is the color of the colored marked tab with the latest
// markColoredAt (lowest index on a tie); None when every marked tab is uncolored.
// ok is false when no tab is marked.
func sessionMarkColor(tabs []*tab) (color domain.MarkColor, ok bool) {
	var latest time.Time
	colored := false
	for _, tb := range tabs {
		if !tb.marked {
			continue
		}
		ok = true
		if tb.markColor != domain.MarkColorNone && (!colored || tb.markColoredAt.After(latest)) {
			color, latest, colored = tb.markColor, tb.markColoredAt, true
		}
	}
	return color, ok
}

// publishSessionMarkLocked publishes the local aggregate. Caller holds sess.mu.
func (d *Daemon) publishSessionMarkLocked(sess *session) {
	if color, ok := sessionMarkColor(sess.tabs); ok {
		d.sessionMarks.Store(sess.incarnation, color)
		return
	}
	d.sessionMarks.Delete(sess.incarnation)
}

// repaintSessionMarkViewers runs after releasing architecture locks.
func (d *Daemon) repaintSessionMarkViewers(sessions ...*session) {
	d.refreshMarkProjections()
	d.repaintSessionMarkBars(sessions...)
}

func (d *Daemon) repaintSessionMarkBars(sessions ...*session) {
	lifecycles := make(map[domain.SessionLifecycleID]struct{}, len(sessions))
	for _, sess := range sessions {
		sess.mu.Lock()
		lifecycles[sess.incarnation] = struct{}{}
		sess.mu.Unlock()
	}
	d.requestRouteViewerRepaint(lifecycles, nil)
}

func (d *Daemon) refreshMarkProjections() {
	d.refreshClientPickers()
	for _, current := range d.sessionsSnapshot() {
		for _, ac := range current.snapshotAttachments() {
			d.refreshPalette(ac)
		}
	}
}

// publishAttachmentInfo delivers an ephemeral attachment-only reminder, without history.
// Call without architecture locks; rendering is left to the caller.
func (d *Daemon) publishAttachmentInfo(sess *session, ac *attachedClient, message string) {
	d.publishToast(ac, domain.Notification{Code: domain.NoticeUser, Severity: domain.NoticeInfo, Message: message, Time: d.daemonNow(), Count: 1, SessionID: sess.id})
}

// publishMarkArrival consumes the identity transition recorded by view publication.
// Session -> viewMu matches navigation's lock order; toast publication runs unlocked.
func (d *Daemon) publishMarkArrival(sess *session, ac *attachedClient, tb *tab) bool {
	if sess == nil || ac == nil || tb == nil {
		return false
	}
	ac.viewMu.Lock()
	pending := ac.markArrivalPending
	ac.viewMu.Unlock()
	if !pending {
		return false
	}
	sess.mu.Lock()
	if !slices.Contains(sess.tabs, tb) {
		sess.mu.Unlock()
		return false
	}
	ac.viewMu.Lock()
	arrived := ac.markArrivalPending && ac.view.tabID == domain.TabStableID(tb.stableID) && ac.currentAttachmentSession() == sess
	if arrived {
		ac.markArrivalPending = false
	}
	note := ""
	if arrived && tb.marked {
		note = tb.markNote
	}
	ac.viewMu.Unlock()
	sess.mu.Unlock()
	if note != "" {
		d.publishAttachmentInfo(sess, ac, string(d.glyphsFor(ac).Mark)+" "+note)
		return true
	}
	return false
}
