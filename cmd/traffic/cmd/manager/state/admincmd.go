package state

import (
	"context"
	"errors"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/telepresenceio/clog"
	"github.com/telepresenceio/telepresence/v2/cmd/traffic/cmd/manager/managerutil"
	"github.com/telepresenceio/telepresence/v2/pkg/tmconfig"
)

func (s *State) removeAdminIntercept(c tmconfig.AdminCommand) {
	// An ID can be reused. Check and delete in the same critical section;
	// never let delayed delivery remove a replacement or a changed spec.
	id := c.Args[0]
	var removed *Intercept
	s.intercepts.Compute(id, func(cur *Intercept, loaded bool) (*Intercept, xsync.ComputeOp) {
		if !loaded || cur.GetModifiedAt() == nil || !cur.ModifiedAt.IsValid() ||
			cur.GetClientSession().GetSessionId() == "" || cur.GetClientSession().GetSessionId()+":"+cur.GetSpec().GetName() != id {
			return cur, xsync.CancelOp
		}
		modified := cur.ModifiedAt.AsTime()
		if modified.UnixNano() >= c.Timestamp || (!c.ReconcileBefore.IsZero() && !modified.Before(c.ReconcileBefore)) {
			return cur, xsync.CancelOp
		}
		removed = cur
		return nil, xsync.DeleteOp
	})
	if removed != nil {
		removed.terminate(s.backgroundCtx)
	}
}

func (s *State) watchAdminCommands(ctx context.Context, updates <-chan tmconfig.AdminCommandList) error {
	var batch tmconfig.AdminCommandList
	var wake <-chan time.Time
	for {
		select {
		case <-ctx.Done():
			return nil
		case next, ok := <-updates:
			if !ok {
				return nil
			}
			batch = next
		case <-wake:
		}
		due, err := s.processAdminCommands(ctx, batch)
		if err != nil {
			clog.Errorf(ctx, "Error running admin commands: %v", err)
		}
		wake = nil
		if !due.IsZero() {
			wake = time.After(time.Until(due))
		} else {
			batch = nil
		}
	}
}

// RunAdminCommands processes a complete snapshot and acknowledges valid removals.
func (s *State) RunAdminCommands(l tmconfig.AdminCommandList) error {
	_, err := s.processAdminCommands(s.backgroundCtx, l)
	return err
}

func (s *State) processAdminCommands(ctx context.Context, l tmconfig.AdminCommandList) (time.Time, error) {
	var due time.Time
	s.adminMu.Lock()
	defer s.adminMu.Unlock()
	if err := ctx.Err(); err != nil {
		return due, err
	}
	now := time.Now().UnixNano()
	current := make(map[tmconfig.RemovalKey]bool, len(l))
	var errs error
	acknowledge := false
	retired := 0
	for _, cmd := range l {
		key, valid := cmd.RemovalKey()
		if !valid {
			errs = errors.New("invalid or unsupported admin command")
			continue
		}
		if _, duplicate := current[key]; duplicate {
			continue
		}
		// Client timestamps are not a global ordering. A concurrent append may
		// precede an already processed command on another client's clock.
		processed, seen := s.adminSnapshot[key]
		switch {
		case processed:
		case cmd.Timestamp > now:
			if due.IsZero() || cmd.Timestamp < due.UnixNano() {
				due = time.Unix(0, cmd.Timestamp)
			}
		case seen:
			// A future timestamp cannot identify the intended generation. Retire
			// the exact request once due, without acting on a replacement.
			processed = true
			retired++
		default:
			processed = true
			s.removeAdminIntercept(cmd)
		}
		current[key] = processed
		acknowledge = acknowledge || processed
	}
	if retired > 0 {
		clog.Warnf(ctx, "Retiring %d future-dated removals without executing them; submit fresh requests", retired)
	}
	s.adminSnapshot = current
	if acknowledge {
		errs = errors.Join(errs, tmconfig.ClearProcessedCommands(ctx, managerutil.GetEnv(s.backgroundCtx).ManagerNamespace, current))
	}
	return due, errs
}
