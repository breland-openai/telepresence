package state

import (
	"context"
	"errors"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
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

// RunAdminCommands processes a complete snapshot and acknowledges valid removals.
func (s *State) RunAdminCommands(l tmconfig.AdminCommandList) error {
	return s.runAdminCommands(s.backgroundCtx, l)
}

func (s *State) runAdminCommands(ctx context.Context, l tmconfig.AdminCommandList) error {
	s.adminMu.Lock()
	defer s.adminMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	now := time.Now().UnixNano()
	current := make(map[tmconfig.RemovalKey]bool, len(l))
	var errs error
	acknowledge := false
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
		if !seen {
			processed = cmd.Timestamp <= now
			if processed {
				s.removeAdminIntercept(cmd)
			}
		}
		current[key] = processed
		acknowledge = acknowledge || processed
	}
	s.adminSnapshot = current
	if acknowledge {
		errs = errors.Join(errs, tmconfig.ClearProcessedCommands(ctx, managerutil.GetEnv(s.backgroundCtx).ManagerNamespace, current))
	}
	return errs
}
