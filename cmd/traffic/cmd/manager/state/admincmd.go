package state

import (
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/telepresenceio/telepresence/v2/cmd/traffic/cmd/manager/managerutil"
	"github.com/telepresenceio/telepresence/v2/pkg/tmconfig"
)

func (s *State) runAdminCommand(c tmconfig.AdminCommand) error {
	switch c.Name {
	case tmconfig.RemoveIntercept:
		if len(c.Args) != 1 {
			return fmt.Errorf("%s requires exactly one argument", c.Name)
		}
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
		return nil
	default:
		return fmt.Errorf("unknown admin command %q", c.Name)
	}
}

// RunAdminCommands executes all admin commands that have a timestamp greater than the given lastRun.
func (s *State) RunAdminCommands(l tmconfig.AdminCommandList) error {
	now := time.Now().UnixNano()
	lri := atomic.LoadInt64(&s.lastAdminRun)
	if !atomic.CompareAndSwapInt64(&s.lastAdminRun, lri, now) {
		return nil
	}
	processed := make(tmconfig.AdminCommandList, 0, len(l))
	var errs error
	for _, cmd := range l {
		if cmd.Timestamp > now || cmd.Timestamp <= 0 {
			continue
		}
		if cmd.Timestamp > lri {
			if err := s.runAdminCommand(cmd); err != nil {
				errs = errors.Join(errs, err)
				continue
			}
		}
		if cmd.Name == tmconfig.RemoveIntercept && len(cmd.Args) == 1 {
			processed = append(processed, cmd)
		}
	}
	if len(processed) > 0 {
		errs = errors.Join(errs, tmconfig.ClearProcessedCommands(s.backgroundCtx, managerutil.GetEnv(s.backgroundCtx).ManagerNamespace, processed))
	}
	return errs
}
