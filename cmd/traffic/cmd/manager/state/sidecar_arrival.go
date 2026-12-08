package state

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	events "k8s.io/api/events/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"github.com/telepresenceio/clog"
	rpc "github.com/telepresenceio/telepresence/rpc/v2/manager"
	"github.com/telepresenceio/telepresence/v2/cmd/traffic/cmd/manager/managerutil"
	"github.com/telepresenceio/telepresence/v2/cmd/traffic/cmd/manager/mutator"
	"github.com/telepresenceio/telepresence/v2/pkg/agentconfig"
	"github.com/telepresenceio/telepresence/v2/pkg/annotation"
	"github.com/telepresenceio/telepresence/v2/pkg/cache"
	"github.com/telepresenceio/telepresence/v2/pkg/eventwatch"
	"github.com/telepresenceio/telepresence/v2/pkg/k8sapi"
	"github.com/telepresenceio/telepresence/v2/pkg/tunnel"
)

const (
	sidecarPodRetryInterval  = 500 * time.Millisecond
	sidecarPodLookupTimeout  = 2 * time.Second
	sidecarWorkLookupTimeout = 2 * time.Second
)

type sidecarAgentArrival struct {
	work    k8sapi.Workload
	config  string
	pending map[tunnel.SessionID]*AgentSession
	retryCh <-chan time.Time
}

type sidecarAgentWaitKey struct {
	name, namespace string
}

type sidecarAgentWaitGroup struct {
	sync.Mutex
	key        sidecarAgentWaitKey
	active     int
	sequence   uint64
	latest     *sidecarAgentWait
	successful map[sidecarAgentWaitConfig]struct{}
	verifying  map[sidecarVerificationKey]*sidecarVerification
}

type sidecarAgentWaitConfig struct {
	workloadUID k8stypes.UID
	config      string
}

type sidecarAgentWaitOutcome uint8

const (
	sidecarAgentWaitUnqualified sidecarAgentWaitOutcome = iota
	sidecarAgentWaitPreserve
	sidecarAgentWaitFailed
	sidecarAgentWaitSucceeded
)

type sidecarAgentWait struct {
	group    *sidecarAgentWaitGroup
	ctx      context.Context
	work     k8sapi.Workload
	config   sidecarAgentWaitConfig
	outcome  sidecarAgentWaitOutcome
	sequence uint64
}

func (s *State) beginSidecarAgentWait(ctx context.Context, work k8sapi.Workload) *sidecarAgentWait {
	key := sidecarAgentWaitKey{name: work.GetName(), namespace: work.GetNamespace()}
	for {
		value, _ := s.sidecarAgentWaits.LoadOrStore(key, &sidecarAgentWaitGroup{key: key})
		group := value.(*sidecarAgentWaitGroup)
		group.Lock()
		if current, _ := s.sidecarAgentWaits.Load(key); current != group {
			group.Unlock()
			continue
		}
		group.sequence++
		wait := &sidecarAgentWait{group: group, ctx: ctx, work: work, sequence: group.sequence}
		group.active++
		group.Unlock()
		return wait
	}
}

func (s *State) finishSidecarAgentWait(wait *sidecarAgentWait, config string, outcome sidecarAgentWaitOutcome) {
	group := wait.group
	group.Lock()
	defer group.Unlock()
	if outcome != sidecarAgentWaitUnqualified {
		wait.config = sidecarAgentWaitConfig{workloadUID: wait.work.GetUID(), config: config}
		wait.outcome = outcome
		if group.latest == nil || group.latest.sequence < wait.sequence {
			group.latest = wait
		}
		if outcome == sidecarAgentWaitSucceeded {
			if group.successful == nil {
				group.successful = make(map[sidecarAgentWaitConfig]struct{})
			}
			group.successful[wait.config] = struct{}{}
		}
	}
	group.active--
	if group.active != 0 {
		return
	}
	latest := group.latest
	if latest != nil && latest.outcome == sidecarAgentWaitFailed {
		if _, successful := group.successful[latest.config]; !successful {
			// New callers for this workload cannot publish until its cleanup finishes.
			s.dropAgentConfig(latest.ctx, latest.work, latest.config.config)
		}
	}
	s.sidecarAgentWaits.CompareAndDelete(group.key, group)
}

func (s *State) waitForSidecarAgent(ctx context.Context, work k8sapi.Workload, name, namespace, config string, failedCreateCh <-chan *events.Event) ([]*AgentSession, error) {
	ticker := time.NewTicker(sidecarPodRetryInterval)
	defer ticker.Stop()
	return s.waitForAgentsMatching(ctx, name, namespace, false, 1, failedCreateCh, &sidecarAgentArrival{
		work: work, config: config, pending: make(map[tunnel.SessionID]*AgentSession), retryCh: ticker.C,
	})
}

func (s *sidecarAgentArrival) apply(ctx context.Context, mm mutator.Map, arrived map[string]*AgentSession, delta cache.Delta[tunnel.SessionID, *AgentSession]) error {
	for id := range delta.Removals {
		delete(s.pending, id)
	}
	var failure error
	for id, agent := range delta.Upserts {
		if err := s.check(ctx, mm, arrived, id, agent); err != nil {
			failure = errors.Join(failure, err)
		}
	}
	if len(arrived) != 0 {
		return nil
	}
	return failure
}

func (s *sidecarAgentArrival) retry(ctx context.Context, mm mutator.Map, arrived map[string]*AgentSession) error {
	var failure error
	for id, agent := range s.pending {
		if err := s.check(ctx, mm, arrived, id, agent); err != nil {
			failure = errors.Join(failure, err)
		}
	}
	if len(arrived) != 0 {
		return nil
	}
	return failure
}

func (s *sidecarAgentArrival) check(ctx context.Context, mm mutator.Map, arrived map[string]*AgentSession, id tunnel.SessionID, agent *AgentSession) error {
	return managerutil.RetryKubeRead(ctx, func() error {
		return s.checkOnce(ctx, mm, arrived, id, agent)
	})
}

func (s *sidecarAgentArrival) checkOnce(ctx context.Context, mm mutator.Map, arrived map[string]*AgentSession, id tunnel.SessionID, agent *AgentSession) error {
	delete(s.pending, id)
	if mm.IsInactive(k8stypes.UID(agent.PodUid)) {
		clog.Debugf(ctx, "Agent %s(%s) is blacklisted", agent.PodName, agent.PodIp)
		return nil
	}
	if agent.PodName == "" || agent.PodUid == "" {
		return nil
	}
	lookupCtx, cancel := context.WithTimeout(ctx, sidecarPodLookupTimeout)
	defer cancel()
	pod, err := k8sapi.GetK8sInterface(lookupCtx).CoreV1().Pods(agent.Namespace).Get(lookupCtx, agent.PodName, meta.GetOptions{})
	if err != nil {
		if pollSidecarLookup(ctx, lookupCtx, err) {
			s.pending[id] = agent
			return nil
		}
		return fmt.Errorf("checking traffic-agent pod %s.%s for the requested configuration: %w", agent.PodName, agent.Namespace, err)
	}
	if string(pod.UID) != agent.PodUid || pod.DeletionTimestamp != nil || pod.Annotations[annotation.Config] != s.config {
		clog.Debugf(ctx, "Agent %s(%s) does not carry the requested configuration on its current physical pod", agent.PodName, agent.PodIp)
		return nil
	}
	owned, err := mutator.PodOwnedByWorkload(lookupCtx, s.work, pod)
	if err != nil {
		if pollSidecarLookup(ctx, lookupCtx, err) {
			s.pending[id] = agent
			return nil
		}
		return fmt.Errorf("checking ownership of traffic-agent pod %s.%s for workload %s: %w", agent.PodName, agent.Namespace, s.work, err)
	}
	if !owned {
		s.pending[id] = agent
		clog.Debugf(ctx, "Agent %s(%s) does not belong to requested workload %s", agent.PodName, agent.PodIp, s.work)
		return nil
	}
	clog.Debugf(ctx, "Agent %s(%s) belongs to workload %s and carries the requested configuration", agent.PodName, agent.PodIp, s.work)
	arrived[agent.PodUid] = agent
	return nil
}

func pollSidecarLookup(ctx, lookupCtx context.Context, err error) bool {
	return !managerutil.IsKubeRateLimitDeadline(err) && (ctx.Err() != nil || lookupCtx.Err() != nil || transientSidecarLookup(err))
}

func (s *State) cachedSidecarAgents(
	ctx context.Context, wl k8sapi.Workload, spec *rpc.InterceptSpec, extended bool, rp agentconfig.ReplacePolicy,
) (*agentconfig.Sidecar, string, []*AgentSession) {
	mm := mutator.GetMap(ctx)
	cfg := mm.Get(wl.GetName(), wl.GetNamespace())
	if cfg == nil || cfg.AgentImage != managerutil.GetAgentImage(ctx) || namesService(spec) && !sidecarClaimsService(cfg, spec) {
		return nil, "", nil
	}
	if enabled, err := checkInterceptAnnotations(ctx, wl); err != nil || !enabled || s.ValidateAgentImage(cfg.AgentImage, extended) != nil {
		return nil, "", nil
	}
	if spec != nil {
		cn, err := interceptConfigContainer(cfg, spec)
		if err != nil || cn.Replace != rp || checkHostNetwork(ctx, wl, cfg, spec, rp) != nil {
			return nil, "", nil
		}
	}
	encoded, err := agentconfig.MarshalTight(cfg)
	if err != nil {
		return nil, "", nil
	}
	pods := mm.VerifiedPods(wl, encoded)
	if len(pods) == 0 || ctx.Err() != nil {
		return cfg, encoded, nil
	}
	matching := s.LoadMatchingAgents(func(_ tunnel.SessionID, a *AgentSession) bool {
		uid := k8stypes.UID(a.PodUid)
		return agentSessionMatches(a, cfg.AgentName, wl.GetNamespace(), false) && a.Kind == string(wl.GetKind()) &&
			a.PodName != "" && pods[uid] == a.PodName && !mm.IsInactive(uid)
	})
	agents := make([]*AgentSession, 0, len(matching))
	for _, a := range matching {
		agents = append(agents, a)
	}
	if len(agents) > 0 {
		clog.Debugf(ctx, "Verified %d traffic-agent sessions for %s from informer cache", len(agents), wl)
		sortAgents(agents)
	}
	return cfg, encoded, agents
}

func transientSidecarLookup(err error) bool {
	var networkError net.Error
	return apierrors.IsNotFound(err) || apierrors.IsTimeout(err) || apierrors.IsServerTimeout(err) ||
		apierrors.IsTooManyRequests(err) || apierrors.IsServiceUnavailable(err) || apierrors.IsInternalError(err) ||
		errors.As(err, &networkError) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

func (s *State) dropAgentConfig(ctx context.Context, wl k8sapi.Workload, expectedConfig string) {
	if wl.GetUID() == "" {
		return
	}
	mm := mutator.GetMap(ctx)
	dropped := false
	_, err := mm.Update(wl.GetName(), wl.GetNamespace(), func(current *agentconfig.Sidecar) (*agentconfig.Sidecar, error) {
		if current == nil {
			return nil, nil
		}
		actualConfig, err := agentconfig.MarshalTight(current)
		if err != nil || actualConfig != expectedConfig {
			return current, err
		}
		// Keep the key locked until the live workload identity is confirmed.
		lookupCtx, cancel := context.WithTimeout(ctx, sidecarWorkLookupTimeout)
		defer cancel()
		live, err := k8sapi.GetWorkload(lookupCtx, wl.GetName(), wl.GetNamespace(), wl.GetKind())
		if err != nil {
			if apierrors.IsNotFound(err) {
				return current, nil
			}
			return current, err
		}
		if live.GetUID() != wl.GetUID() {
			return current, nil
		}
		dropped = true
		return nil, nil
	})
	if err != nil {
		clog.Warnf(ctx, "Keeping traffic-agent configuration after a failed agent wait for %s: %v", wl, err)
		return
	}
	if dropped {
		if err := mm.EvictPodsWithAgentConfig(ctx, wl); err != nil {
			clog.Errorf(ctx, "failed to request removal of agents from %s: %v", wl, err)
		}
	}
}

// Sharing stops at physical verification. Every caller still validates its
// own spec, expands services, checks conflicts and publishes independently.
type sidecarVerificationKey struct {
	uid             k8stypes.UID
	version, config string
}

type sidecarVerification struct {
	done    chan struct{}
	cancel  context.CancelFunc
	waiters int
	agents  []*AgentSession
	outcome sidecarAgentWaitOutcome
	err     error
}

func (s *State) verifyExistingSidecar(ctx context.Context, wait *sidecarAgentWait, sc *agentconfig.Sidecar, config string) ([]*AgentSession, sidecarAgentWaitOutcome, error) {
	wl, g := wait.work, wait.group
	key := sidecarVerificationKey{wl.GetUID(), wl.GetResourceVersion(), config}
	g.Lock()
	call := g.verifying[key]
	if call == nil {
		// The operation belongs to all waiters, not to the first RPC.
		shared, cancel := context.WithTimeout(context.WithoutCancel(ctx), managerutil.GetEnv(ctx).AgentArrivalTimeout)
		call = &sidecarVerification{done: make(chan struct{}), cancel: cancel}
		if g.verifying == nil {
			g.verifying = make(map[sidecarVerificationKey]*sidecarVerification)
		}
		g.verifying[key] = call
		go s.runSidecarVerification(shared, g, key, call, wl, sc)
	}
	call.waiters++
	g.Unlock()

	select {
	case <-ctx.Done():
		g.Lock()
		call.waiters--
		if call.waiters == 0 && g.verifying[key] == call {
			delete(g.verifying, key)
			call.cancel()
		}
		g.Unlock()
		return nil, sidecarAgentWaitUnqualified, ctx.Err()
	case <-call.done:
	}
	if err := ctx.Err(); err != nil {
		return nil, sidecarAgentWaitUnqualified, err
	}
	if call.err != nil {
		return nil, call.outcome, call.err
	}
	if !sameSidecarConfig(ctx, wl, config) {
		return nil, sidecarAgentWaitPreserve, status.Error(codes.Unavailable, "agent configuration changed during verification")
	}
	agents := make([]*AgentSession, 0, len(call.agents))
	for _, a := range call.agents {
		if s.GetAgent(a.sessionID()) == a {
			agents = append(agents, a)
		}
	}
	if len(agents) == 0 {
		return nil, sidecarAgentWaitPreserve, status.Error(codes.Unavailable, "agent session changed during verification")
	}
	return agents, sidecarAgentWaitSucceeded, nil
}

func sameSidecarConfig(ctx context.Context, wl k8sapi.Workload, config string) bool {
	current := mutator.GetMap(ctx).Get(wl.GetName(), wl.GetNamespace())
	if current == nil {
		return false
	}
	encoded, err := agentconfig.MarshalTight(current)
	return err == nil && encoded == config
}

func (s *State) runSidecarVerification(
	ctx context.Context, g *sidecarAgentWaitGroup, key sidecarVerificationKey, call *sidecarVerification, wl k8sapi.Workload, sc *agentconfig.Sidecar,
) {
	defer func() {
		if v := recover(); v != nil {
			clog.Errorf(ctx, "panic verifying sidecar for %s: %v", wl, v)
			call.err = status.Error(codes.Internal, "failed to verify sidecar")
			call.outcome = sidecarAgentWaitPreserve
		}
		g.Lock()
		if g.verifying[key] == call {
			delete(g.verifying, key)
		}
		g.Unlock()
		call.cancel()
		close(call.done)
	}()
	warnings, err := watchSidecarWarnings(ctx, wl)
	switch {
	case err != nil:
		call.err = err
	case !sameSidecarConfig(ctx, wl, key.config):
		call.err = status.Error(codes.Unavailable, "agent configuration changed before verification")
	default:
		call.agents, call.outcome, call.err = s.verifySidecar(ctx, wl, sc, key.config, warnings)
	}
}

func (s *State) verifySidecar(
	ctx context.Context, wl k8sapi.Workload, sc *agentconfig.Sidecar, config string, warnings <-chan *events.Event,
) ([]*AgentSession, sidecarAgentWaitOutcome, error) {
	if err := mutator.GetMap(ctx).EvictPodsWithAgentConfigMismatch(ctx, wl, sc); err != nil {
		clog.Errorf(ctx, "failed to inactivate pods: %v", err)
		return nil, sidecarAgentWaitPreserve, err
	}
	as, err := s.waitForSidecarAgent(ctx, wl, sc.AgentName, sc.Namespace, config, warnings)
	if err != nil {
		if managerutil.IsKubeRateLimitDeadline(err) {
			return nil, sidecarAgentWaitPreserve, err
		}
		return nil, sidecarAgentWaitFailed, err
	}
	sortAgents(as)
	return as, sidecarAgentWaitSucceeded, nil
}

func watchSidecarWarnings(ctx context.Context, wl k8sapi.Workload) (<-chan *events.Event, error) {
	return eventwatch.WatchWarningsMatching(ctx, k8sapi.GetK8sInterface(ctx), wl.GetNamespace(), wl.GetName(), func(e *events.Event) bool {
		return mutator.WarningTargetsWorkload(ctx, wl, e.Regarding)
	})
}
