package mutator

import (
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sTypes "k8s.io/apimachinery/pkg/types"

	"github.com/telepresenceio/telepresence/v2/cmd/traffic/cmd/manager/managerutil"
	"github.com/telepresenceio/telepresence/v2/pkg/agentconfig"
)

func TestPodWatchPreservesDrainingAgent(t *testing.T) {
	tests := []struct {
		name         string
		configure    func(*managerutil.Env, *core.Pod, Map)
		wantInactive bool
	}{
		{
			name: "managed drain preserves existing session",
		},
		{
			name: "unrelated application container is ignored",
			configure: func(_ *managerutil.Env, pod *core.Pod, _ Map) {
				pod.Spec.Containers = append([]core.Container{{Name: "app"}}, pod.Spec.Containers...)
			},
		},
		{
			name: "no traffic agent",
			configure: func(_ *managerutil.Env, pod *core.Pod, _ Map) {
				pod.Spec.Containers = nil
			},
			wantInactive: true,
		},
		{
			name: "different container cannot claim the hook",
			configure: func(_ *managerutil.Env, pod *core.Pod, _ Map) {
				pod.Spec.Containers[0].Name = "another-sidecar"
			},
			wantInactive: true,
		},
		{
			name: "missing lifecycle",
			configure: func(_ *managerutil.Env, pod *core.Pod, _ Map) {
				pod.Spec.Containers[0].Lifecycle = nil
			},
			wantInactive: true,
		},
		{
			name: "missing prestop",
			configure: func(_ *managerutil.Env, pod *core.Pod, _ Map) {
				pod.Spec.Containers[0].Lifecycle.PreStop = nil
			},
			wantInactive: true,
		},
		{
			name: "missing exec",
			configure: func(_ *managerutil.Env, pod *core.Pod, _ Map) {
				pod.Spec.Containers[0].Lifecycle.PreStop.Exec = nil
			},
			wantInactive: true,
		},
		{
			name: "different binary",
			configure: func(_ *managerutil.Env, pod *core.Pod, _ Map) {
				pod.Spec.Containers[0].Lifecycle.PreStop.Exec.Command[0] = "/usr/local/bin/other"
			},
			wantInactive: true,
		},
		{
			name: "different subcommand",
			configure: func(_ *managerutil.Env, pod *core.Pod, _ Map) {
				pod.Spec.Containers[0].Lifecycle.PreStop.Exec.Command[1] = "agent-ready"
			},
			wantInactive: true,
		},
		{
			name: "extra argument",
			configure: func(_ *managerutil.Env, pod *core.Pod, _ Map) {
				pod.Spec.Containers[0].Lifecycle.PreStop.Exec.Command = append(
					pod.Spec.Containers[0].Lifecycle.PreStop.Exec.Command, "unexpected")
			},
			wantInactive: true,
		},
		{
			name: "malformed hook duration",
			configure: func(_ *managerutil.Env, pod *core.Pod, _ Map) {
				pod.Spec.Containers[0].Lifecycle.PreStop.Exec.Command[2] = "invalid"
			},
			wantInactive: true,
		},
		{
			name: "zero hook duration",
			configure: func(_ *managerutil.Env, pod *core.Pod, _ Map) {
				pod.Spec.Containers[0].Lifecycle.PreStop.Exec.Command[2] = "0s"
			},
			wantInactive: true,
		},
		{
			name: "negative hook duration",
			configure: func(_ *managerutil.Env, pod *core.Pod, _ Map) {
				pod.Spec.Containers[0].Lifecycle.PreStop.Exec.Command[2] = "-1s"
			},
			wantInactive: true,
		},
		{
			name: "hook exceeds original termination grace",
			configure: func(_ *managerutil.Env, pod *core.Pod, _ Map) {
				pod.Spec.Containers[0].Lifecycle.PreStop.Exec.Command[2] = "3m"
			},
			wantInactive: true,
		},
		{
			name: "reduced manager timeout preserves existing valid hook",
			configure: func(env *managerutil.Env, _ *core.Pod, _ Map) {
				env.AgentPreStopDrainTimeout = 10 * time.Second
			},
		},
		{
			name: "hook exceeds termination grace reserve",
			configure: func(_ *managerutil.Env, pod *core.Pod, _ Map) {
				pod.Spec.Containers[0].Lifecycle.PreStop.Exec.Command[2] = "26s"
			},
			wantInactive: true,
		},
		{
			name: "disabled manager drain",
			configure: func(env *managerutil.Env, _ *core.Pod, _ Map) {
				env.AgentPreStopDrainTimeout = 0
			},
			wantInactive: true,
		},
		{
			name: "negative manager drain",
			configure: func(env *managerutil.Env, _ *core.Pod, _ Map) {
				env.AgentPreStopDrainTimeout = -time.Second
			},
			wantInactive: true,
		},
		{
			name: "zero pod termination grace",
			configure: func(_ *managerutil.Env, pod *core.Pod, _ Map) {
				pod.Spec.TerminationGracePeriodSeconds = new(int64(0))
			},
			wantInactive: true,
		},
		{
			name: "zero existing deletion grace",
			configure: func(_ *managerutil.Env, pod *core.Pod, _ Map) {
				pod.DeletionGracePeriodSeconds = new(int64(0))
			},
			wantInactive: true,
		},
		{
			name: "manager eviction remains inactive",
			configure: func(_ *managerutil.Env, pod *core.Pod, agentConfigs Map) {
				agentConfigs.Inactivate(pod.UID)
			},
			wantInactive: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := &managerutil.Env{AgentPreStopDrainTimeout: 2 * time.Minute}
			pod := &core.Pod{
				ObjectMeta: meta.ObjectMeta{Name: "echo-agent", Namespace: "default", UID: k8sTypes.UID("echo-agent-uid")},
				Spec: core.PodSpec{
					Containers: []core.Container{{
						Name: agentconfig.ContainerName,
						Lifecycle: &core.Lifecycle{PreStop: &core.LifecycleHandler{Exec: &core.ExecAction{
							Command: []string{"/usr/local/bin/traffic", "agent-drain", "25s"},
						}}},
					}},
				},
			}
			watcher := NewWatcher().(*configWatcher)
			if tt.configure != nil {
				tt.configure(env, pod, watcher)
			}
			ctx := managerutil.WithEnv(t.Context(), env)
			pod.DeletionTimestamp = new(meta.Now())
			watcher.inactivateTerminating(ctx, pod, false)
			if got := watcher.IsInactive(pod.UID); got != tt.wantInactive {
				t.Fatalf("IsInactive(%q) = %v, want %v", pod.UID, got, tt.wantInactive)
			}
		})
	}
}
