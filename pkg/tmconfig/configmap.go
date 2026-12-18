package tmconfig

import (
	"context"
	"slices"
	"strings"
	"time"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilnet "k8s.io/apimachinery/pkg/util/net"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/retry"

	"github.com/telepresenceio/telepresence/v2/pkg/agentconfig"
	"github.com/telepresenceio/telepresence/v2/pkg/k8sapi"
)

const (
	ClientConfigFileName            = "client.yaml"
	AgentEnvConfigFileName          = "agent-env.yaml"
	AdminCommandsFileName           = "admin-commands.yaml"
	NamespaceSelectorConfigFileName = "namespace-selector.yaml"
	AgentStateFileName              = "agent-state.yaml"
	CfgConfigMapName                = agentconfig.ManagerAppName
)

func ReadConfig(ctx context.Context, namespace string) (*core.ConfigMap, error) {
	api := k8sapi.GetK8sInterface(ctx).CoreV1()
	return api.ConfigMaps(namespace).Get(ctx, CfgConfigMapName, meta.GetOptions{})
}

func UpdateConfig(ctx context.Context, cm *core.ConfigMap) (*core.ConfigMap, error) {
	api := k8sapi.GetK8sInterface(ctx).CoreV1()
	return api.ConfigMaps(cm.Namespace).Update(ctx, cm, meta.UpdateOptions{})
}

// AddCommand adds a command to the configmap.
func AddCommand(ctx context.Context, namespace string, command AdminCommand) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		cm, err := ReadConfig(ctx, namespace)
		if err != nil {
			return err
		}
		data := []byte(cm.Data[AdminCommandsFileName])
		commands := make(AdminCommandList, 0, 1+len(data))
		if len(data) > 0 {
			err = commands.UnmarshalYAML(data)
			if err != nil {
				return err
			}
		}
		commands = append(commands, command)
		data, err = commands.MarshalYAML()
		if err != nil {
			return err
		}
		if cm.Data == nil {
			cm.Data = make(map[string]string)
		}
		cm.Data[AdminCommandsFileName] = string(data)
		_, err = UpdateConfig(ctx, cm)
		return err
	})
}

// ClearCommands removes all commands older than, or equal to, the given time.
func ClearCommands(ctx context.Context, namespace string, olderThan int64) error {
	return clearMatching(ctx, namespace, func(command AdminCommand) bool { return command.Timestamp <= olderThan })
}

// RemovalKey identifies an exact removeIntercept request across overlapping snapshots.
type RemovalKey struct {
	id        string
	timestamp int64
}

// RemovalKey returns false for other commands and malformed removal requests.
func (c AdminCommand) RemovalKey() (RemovalKey, bool) {
	if c.Name != RemoveIntercept || len(c.Args) != 1 || c.Timestamp <= 0 {
		return RemovalKey{}, false
	}
	session, name, ok := strings.Cut(c.Args[0], ":")
	if !ok || session == "" || name == "" || strings.ContainsAny(c.Args[0], " \t\r\n") || strings.Contains(name, ":") {
		return RemovalKey{}, false
	}
	return RemovalKey{c.Args[0], c.Timestamp}, true
}

// ClearProcessedCommands retries only the acknowledgement. There may never be
// another watch event after a failed update. Each retry reads the current object.
func ClearProcessedCommands(ctx context.Context, namespace string, processed map[RemovalKey]bool) error {
	match := func(cmd AdminCommand) bool {
		key, ok := cmd.RemovalKey()
		return ok && processed[key]
	}
	delay := wait.Backoff{Duration: 50 * time.Millisecond, Factor: 2, Jitter: 0.2, Steps: 10, Cap: 15 * time.Second}
	for ctx.Err() == nil {
		err := clearMatching(ctx, namespace, match)
		if err == nil || !retryableAcknowledgement(err) {
			return err
		}
		d := delay.Step()
		if seconds, ok := apierrors.SuggestsClientDelay(err); ok {
			d = max(d, time.Duration(seconds)*time.Second)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(d):
		}
	}
	return ctx.Err()
}

func retryableAcknowledgement(err error) bool {
	return apierrors.IsConflict(err) || apierrors.IsTooManyRequests(err) || apierrors.IsServiceUnavailable(err) || apierrors.IsInternalError(err) ||
		apierrors.IsTimeout(err) || apierrors.IsServerTimeout(err) || utilnet.IsTimeout(err) ||
		utilnet.IsConnectionReset(err) || utilnet.IsConnectionRefused(err) || utilnet.IsProbableEOF(err)
}

func clearMatching(ctx context.Context, namespace string, match func(AdminCommand) bool) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		cm, err := ReadConfig(ctx, namespace)
		if err != nil {
			return err
		}
		data := []byte(cm.Data[AdminCommandsFileName])
		if len(data) == 0 {
			return nil
		}
		var commands AdminCommandList
		err = commands.UnmarshalYAML(data)
		if err != nil {
			return err
		}
		szBefore := len(commands)
		commands = slices.DeleteFunc(commands, match)
		if len(commands) == szBefore {
			return nil
		}
		data, err = commands.MarshalYAML()
		if err != nil {
			return err
		}
		cm.Data[AdminCommandsFileName] = string(data)
		_, err = UpdateConfig(ctx, cm)
		return err
	})
}
