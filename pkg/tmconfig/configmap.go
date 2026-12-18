package tmconfig

import (
	"context"
	"slices"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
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

// ClearProcessedCommands acknowledges only the removals in a delivered snapshot.
// Concurrent appends may have equal or older timestamps due to client clock skew.
func ClearProcessedCommands(ctx context.Context, namespace string, processed AdminCommandList) error {
	type key struct {
		id        string
		timestamp int64
	}
	seen := make(map[key]struct{}, len(processed))
	for _, cmd := range processed {
		if cmd.Name == RemoveIntercept && len(cmd.Args) == 1 {
			seen[key{cmd.Args[0], cmd.Timestamp}] = struct{}{}
		}
	}
	return clearMatching(ctx, namespace, func(cmd AdminCommand) bool {
		if cmd.Name != RemoveIntercept || len(cmd.Args) != 1 {
			return false
		}
		_, ok := seen[key{cmd.Args[0], cmd.Timestamp}]
		return ok
	})
}

func clearMatching(ctx context.Context, namespace string, match func(AdminCommand) bool) error {
	return retry.OnError(retry.DefaultBackoff, func(err error) bool {
		return apierrors.IsConflict(err) || apierrors.IsServiceUnavailable(err) || apierrors.IsTimeout(err) || apierrors.IsServerTimeout(err)
	}, func() error {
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
