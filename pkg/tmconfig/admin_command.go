package tmconfig

import (
	"encoding/json/v2"
	"time"

	"sigs.k8s.io/yaml"
)

type CommandName string

const (
	RemoveIntercept CommandName = "removeIntercept"
)

type AdminCommand struct {
	// ReconcileBefore is a manager-local bound on the target of a resynced
	// command. It must never come from the ConfigMap.
	ReconcileBefore time.Time `json:"-"`

	Name CommandName `json:"name"`
	Args []string    `json:"args"`

	// Timestamp expressed as nanoseconds since the Unix epoch.
	Timestamp int64 `json:"timestamp"`
}

type AdminCommandList []AdminCommand

func (l AdminCommandList) MarshalYAML() ([]byte, error) {
	data, err := json.Marshal(l)
	if err != nil {
		return nil, err
	}
	return yaml.JSONToYAML(data)
}

//goland:noinspection GoMixedReceiverTypes
func (l *AdminCommandList) UnmarshalYAML(data []byte) error {
	data, err := yaml.YAMLToJSON(data)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, l)
}
