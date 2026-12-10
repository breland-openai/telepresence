package k8s

import (
	"encoding/json/v2"
	"errors"
	"os"
	"path/filepath"

	"golang.org/x/sys/unix"
)

// Read the same settings in both daemon processes, independent of sudo's
// environment policy. A present but unsafe file must not fall back to env.
func machineExchange(fallback exchangeConfig) exchangeConfig {
	return readExchangeFile("/etc/telepresence/token-exchange.json", 0, fallback)
}

func readExchangeFile(path string, owner uint32, fallback exchangeConfig) exchangeConfig {
	invalid := exchangeConfig{endpoint: "invalid"}
	var st unix.Stat_t
	if err := unix.Lstat(path, &st); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fallback
		}
		return invalid
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Uid != owner || st.Mode&0o022 != 0 || st.Size > 4096 {
		return invalid
	}
	for _, dir := range []string{filepath.Dir(path), filepath.Dir(filepath.Dir(path))} {
		if unix.Lstat(dir, &st) != nil || st.Mode&unix.S_IFMT != unix.S_IFDIR || st.Uid != owner || st.Mode&0o022 != 0 {
			return invalid
		}
	}
	var cfg struct {
		URL       string `json:"url"`
		Namespace string `json:"namespace"`
	}
	data, err := os.ReadFile(path)
	if err != nil || json.Unmarshal(data, &cfg, json.RejectUnknownMembers(true)) != nil || cfg.URL == "" || cfg.Namespace == "" {
		return invalid
	}
	return exchangeConfig{endpoint: cfg.URL, namespace: cfg.Namespace}
}
