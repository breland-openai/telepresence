package k8s

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	"golang.org/x/sys/unix"
)

func TestExchangeSettings(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "telepresence")
	require.NoError(t, os.Mkdir(dir, 0o755))
	path := filepath.Join(dir, "token-exchange.json")
	var st unix.Stat_t
	require.NoError(t, unix.Lstat(dir, &st))
	fallback := exchangeConfig{endpoint: "env", namespace: "env"}
	require.Equal(t, fallback, readExchangeFile(path, st.Uid, fallback))
	require.NoError(t, os.WriteFile(path, []byte(`{"url":"https://proxy/clusters/test/telepresence/token","namespace":"manager"}`), 0o644))
	require.Equal(t, "manager", readExchangeFile(path, st.Uid, fallback).namespace)
	require.NoError(t, os.Chmod(path, 0o666))
	bad := readExchangeFile(path, st.Uid, fallback)
	require.True(t, bad.enabled(nil))
	require.Empty(t, bad.namespace)
	require.NoError(t, os.Chmod(path, 0o644))
	require.NoError(t, os.Chmod(dir, 0o777))
	require.Empty(t, readExchangeFile(path, st.Uid, fallback).namespace)
}
