package golden

import (
	"strings"
	"testing"
)

// TestAuthModeDefault asserts that a render with no authentication mode set
// yields a permissive traffic-manager without the x509 listener or its
// kube-system RoleBinding.
func TestAuthModeDefault(t *testing.T) {
	out := renderChart(t, map[string]any{})
	if !rendered(out, statefulsetTpl) {
		t.Fatalf("%s did not render", statefulsetTpl)
	}
	if v := parseEnv(out[statefulsetTpl])["AUTHENTICATION_MODE"]; v != "permissive" {
		t.Errorf("AUTHENTICATION_MODE = %q, want permissive", v)
	}
	if hasX509Listener(out[statefulsetTpl]) {
		t.Errorf("%s: authx509 container port rendered under default values", statefulsetTpl)
	}
	if rendered(out, x509Tpl) {
		t.Errorf("%s rendered under default values", x509Tpl)
	}
}

// TestAuthModeExplicitOverrides asserts that an explicit mode replaces the
// default and that enforcing enables the x509 listener and RoleBinding.
func TestAuthModeExplicitOverrides(t *testing.T) {
	for _, mode := range []string{"enforcing", "disabled"} {
		t.Run(mode, func(t *testing.T) {
			out := renderChart(t, map[string]any{
				"security": map[string]any{"authentication": map[string]any{"mode": mode}},
			})
			if v := parseEnv(out[statefulsetTpl])["AUTHENTICATION_MODE"]; v != mode {
				t.Errorf("AUTHENTICATION_MODE = %q, want %q", v, mode)
			}
			enforcing := mode == "enforcing"
			if got := hasX509Listener(out[statefulsetTpl]); got != enforcing {
				t.Errorf("%s: authx509 container port rendered=%t under %s", statefulsetTpl, got, mode)
			}
			if got := rendered(out, x509Tpl); got != enforcing {
				t.Errorf("%s rendered=%t under %s", x509Tpl, got, mode)
			}
		})
	}
}

func hasX509Listener(statefulset string) bool {
	return len(statefulset) > 0 && strings.Contains(statefulset, "name: authx509")
}
