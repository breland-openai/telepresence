//go:build !linux

package k8s

func machineExchange(fallback exchangeConfig) exchangeConfig { return fallback }
