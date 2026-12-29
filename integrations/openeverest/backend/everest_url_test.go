package main

import "testing"

// TestEverestAPIURL pins where the backend looks for OpenEverest's API: the
// hub installs the plugin into the namespace OpenEverest runs in, which is
// not everest-system on every installation.
func TestEverestAPIURL(t *testing.T) {
	const old = "http://everest.everest-system.svc.cluster.local:8080"
	for _, tc := range []struct {
		name string
		env  map[string]string
		want string
	}{
		{"nothing set", nil, old},
		{"the contract's address wins", map[string]string{
			"OPENEVEREST_URL": "https://openeverest.example.com/", "EVEREST_API_URL": "http://other:1",
			"OPENEVEREST_NAMESPACE": "elsewhere", "EVEREST_SERVICE_HOST": "10.0.0.1", "POD_NAMESPACE": "ns",
		}, "https://openeverest.example.com"},
		{"the plugin's earlier setting still works", map[string]string{
			"EVEREST_API_URL": "http://everest.custom.svc:8080/", "EVEREST_SERVICE_HOST": "10.0.0.1", "POD_NAMESPACE": "ns",
		}, "http://everest.custom.svc:8080"},
		{"alpha.1 and alpha.2, in any namespace: the everest Service beside the plugin", map[string]string{
			"POD_NAMESPACE": "openeverest-system", "EVEREST_SERVICE_HOST": "10.43.0.7", "EVEREST_SERVICE_PORT": "8080",
		}, "http://10.43.0.7:8080"},
		{"the everest Service with no port announced", map[string]string{
			"POD_NAMESPACE": "everest-system", "EVEREST_SERVICE_HOST": "10.43.0.7",
		}, "http://10.43.0.7:8080"},
		{"the namespace OpenEverest runs in, named and the plugin's own: the Service beside it", map[string]string{
			"POD_NAMESPACE": "everest-system", "OPENEVEREST_NAMESPACE": "everest-system", "EVEREST_SERVICE_HOST": "10.43.0.7",
		}, "http://10.43.0.7:8080"},
		{"no everest Service beside the plugin: openeverest-server in its namespace", map[string]string{
			"POD_NAMESPACE": "openeverest-system",
		}, "http://openeverest-server.openeverest-system.svc.cluster.local:8080"},
		{"OpenEverest in another namespace than the plugin", map[string]string{
			"POD_NAMESPACE": "plugins", "OPENEVEREST_NAMESPACE": "openeverest-system", "EVEREST_SERVICE_HOST": "10.43.0.7",
		}, "http://openeverest-server.openeverest-system.svc.cluster.local:8080"},
		{"blank values are not settings", map[string]string{
			"OPENEVEREST_URL": "  ", "OPENEVEREST_NAMESPACE": " ", "POD_NAMESPACE": "ns",
		}, "http://openeverest-server.ns.svc.cluster.local:8080"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, k := range []string{"OPENEVEREST_URL", "EVEREST_API_URL", "OPENEVEREST_NAMESPACE", "EVEREST_SERVICE_HOST", "EVEREST_SERVICE_PORT", "POD_NAMESPACE"} {
				t.Setenv(k, tc.env[k])
			}
			if got := everestAPIURL(); got != tc.want {
				t.Errorf("everestAPIURL() = %q, want %q", got, tc.want)
			}
		})
	}
}
