package console

import "os"

// How DBTrail was installed on the machine this console runs on (#3612),
// for advice that names a setting to change: the chart's values on
// Kubernetes, .env and docker compose in a container, the history store's
// service on a system install. Unknown is "", where advice stays general.
const (
	installKubernetes = "kubernetes"
	installContainer  = "container"
	installSystem     = "system"
)

// historyStoreOptions is the options file install-server.sh writes for the
// history store it sets up; its presence is what tells a system install.
const historyStoreOptions = "/etc/dbtrail-history/my.cnf"

// installGetenv and installStat are seams for tests.
var (
	installGetenv = os.Getenv
	installStat   = os.Stat
)

// installKind says how DBTrail was installed here. Kubernetes first: the
// kubelet sets KUBERNETES_SERVICE_HOST in every container, and a container
// runtime may also leave its marker file in a pod. A container next: a
// history store options file mounted into one does not make it a system
// install. The options file must be a regular file.
func installKind() string {
	if installGetenv("KUBERNETES_SERVICE_HOST") != "" {
		return installKubernetes
	}
	for _, marker := range []string{"/.dockerenv", "/run/.containerenv"} {
		if _, err := installStat(marker); err == nil {
			return installContainer
		}
	}
	if st, err := installStat(historyStoreOptions); err == nil && st.Mode().IsRegular() {
		return installSystem
	}
	return ""
}
