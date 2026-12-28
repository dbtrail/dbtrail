package consoleapp

import (
	"fmt"
	"os"
)

// Inside a Kubernetes pod (#3556), the lines the port prints for this
// machine do not work: port connect needs a client the image does not have,
// and 127.0.0.1 is the pod itself. What works is a client pod that reaches
// the port's Service. The Helm charts tell the console container its
// namespace and that Service (BINTRAIL_K8S_NAMESPACE, BINTRAIL_K8S_PORT_HOST);
// a pod made some other way gets placeholders.

const (
	k8sNamespaceEnv = "BINTRAIL_K8S_NAMESPACE"
	k8sPortHostEnv  = "BINTRAIL_K8S_PORT_HOST"
)

// inKubernetes says whether this runs in a Kubernetes pod: the kubelet sets
// KUBERNETES_SERVICE_HOST in every container.
func inKubernetes() bool { return os.Getenv("KUBERNETES_SERVICE_HOST") != "" }

// k8sTarget is the namespace and the port's Service, from the chart, with
// placeholders for what it did not say.
func k8sTarget(defaultHost string) (ns, host string) {
	ns, host = os.Getenv(k8sNamespaceEnv), os.Getenv(k8sPortHostEnv)
	if ns == "" {
		ns = "<namespace>"
	}
	if host == "" {
		host = defaultHost
	}
	return ns, host
}

// k8sPasswordNote is said under a client pod's line: the client asks for the
// password before kubectl is attached to the terminal, so its question never
// shows. What is typed before kubectl's "If you don't see a command prompt"
// notice is echoed by the terminal and still sent to the client (a password
// typed then and again after the notice is sent twice), and an Enter pressed
// at that notice is an empty password that ends the session (recorded with
// kubectl 1.34.2, psql 17 and mysql 8.4.9). The OpenEverest plugin's tab says
// the same (integrations/openeverest, TestTabTextsMatchDBTrail).
const k8sPasswordNote = "Type nothing while the client's pod starts: what you type then shows on screen and is still sent to the client. When kubectl prints \"If you don't see a command prompt, try pressing enter.\", do not press Enter: that sends an empty password and ends the session. Type the password, which does not show, then press Enter; the client never shows its own password question."

// k8sMySQLLine is the client pod for the MySQL port, as user (with @copy, the
// copy alone, as the guide does for reports).
func k8sMySQLLine(user string) string {
	ns, host := k8sTarget("<release>-mysql")
	return fmt.Sprintf("kubectl -n %s run client --rm -it --image=mysql:8.4.9 -- mysql -h %s -P 3309 -u %s@copy -p", ns, host, user)
}

// k8sPGLine is the client pod for the PostgreSQL port, on database db.
func k8sPGLine(db string) string {
	ns, host := k8sTarget("<release>-postgres")
	return fmt.Sprintf("kubectl -n %s run psql --rm -it --image=postgres:17 -- psql \"host=%s port=5433 dbname=%s user=%s sslmode=require\"", ns, host, db, pgPortUser)
}

// k8sMySQLBlock is what to print instead of the port connect and mysql lines
// inside a pod, for user (whose says who that user is).
func k8sMySQLBlock(user, whose string) string {
	return fmt.Sprintf("From a pod of the cluster, the user is %s (%s@copy, as here, for the copy alone):\n\n  %s\n\n%s\n", whose, user, k8sMySQLLine(user), k8sPasswordNote)
}

// k8sPGBlock is k8sMySQLBlock for the PostgreSQL port.
func k8sPGBlock(db string) string {
	return fmt.Sprintf("From a pod of the cluster:\n\n  %s\n\n%s\n", k8sPGLine(db), k8sPasswordNote)
}
