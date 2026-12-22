package consoleapp

// The web interface's registration token (console.Config.RegistrationToken):
// a credential a program sends as a Bearer to add a database inside the same
// Kubernetes cluster, start its capture and change the login it is captured
// with, on GET and POST /api/servers, POST /api/servers/{id}/source-login and
// POST /api/servers/{id}/monitor/start only. Read like the history token
// (history_token.go): environment or file, never a flag, with the charts'
// registration-token.off file beside the file. dbtrail.cnf sets the same two
// names (console-registration-token, console-registration-token-file).
const (
	registrationTokenEnv     = "BINTRAIL_CONSOLE_REGISTRATION_TOKEN"
	registrationTokenFileEnv = "BINTRAIL_CONSOLE_REGISTRATION_TOKEN_FILE"
)

// registrationTokenSpec is the registration token. Its same-as codes may
// also name history-token: the charts' registration-check step compares the
// two.
var registrationTokenSpec = optionalToken{
	env:     registrationTokenEnv,
	fileEnv: registrationTokenFileEnv,
	cnfKey:  "console-registration-token",
	key:     "registration-token",
	word:    "registration",
	name:    "registration token",
	offKeys: append(append([]string(nil), historyOffKeys...), "history-token"),
}

// resolveRegistrationToken is resolveHistoryToken for the registration
// token: a value that cannot be used is logged at Error and the token is
// off; it never stops the process, which may also be capturing.
func resolveRegistrationToken() (token, source, problem string) {
	return registrationTokenSpec.resolve()
}
