package console

import (
	"errors"
	"fmt"
	"net/http"
)

// The codes of the answers of PUT /api/servers/{id}/route: a word a program
// decides by, beside the sentence a person reads. Every caller gets them.
const (
	codeBootServer       = "boot_server"
	codeUnknownServer    = "unknown_server"
	codeNoSource         = "no_source"
	codeSourceUnreadable = "source_unreadable"
	codeRegistryReadOnly = "registry_read_only"
	codeSaveFailed       = "save_failed"
	codeBodyTooLarge     = "body_too_large"
	codeBodyUnreadable   = "body_unreadable"
	codeInvalidBody      = "invalid_body"
	// The forwarding user path of PUT /api/servers/{id}/route.
	codeForwardingLoginFailed = "forwarding_login_failed"
	codeInvalidForwardingUser = "invalid_forwarding_user"
	codeServerChanged         = "server_changed"
	// The registration token's 403 for a route it may not call (auth.go).
	reasonRegistrationTokenRoute = "registration_token_route"
)

const registrationBodyUnreadableMessage = "the request body could not be read"

// registrationSaveFailedMessage is the registration token's sentence for a
// 500: the real error goes to the log, since it can name the source or a
// setting.
const registrationSaveFailedMessage = "the answer could not be saved; the reason is in the DBTrail service's log"

// registrationCaptureWarning stands, in the answer to the registration
// token, for any warning DBTrail has about the capture account: the warning
// itself names the role and can carry the driver's error text, which the
// short view of a server keeps from this token.
const registrationCaptureWarning = "DBTrail could not confirm that the account it captures with is limited to what the copy needs; a person with full access sees why when saving this setting in the web interface"

// registrationForwarding says, from the saved entry, what the ports do with
// it after the answer yes, in words that name no account and no address:
// "capture_account", "forwarding_user" (an account of its own is used
// instead) or "off", with why when off.
func registrationForwarding(e ServerEntry) (state, note string) {
	if !e.IsPostgres() {
		if e.RouteDSN != "" {
			return "forwarding_user", "the port forwards with this server's own forwarding user"
		}
		return "off", "the MySQL port does not forward with the capture account; it forwards only with a forwarding user of the server's own"
	}
	t := pgForwardTargetOf(e)
	switch {
	case t.CaptureAccount:
		return "capture_account", ""
	case t.DSN != "":
		return "forwarding_user", "the port forwards with this server's own forwarding user, not the capture account"
	case t.Refused == PGRouteRefusedUnreadable:
		return "off", "the forwarding account saved on this server cannot be read"
	}
	return "off", "the source address is not one the port can forward with as the capture account"
}

// writeRouteBodyError is writeBodyDecodeError with a code, for PUT
// /api/servers/{id}/route.
func writeRouteBodyError(w http.ResponseWriter, err error) {
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		writeJSONErrorCode(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("request body too large (limit %d bytes)", tooLarge.Limit), codeBodyTooLarge)
		return
	}
	writeJSONErrorCode(w, http.StatusBadRequest, "invalid JSON body: "+err.Error(), codeInvalidBody)
}

// registryErrCode is the code of a registry error that registryErrStatus
// maps.
func registryErrCode(err error) string {
	switch {
	case errors.Is(err, ErrRegistryReadOnly):
		return codeRegistryReadOnly
	case errors.Is(err, ErrUnknownServer):
		return codeUnknownServer
	}
	return codeSaveFailed
}
