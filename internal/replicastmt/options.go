package replicastmt

import "strings"

// valueKind is the shape of an option's value in MySQL's grammar. The
// grammar is strict: SOURCE_PORT='3306' is a syntax error on MySQL 8.4 and
// MariaDB 11.4 (verified), so a number in quotes is one here too.
type valueKind int

const (
	kString       valueKind = iota // 'text'
	kNumber                        // 3306, 30.5
	kStringOrNull                  // 'text' or NULL
	kWord                          // one of a fixed set of words
	kWordOrString                  // one of a fixed set of words, or 'text'
	kUser                          // 'user'@'host', 'user' or NULL
	kList                          // ( item, ... )
)

func (k valueKind) what() string {
	switch k {
	case kString:
		return "a quoted string"
	case kNumber:
		return "a number, not in quotes"
	case kStringOrNull:
		return "a quoted string or NULL"
	case kWord:
		return "one of its keywords"
	case kWordOrString:
		return "one of its keywords or a quoted string"
	case kUser:
		return "an account ('user'@'host') or NULL"
	}
	return "a list in parentheses"
}

// optionDef is one option of CHANGE REPLICATION SOURCE TO / CHANGE MASTER TO.
type optionDef struct {
	// name is the canonical keyword: MySQL 8.0.23+'s for the options both
	// vocabularies have, the one keyword otherwise.
	name string
	// alias is the old MASTER_ keyword, "" when there is none.
	alias string
	kind  valueKind
	words map[string]bool
}

func words(ws ...string) map[string]bool {
	m := map[string]bool{}
	for _, w := range ws {
		m[w] = true
	}
	return m
}

// optionDefs lists MySQL 8.0/8.4's options and MariaDB's. What each means to
// DBTrail (used, ignored with a warning, refused) is the caller's business.
var optionDefs = []*optionDef{
	{name: "SOURCE_HOST", alias: "MASTER_HOST", kind: kString},
	{name: "SOURCE_USER", alias: "MASTER_USER", kind: kString},
	{name: "SOURCE_PASSWORD", alias: "MASTER_PASSWORD", kind: kString},
	{name: "SOURCE_PORT", alias: "MASTER_PORT", kind: kNumber},
	{name: "SOURCE_BIND", alias: "MASTER_BIND", kind: kString},
	{name: "SOURCE_CONNECT_RETRY", alias: "MASTER_CONNECT_RETRY", kind: kNumber},
	{name: "SOURCE_RETRY_COUNT", alias: "MASTER_RETRY_COUNT", kind: kNumber},
	{name: "SOURCE_DELAY", alias: "MASTER_DELAY", kind: kNumber},
	{name: "SOURCE_HEARTBEAT_PERIOD", alias: "MASTER_HEARTBEAT_PERIOD", kind: kNumber},
	{name: "SOURCE_LOG_FILE", alias: "MASTER_LOG_FILE", kind: kString},
	{name: "SOURCE_LOG_POS", alias: "MASTER_LOG_POS", kind: kNumber},
	{name: "SOURCE_AUTO_POSITION", alias: "MASTER_AUTO_POSITION", kind: kNumber},
	{name: "SOURCE_SSL", alias: "MASTER_SSL", kind: kNumber},
	{name: "SOURCE_SSL_CA", alias: "MASTER_SSL_CA", kind: kString},
	{name: "SOURCE_SSL_CAPATH", alias: "MASTER_SSL_CAPATH", kind: kString},
	{name: "SOURCE_SSL_CERT", alias: "MASTER_SSL_CERT", kind: kString},
	{name: "SOURCE_SSL_CRL", alias: "MASTER_SSL_CRL", kind: kString},
	{name: "SOURCE_SSL_CRLPATH", alias: "MASTER_SSL_CRLPATH", kind: kString},
	{name: "SOURCE_SSL_KEY", alias: "MASTER_SSL_KEY", kind: kString},
	{name: "SOURCE_SSL_CIPHER", alias: "MASTER_SSL_CIPHER", kind: kString},
	{name: "SOURCE_SSL_VERIFY_SERVER_CERT", alias: "MASTER_SSL_VERIFY_SERVER_CERT", kind: kNumber},
	{name: "SOURCE_TLS_VERSION", alias: "MASTER_TLS_VERSION", kind: kString},
	{name: "SOURCE_TLS_CIPHERSUITES", alias: "MASTER_TLS_CIPHERSUITES", kind: kStringOrNull},
	{name: "SOURCE_PUBLIC_KEY_PATH", alias: "MASTER_PUBLIC_KEY_PATH", kind: kString},
	{name: "GET_SOURCE_PUBLIC_KEY", alias: "GET_MASTER_PUBLIC_KEY", kind: kNumber},
	{name: "SOURCE_COMPRESSION_ALGORITHMS", alias: "MASTER_COMPRESSION_ALGORITHMS", kind: kString},
	{name: "SOURCE_ZSTD_COMPRESSION_LEVEL", alias: "MASTER_ZSTD_COMPRESSION_LEVEL", kind: kNumber},
	{name: "SOURCE_CONNECTION_AUTO_FAILOVER", alias: "MASTER_CONNECTION_AUTO_FAILOVER", kind: kNumber},
	// One keyword in both vocabularies.
	{name: "RELAY_LOG_FILE", kind: kString},
	{name: "RELAY_LOG_POS", kind: kNumber},
	{name: "IGNORE_SERVER_IDS", kind: kList},
	{name: "PRIVILEGE_CHECKS_USER", kind: kUser},
	{name: "REQUIRE_ROW_FORMAT", kind: kNumber},
	{name: "REQUIRE_TABLE_PRIMARY_KEY_CHECK", kind: kWord, words: words("stream", "on", "off", "generate")},
	{name: "ASSIGN_GTIDS_TO_ANONYMOUS_TRANSACTIONS", kind: kWordOrString, words: words("off", "local")},
	{name: "GTID_ONLY", kind: kNumber},
	{name: "NETWORK_NAMESPACE", kind: kString},
	// MariaDB's own.
	{name: "MASTER_USE_GTID", kind: kWord, words: words("slave_pos", "current_pos", "no")},
	{name: "MASTER_DEMOTE_TO_SLAVE", kind: kNumber},
	{name: "DO_DOMAIN_IDS", kind: kList},
	{name: "IGNORE_DOMAIN_IDS", kind: kList},
}

var optionIndex = func() map[string]*optionDef {
	m := map[string]*optionDef{}
	for _, d := range optionDefs {
		m[strings.ToLower(d.name)] = d
		if d.alias != "" {
			m[strings.ToLower(d.alias)] = d
		}
	}
	return m
}()

// optionByName finds an option by either of its keywords, lower-cased.
func optionByName(word string) *optionDef { return optionIndex[word] }
