// The answer of the plugin backend's GET /api/status.

export interface Check {
  name: string;
  have: string;
  want: string;
  level: 'required' | 'recommended';
  ok: boolean;
  fix?: string;
  // The setting does not exist on this server's version.
  na?: boolean;
}

export interface ServerState {
  id: string;
  name: string;
  state: string;
  last_error?: string;
  since?: string;
  // DBTrail's own fields: a failed capture it retries by itself, and the
  // startup step a pending one is in.
  retrying?: boolean;
  phase?: string;
  phase_detail?: string;
}

export interface StatusResponse {
  provider: string;
  // The instance names no provider at all.
  no_provider?: boolean;
  family: '' | 'mysql' | 'postgres';
  supported: boolean;
  capture: {
    checked: boolean;
    reason?: string;
    // The technical text behind reason (a TLS verification error).
    detail?: string;
    // Not read because the user may not read the connection details.
    not_allowed?: boolean;
    database?: string;
    // OpenEverest publishes no database name: the checks used postgres.
    database_assumed?: boolean;
    ready: boolean;
    checks: Check[];
  };
  dbtrail: {
    configured: boolean;
    family?: string;
    other_family?: boolean;
    other_cluster?: boolean;
    instance_cluster?: string;
    dbtrail_cluster?: string;
    error?: string;
    address?: string;
    primary_address?: string;
    pooler_unknown?: boolean;
    database?: string;
    database_assumed?: boolean;
    other_databases?: string[];
    primary_other_databases?: string[];
    registered: boolean;
    server?: ServerState;
    ambiguous?: boolean;
    candidates?: string[];
    port_line?: string;
  };
}

type PluginFetch = (path: string, init?: RequestInit) => Promise<Response>;

// clusterOf is the OpenEverest cluster an instance lives in, read the way the
// host passes the Instance to a tab: clusterName, else spec.clusterName,
// else the default cluster.
export const clusterOf = (cluster: unknown): string => {
  const text = (v: unknown) => (typeof v === 'string' && v.trim() ? v.trim() : undefined);
  const c = (cluster ?? {}) as { clusterName?: unknown; spec?: { clusterName?: unknown } };
  return text(c.clusterName) ?? text(c.spec?.clusterName) ?? 'main';
};

export const getStatus = async (
  pluginFetch: PluginFetch,
  k8sCluster: string,
  namespace: string,
  instance: string
): Promise<StatusResponse> => {
  const params = new URLSearchParams({ k8sCluster, namespace, instance });
  const response = await pluginFetch(`/api/status?${params}`);
  if (!response.ok) {
    const body = await response.json().catch(() => null);
    throw new Error(body && typeof body.error === 'string' ? body.error : `HTTP ${response.status}`);
  }
  return response.json();
};

// otherFamilyText is what the tab says when the DBTrail the plugin uses
// records the other kind of database. It names only this database's kind:
// someone looking at a PostgreSQL database is not told about MySQL, and the
// other way round.
export const otherFamilyText = (family: StatusResponse['family']): string => {
  const chart =
    family === 'postgres'
      ? "DBTrail's PostgreSQL chart (deploy/helm/dbtrail-postgres)"
      : "DBTrail's chart (deploy/helm/dbtrail)";
  return (
    'This DBTrail installation records a different kind of database. To record this one, install ' +
    `${chart} and set the plugin's dbtrail.url to it.`
  );
};

// notRecordedText is what the tab says when no DBTrail server captures this
// database's address. It may still be recorded under another host name, so
// adding it is not the only way out. primary is set when the published
// address is (or, poolerUnknown, may be) a pgBouncer pooler: DBTrail records
// from the primary behind it, so a server saved with the pooler's address
// would not record.
export interface NotRecordedMore {
  // spec.components could not be read: the published address may be a
  // pgBouncer pooler, so it is not suggested as the address to add.
  poolerUnknown?: boolean;
  // The PostgreSQL database looked up, and the databases DBTrail records
  // instead on the published address (otherDatabases) and on the primary
  // (primaryOtherDatabases), each as the backend found them.
  database?: string;
  databaseAssumed?: boolean;
  otherDatabases?: string[];
  primaryOtherDatabases?: string[];
}

const databasesWord = (dbs: string[]) => `${dbs.length > 1 ? 'databases' : 'database'} ${dbs.join(', ')}`;

export const notRecordedText = (
  address: string | undefined,
  primary?: string,
  more: NotRecordedMore = {}
): string => {
  const published = address ? `the address ${address}` : "this database's address";
  const onPublished = more.database ? (more.otherDatabases ?? []) : [];
  const onPrimary = more.database && primary ? (more.primaryOtherDatabases ?? []) : [];
  let text = '';
  // What DBTrail records instead, on the address it was found on.
  if (onPrimary.length > 0) {
    text += `DBTrail records this database's primary, ${primary}, for ${databasesWord(onPrimary)}; not for ${more.database}. `;
  }
  if (onPublished.length > 0) {
    text += `DBTrail records ${published} for ${databasesWord(onPublished)}; not for ${more.database}. `;
  }
  if (text !== '' && more.databaseAssumed) {
    text += `OpenEverest publishes no database name for this instance, so ${more.database} was assumed. `;
  }
  if (more.poolerUnknown) {
    if (text === '') text = `No DBTrail server records ${published}. `;
    text +=
      'The plugin could not read whether this address is a pgBouncer pooler, and DBTrail records a ' +
      'PostgreSQL database from its primary, not from a pooler: find the primary\'s address before adding it' +
      (primary ? ` (on the Percona operator, ${primary}). ` : '. ');
  } else if (primary) {
    if (text === '') {
      text =
        `No DBTrail server records this database's primary, ${primary}` +
        (address ? `, or the address OpenEverest publishes, ${address}` : '') +
        '. ';
    }
    text +=
      'DBTrail records a PostgreSQL database from its primary, not from the pgBouncer pooler ' +
      'OpenEverest publishes, because logical replication does not go through pgBouncer. ' +
      `Add it with the primary's address (${primary}). `;
  } else if (text === '') {
    text = `No DBTrail server records ${published}. `;
  }
  return (
    text +
    'It may be recorded under another host name for the same database: an IP address, another cluster ' +
    "domain, or a single node of it. Check DBTrail's server list (dbtrail server list in the DBTrail pod) " +
    'before adding it with dbtrail server add.'
  );
};

// poolerUnknownText is the warning when a Percona PostgreSQL instance's
// spec.components could not be read.
export const poolerUnknownText =
  "This instance's spec.components could not be read, so the tab cannot tell whether the address " +
  'OpenEverest publishes is a pgBouncer pooler or the primary. The plugin log says what it could not read.';

// otherClusterText names both clusters and the setting that sets DBTrail's.
export const otherClusterText = (instanceCluster?: string, dbtrailCluster?: string): string =>
  `Not recorded here: this database runs in the OpenEverest cluster ${instanceCluster || '(unknown)'}, ` +
  `and the DBTrail this plugin uses runs in ${dbtrailCluster || '(unknown)'} ` +
  "(the plugin's dbtrail.k8sCluster setting). DBTrail reaches databases of its own cluster only.";

// noProviderText is the tab on an instance that names no provider.
export const noProviderText =
  'The instance reports no provider (its spec.providerRef.name is empty), so the tab cannot tell what kind of ' +
  'database it is. The plugin log has the instance name.';

// ambiguousText is what the tab says when it cannot tell which saved server
// records this database: several match, or one does by a host name whose
// namespace is unknown.
export const ambiguousText = (candidates: string[]): string =>
  candidates.length > 1
    ? `More than one DBTrail server may record this database (${candidates.join(', ')}), so this tab ` +
      "does not say which one does, or show its state. Check them in DBTrail's server list."
    : `The DBTrail server ${candidates[0] ?? ''} may record this database: it was saved with a host name ` +
      "that names no namespace, and DBTrail's namespace is not set in the plugin (dbtrail.namespace). " +
      "This tab does not show its state. Check it in DBTrail's server list.";

// unsupportedText is what the tab says on a database DBTrail does not record.
export const unsupportedText = (provider: string): string =>
  `DBTrail does not record this kind of database (provider ${provider || 'unknown'}).`;

// stateWords says a capture state in words, and whether it is healthy.
// The fields are DBTrail's MonitorStatus: a failed capture with retrying is
// retried by DBTrail; without it, it waits for a manual start. phase names
// the startup step a pending capture is in.
export const stateWords = (
  state: string,
  retrying = false,
  phase = '',
  phaseDetail = ''
): { text: string; good: boolean } => {
  switch (state) {
    case 'running':
      return { text: 'Capturing', good: true };
    case 'pending':
      if (phase === 'resume_cleanup_waiting') {
        return {
          text:
            'Starting, waiting for an earlier cleanup on the index server to end' +
            (phaseDetail ? ` (${phaseDetail})` : ''),
          good: false,
        };
      }
      if (phase === 'resume_cleanup') {
        return { text: 'Starting: removing events a replay would index twice', good: true };
      }
      return { text: phase ? `Starting (${phase})` : 'Starting', good: true };
    case 'failed':
      return retrying
        ? { text: 'Failing, DBTrail retries by itself', good: false }
        : { text: 'Stopped after a failure: it needs a manual start in DBTrail', good: false };
    case 'stopped':
      return { text: 'Stopped', good: false };
    case 'stalled':
      return { text: 'Stalled: no progress for minutes', good: false };
    case 'lost_position':
      return { text: 'Lost its place in the log: part of the history is missing', good: false };
    default:
      return { text: state || 'Unknown', good: false };
  }
};
