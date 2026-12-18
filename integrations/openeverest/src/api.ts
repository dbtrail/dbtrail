// The answer of the plugin backend's GET /api/status.

export interface Check {
  name: string;
  have: string;
  want: string;
  level: 'required' | 'recommended';
  ok: boolean;
  fix?: string;
}

export interface StatusResponse {
  provider: string;
  family: '' | 'mysql' | 'postgres';
  supported: boolean;
  capture: {
    checked: boolean;
    reason?: string;
    // The technical text behind reason (a TLS verification error).
    detail?: string;
    database?: string;
    ready: boolean;
    checks: Check[];
  };
  dbtrail: {
    configured: boolean;
    family?: string;
    other_family?: boolean;
    other_cluster?: boolean;
    error?: string;
    address?: string;
    primary_address?: string;
    registered: boolean;
    server?: {
      id: string;
      name: string;
      state: string;
      last_error?: string;
      since?: string;
    };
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
// address is a pgBouncer pooler: DBTrail records from the primary behind it,
// so a server saved with the pooler's address would not record.
export const notRecordedText = (address: string | undefined, primary?: string): string =>
  (primary
    ? `No DBTrail server records this database's primary, ${primary}` +
      (address ? `, or the address OpenEverest publishes, ${address}` : '') +
      '. DBTrail records a PostgreSQL database from its primary, not from the pgBouncer pooler ' +
      'OpenEverest publishes, because logical replication does not go through pgBouncer. ' +
      `Add it with the primary's address (${primary}). `
    : `No DBTrail server records ${address ? `the address ${address}` : "this database's address"}. `) +
  'It may be recorded under another host name for the same database: an IP address, another cluster ' +
  'domain, or a single node of it. Check DBTrail\'s server list (dbtrail server list in the DBTrail pod) ' +
  'before adding it with dbtrail server add.';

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
export const stateWords = (state: string): { text: string; good: boolean } => {
  switch (state) {
    case 'running':
      return { text: 'Capturing', good: true };
    case 'pending':
      return { text: 'Starting', good: true };
    case 'stopped':
      return { text: 'Stopped', good: false };
    case 'stalled':
      return { text: 'Stalled: no progress for minutes', good: false };
    case 'lost_position':
      return { text: 'Lost its place in the log: part of the history is missing', good: false };
    case 'failed':
      return { text: 'Failing, retrying', good: false };
    default:
      return { text: state || 'Unknown', good: false };
  }
};

// The "Create DBTrail's user" button: the plan the backend shows before the
// click (SQL with masked passwords) and the answer after it.
export interface LoginPlan {
  key: string;
  secret: string;
  action: 'create' | 'complete' | 'nothing' | 'rotate';
  exists: boolean;
  in_secret: boolean;
  rotate: boolean;
  sql: string;
  digest: string;
  command: string;
  notes?: string[];
  done?: string;
}

const instanceQuery = (k8sCluster: string, namespace: string, instance: string) =>
  new URLSearchParams({ k8sCluster, namespace, instance });

const failure = async (response: Response) => {
  const body = await response.json().catch(() => null);
  return new Error(body && typeof body.error === 'string' ? body.error : `HTTP ${response.status}`);
};

// splitSchemas reads the schemas field: names separated by commas or spaces.
export const splitSchemas = (text: string): string[] =>
  text
    .split(/[\s,]+/)
    .map((s) => s.trim())
    .filter((s) => s !== '');

export const getLoginPlan = async (
  pluginFetch: PluginFetch,
  k8sCluster: string,
  namespace: string,
  instance: string,
  schemas: string[],
  rotate: boolean,
  rotateUnkept = false
): Promise<LoginPlan> => {
  const params = instanceQuery(k8sCluster, namespace, instance);
  params.set('schemas', schemas.join(','));
  if (rotate) params.set('rotate', '1');
  if (rotateUnkept) params.set('rotate_unkept', '1');
  const response = await pluginFetch(`/api/logins?${params}`);
  if (!response.ok) throw await failure(response);
  return response.json();
};

export const runLoginPlan = async (
  pluginFetch: PluginFetch,
  k8sCluster: string,
  namespace: string,
  instance: string,
  schemas: string[],
  plan: LoginPlan,
  rotateUnkept = false
): Promise<LoginPlan> => {
  const response = await pluginFetch(`/api/logins?${instanceQuery(k8sCluster, namespace, instance)}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ schemas, rotate: plan.rotate, rotate_unkept: rotateUnkept, confirm: plan.digest }),
  });
  if (!response.ok) throw await failure(response);
  return response.json();
};
