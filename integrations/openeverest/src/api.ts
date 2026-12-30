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
  // Not judged: the database it lives in is not known.
  unchecked?: boolean;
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
  // MySQL and MariaDB: DBTrail saves no list of databases, so it records
  // every one; else schemas, the list.
  records_every?: boolean;
  schemas?: string[];
  // The name in the saved list the plugin cannot read, quoted.
  schemas_unread?: string;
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
    // OpenEverest publishes no database name and DBTrail did not say which of
    // its servers records the instance (its list could not be read, or several
    // may): the checks that live in one database were not judged.
    database_unknown?: boolean;
    // With database_unknown: the one DBTrail server that records the instance
    // and does not say which database it records. Left out when DBTrail did
    // not say which server records it.
    database_unsaid_by?: string;
    ready: boolean;
    // Not ready only because of checks that were not judged.
    incomplete?: boolean;
    checks: Check[];
  };
  // The History view's setting: the plugin has a history token, or why the
  // one it was given is not used.
  history?: HistoryState;
  // What the Turn on DBTrail button needs.
  turn_on?: TurnOnState;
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
    other_databases?: string[];
    primary_other_databases?: string[];
    registered: boolean;
    server?: ServerState;
    // The account DBTrail connects to the database with now. An older
    // plugin does not send it.
    source_user?: string;
    ambiguous?: boolean;
    candidates?: string[];
    // The state of the copy reports read, for the one server that records
    // this database. port_line comes only once the copy is ready (or when
    // its state is not known, as before the plugin read it).
    copy?: CopyState;
    port_line?: string;
    // Beside port_line: the command that prints the port's password from
    // DBTrail's Secret.
    port_password_command?: string;
    // The line would come, but a name in it or in the password command
    // holds a character a terminal does not show as itself: neither comes,
    // and the tab says why (portLineLeftOut).
    port_line_left_out?: boolean;
    // Why DBTrail's PostgreSQL port does not serve this server.
    port_refused?: string;
    // DBTrail's port for SQL clients is turned off: no port_line comes, and
    // port_refused says so and names the command that turns it on.
    port_off?: boolean;
    // What is left before DBTrail's PostgreSQL port serves that server, and
    // whether the tab offers the Allow forwarding button for it.
    reports?: ForwardOffer;
  };
}

// CopyState is the copy reports read: none (DBTrail records the database and
// holds no copy), reading, ready, failed or unknown (DBTrail did not say).
// Another state is a newer plugin's, and reads as unknown.
export interface CopyState {
  state: string;
  // DBTrail's progress line while it reads.
  line?: string;
  // Why the read failed, or why the state is not known: the plugin's words,
  // never DBTrail's error, which can name a table.
  reason?: string;
  // The command that takes the full read in the DBTrail pod.
  command?: string;
  // While a read runs or after one failed: an earlier copy is there, which
  // reports keep reading (earlier), or whether one is is not known
  // (earlier_unknown). earlier_checked: DBTrail read its snapshot folders,
  // so earlier is a fact, true or false; without it, earlier comes from
  // DBTrail's history of copy jobs, which only says a run once left a copy.
  earlier?: boolean;
  earlier_checked?: boolean;
  earlier_unknown?: boolean;
  // DBTrail refuses full reads: they are turned off where it starts.
  reads_off?: boolean;
  // How many tables the last read left out of the copy.
  left_out?: number;
}

type PluginFetch = (path: string, init?: RequestInit) => Promise<Response>;

// placeholderNote names the placeholders the backend puts in a command for
// what the plugin does not know of DBTrail, each once even when several
// commands have it; "" when there are none.
export const placeholderNote = (...commands: string[]): string => {
  const namespace = commands.some((c) => c.includes('<namespace>'));
  const release = commands.some((c) => c.includes('<release>'));
  if (namespace && release) {
    return "Replace <namespace> with DBTrail's namespace and <release> with the name of DBTrail's Helm release.";
  }
  if (namespace) return "Replace <namespace> with DBTrail's namespace.";
  if (release) return "Replace <release> with the name of DBTrail's Helm release.";
  return '';
};

// copyChip is the label of the Reports row.
export const copyChip = (c: CopyState): { label: string; color: 'success' | 'info' | 'warning' | 'error' | 'default' } => {
  switch (c.state) {
    case 'ready':
      return { label: 'Ready', color: 'success' };
    case 'reading':
      return { label: 'Reading the database', color: 'info' };
    case 'none':
      return { label: 'Not prepared', color: 'warning' };
    case 'failed':
      return { label: 'Failed', color: 'error' };
  }
  return { label: 'Not known', color: 'default' };
};

// runInWords is the full-read command said in words, for a backend that sent
// none: it leaves the command out when a name the command needs holds a
// character a terminal or a page does not show as itself (a line break, an
// escape, a bidi override), so the words say why instead of naming it.
const runInWords =
  "dbtrail snapshot run with this server's name in the DBTrail pod. The server's name, DBTrail's namespace or its release holds a character the tab does not put in a command.";

// CopyParagraph is one paragraph of the Reports row. command: the backend's
// command (kubectl exec into DBTrail's pod) that the paragraph's words lead
// to, drawn as the backend sent it in a box of its own with a Copy button.
// It is a value of its own, never read back out of the words.
export interface CopyParagraph {
  text: string;
  command?: string;
}

// copyText is what the Reports row says, one paragraph per entry, without
// the commands (copyParagraphs has them).
export const copyText = (c: CopyState, portRefused = false): string[] => copyParagraphs(c, portRefused).map((p) => p.text);

// copyParagraphs is what the Reports row says, one paragraph per entry.
// portRefused: DBTrail's PostgreSQL port does not serve this server, so the
// row neither promises a connection line nor says that reports read a copy:
// the notice below it says they cannot yet.
export const copyParagraphs = (c: CopyState, portRefused = false): CopyParagraph[] => {
  const t = (...texts: string[]): CopyParagraph[] => texts.map((text) => ({ text }));
  // lead ends in "run"; the backend's command follows it, and the names it
  // could not know are said after it. A backend that sent none gets the
  // command as words (runInWords).
  const run = (lead: string): CopyParagraph[] => {
    if (!c.command) return t(`${lead} ${runInWords}`);
    const note = placeholderNote(c.command);
    return [{ text: `${lead}:`, command: c.command }, ...(note ? t(note) : [])];
  };
  const reason = c.reason ? ` ${c.reason}` : '';
  // DBTrail found the copy in its snapshot folders (earlier_checked), or
  // only its history names one: that proves a run once left a copy, not
  // that it is still there.
  const earlier = c.earlier_checked
    ? portRefused
      ? "A copy is in DBTrail's snapshot folder."
      : "A copy is in DBTrail's snapshot folder, and reports read it."
    : portRefused
      ? 'An earlier run left a copy.'
      : "An earlier run left a copy. Reports read it while it is in DBTrail's snapshot folder.";
  // No history record of an earlier copy: one made from the command line
  // leaves none, so this is said whenever the history names none. Not when
  // DBTrail read its folders and found no copy.
  const ifWorked = portRefused || c.earlier_checked ? [] : t('If reports worked before this read, they still read the earlier copy.');
  switch (c.state) {
    case 'ready':
      return t(
        portRefused ? "DBTrail's copy of this database is ready." : "Reports are ready: they read DBTrail's copy of this database.",
        ...(c.reason ? [c.reason] : [])
      );
    case 'reading': {
      const out = c.earlier
        ? [`DBTrail is reading the database again. ${earlier}`]
        : [
            'DBTrail is reading the whole database into the copy that reports read.' +
              (portRefused ? '' : ' The command that connects to it shows here when the read ends.'),
          ];
      if (c.line) out.push(`Progress: ${c.line}`);
      return c.earlier ? t(...out) : [...t(...out), ...ifWorked];
    }
    case 'none':
      return [
        ...t(
          'Reports need a first full read of this database into DBTrail\'s copy. ' +
            'It reads every table DBTrail records once, and loads the database while it runs.'
        ),
        ...(c.reads_off
          ? t('Full reads are turned off where DBTrail starts, so DBTrail refuses one now. Turn them on there and restart DBTrail.')
          : run('In this version the tab does not start it. To start it, run')),
      ];
    case 'failed':
      if (c.earlier) {
        return [
          ...t(`DBTrail's last full read failed. ${earlier}${reason}`),
          ...run('If DBTrail started this read on its own, that copy may not get updates until a full read works. To start one now, run'),
        ];
      }
      return [...run(`DBTrail's last full read of this database failed.${reason} To try again, run`), ...ifWorked];
  }
  return t(`The plugin could not tell whether reports are ready.${reason}`);
};

// databaseUnknownText is the notice over the PostgreSQL checks when the
// database DBTrail records is not known (database_unknown). unsaidBy: the one
// DBTrail server that records the instance and does not say its database;
// without it, DBTrail did not say which of its servers records the instance.
export const databaseUnknownText = (unsaidBy?: string): string =>
  'OpenEverest publishes no database name for this instance, and ' +
  (unsaidBy
    ? `DBTrail's server ${unsaidBy}, which records it, does not say which database it records, `
    : 'DBTrail did not say which of its servers records it (the DBTrail card says why), ') +
  'so the plugin does not know which database DBTrail records. ' +
  'The publication and the REPLICA IDENTITY of its tables live in one database, so they were not checked. ' +
  'The settings of the whole server were.';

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

// The History view: one database's recent changes, read by the plugin from
// DBTrail with its history token, and the SQL that undoes some of them.

export interface HistoryState {
  configured: boolean;
  problem?: string;
}

// One column of a row image. value is the column's JSON exactly as DBTrail
// wrote it, as text: a number larger than 2^53 read as a number would be
// rounded, and the tab would show another value.
export interface HistoryColumn {
  name: string;
  value: string;
}

export interface HistoryEvent {
  event_timestamp: string;
  // DBTrail's name for the event, `<RFC 3339 time>|<event id>`.
  anchor: string;
  schema_name: string;
  table_name: string;
  event_type: string;
  pk_values: string;
  changed_columns: string[] | null;
  row_before: HistoryColumn[] | null;
  row_after: HistoryColumn[] | null;
  // PostgreSQL only: "key_only" when the earlier row holds only its key,
  // and the later row's columns PostgreSQL did not resend.
  before_image?: string;
  unchanged_columns?: string[];
}

export interface HistoryPage {
  server: string;
  // The DBTrail server the list was read from; an undo sends it back.
  server_id: string;
  family: string;
  events: HistoryEvent[];
  has_more: boolean;
  next_before?: string;
  warnings?: string[];
  notes?: string[];
}

export interface UndoResponse {
  sql: string;
  changes: number;
  statement_count: number;
  warnings?: string[];
  notes?: string[];
}

export type EventType = '' | 'INSERT' | 'UPDATE' | 'DELETE';

// The filters as the user typed them; since and until are the browser's
// datetime-local values, in the user's own time zone.
export interface HistoryFilters {
  schema: string;
  table: string;
  eventType: EventType;
  since: string;
  until: string;
}

export const emptyFilters: HistoryFilters = { schema: '', table: '', eventType: '', since: '', until: '' };

// The most changes one undo script covers; the backend refuses more.
export const MAX_UNDO = 20;

// localTime turns a datetime-local value into an RFC 3339 time in UTC.
// An empty value is no filter; a value that is not a time is an error, not a
// filter silently dropped.
export const localTime = (field: string, value: string): string => {
  if (!value.trim()) return '';
  const d = new Date(value);
  if (Number.isNaN(d.getTime())) throw new Error(`${field} is not a time`);
  return d.toISOString().replace(/\.000Z$/, 'Z');
};

export interface InstanceRef {
  k8sCluster: string;
  namespace: string;
  instance: string;
}

export const historyParams = (ref: InstanceRef, f: HistoryFilters, before?: string): URLSearchParams => {
  const p = new URLSearchParams({ k8sCluster: ref.k8sCluster, namespace: ref.namespace, instance: ref.instance });
  const schema = f.schema.trim();
  const table = f.table.trim();
  if (schema) p.set('schema', schema);
  if (table) p.set('table', table);
  if (f.eventType) p.set('event_type', f.eventType);
  const since = localTime('From', f.since);
  const until = localTime('To', f.until);
  if (since) p.set('since', since);
  if (until) p.set('until', until);
  if (before) p.set('before', before);
  return p;
};

const failure = async (response: Response): Promise<Error> => {
  const body = await response.json().catch(() => null);
  return new Error(body && typeof body.error === 'string' ? body.error : `HTTP ${response.status}`);
};

export const getHistory = async (
  pluginFetch: PluginFetch,
  ref: InstanceRef,
  f: HistoryFilters,
  before?: string
): Promise<HistoryPage> => {
  const response = await pluginFetch(`/api/history/events?${historyParams(ref, f, before)}`);
  if (!response.ok) throw await failure(response);
  return response.json();
};

// generateUndo asks for the SQL that undoes events, listed from the DBTrail
// server serverId.
export const generateUndo = async (
  pluginFetch: PluginFetch,
  ref: InstanceRef,
  serverId: string,
  events: HistoryEvent[]
): Promise<UndoResponse> => {
  const params = new URLSearchParams({ k8sCluster: ref.k8sCluster, namespace: ref.namespace, instance: ref.instance });
  const response = await pluginFetch(`/api/history/undo?${params}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      server_id: serverId,
      events: events.map((e) => ({
        anchor: e.anchor,
        schema: e.schema_name,
        table: e.table_name,
        pk_values: e.pk_values ?? '',
      })),
    }),
  });
  if (!response.ok) throw await failure(response);
  return response.json();
};

// anchorTime is when the change happened, from its anchor (which carries its
// zone, unlike event_timestamp), in the user's local time.
export const anchorTime = (anchor: string): string => {
  const d = new Date(anchor.split('|')[0]);
  return Number.isNaN(d.getTime()) ? anchor : d.toLocaleString();
};

// historySetupSteps is what the History view shows when the plugin has no
// history token. It names no kind of database: it is the same for all.
export const historySetupSteps: string[] = [
  "Copy DBTrail's history token into the plugin's namespace, through a pipe so it never appears on a command line: " +
    "kubectl -n <dbtrail-namespace> get secret <dbtrail-release> -o jsonpath='{.data.history-token}' | base64 -d " +
    '| kubectl -n everest-system create secret generic dbtrail-history --from-file=history-token=/dev/stdin',
  'Upgrade the plugin with --set dbtrail.historyTokenSecret.name=dbtrail-history.',
  "Read the plugin's README first: anyone holding that token can read the change history of every database DBTrail records.",
];

export const historyNotSetUpText =
  'The History view is not set up: the plugin has no DBTrail history token. Without it, the plugin reads only whether ' +
  'DBTrail records this database.';

// undoNoteText goes above every undo script.
export const undoNoteText =
  'Nothing was run. This is the SQL that would undo the selected changes, newest first, each change in its own ' +
  'transaction. Undoing an older change can overwrite later changes to that row, or match no row and change nothing ' +
  '(0 rows affected). To undo several changes to one row, use Restore in the DBTrail console. If one transaction fails, the ones above it are already applied. Check the table before ' +
  'running the rest again. Review it, and run it yourself on the database only if it is what you want.';

// rowKey names the row a change is to. Changes without a row key (a table
// without a primary key) count as one row per table: they may be to one row.
export const rowKey = (e: HistoryEvent): string => `${e.schema_name}\u0000${e.table_name}\u0000${e.pk_values ?? ''}`;

// sameRowText is said next to the changes that cannot be selected because
// another change to their row is.
export const sameRowText =
  'One change per row: a change to a row that already has a selected change cannot be selected (changes without ' +
  'a row key count as one row per table). To undo several changes to one row in the right order, use Restore in ' +
  'the DBTrail console.';

// pressShowText is said when the filters were edited and not applied.
export const pressShowText = 'Press Show to apply';

// anchorParts splits an anchor into its whole seconds (in milliseconds),
// the digits below the second, and the event id, so two anchors compare in the
// order DBTrail lists them. null when it is not an anchor.
const anchorParts = (anchor: string): { ms: number; frac: string; id: string } | null => {
  const bar = anchor.lastIndexOf('|');
  if (bar < 0) return null;
  const m = /^(.*?)(?:\.(\d+))?(Z|[+-]\d\d:\d\d)$/.exec(anchor.slice(0, bar));
  const id = anchor.slice(bar + 1);
  if (!m || !/^\d+$/.test(id)) return null;
  const ms = Date.parse(m[1] + m[3]);
  if (Number.isNaN(ms)) return null;
  return { ms, frac: (m[2] ?? '').padEnd(9, '0'), id: id.replace(/^0+(?=\d)/, '') };
};

// isNewer says whether the change named a was recorded after the one named
// b. An anchor that cannot be read counts as newer: the warning it leads to
// is better shown once too often than missed.
export const isNewer = (a: string, b: string): boolean => {
  const x = anchorParts(a);
  const y = anchorParts(b);
  if (!x || !y) return true;
  if (x.ms !== y.ms) return x.ms > y.ms;
  if (x.frac !== y.frac) return x.frac > y.frac;
  if (x.id.length !== y.id.length) return x.id.length > y.id.length;
  return x.id > y.id;
};

// newerChangeText warns that undoing selected also undoes newer, a later
// change to the same row that is in the list and not selected.
export const newerChangeText = (selected: HistoryEvent, newer: HistoryEvent): string => {
  const table = `${selected.schema_name}.${selected.table_name}`;
  const row = selected.pk_values
    ? `the row of ${table} with key ${selected.pk_values}`
    : `a row of ${table} (the table has no row key, so it may be the selected change's row)`;
  return (
    `The list shows a newer change to ${row} (${anchorTime(newer.anchor)}, ${newer.event_type}) that is not selected. ` +
    `Undoing the selected change from ${anchorTime(selected.anchor)} can overwrite the newer change, or match no row and ` +
    'change nothing (0 rows affected). To undo both, use Restore in the DBTrail console.'
  );
};

// newerChanges lists the warnings for every selected change that a newer,
// unselected change to its row in the loaded list would be undone with.
export const newerChanges = (listed: HistoryEvent[], selected: HistoryEvent[]): string[] => {
  const picked = new Set(selected.map((e) => e.anchor));
  const out: string[] = [];
  for (const s of selected) {
    const newer = listed.filter(
      (e) => !picked.has(e.anchor) && rowKey(e) === rowKey(s) && isNewer(e.anchor, s.anchor)
    );
    for (const n of newer) out.push(newerChangeText(s, n));
  }
  return out;
};

// keyOnlyText explains an earlier row that holds only its key (PostgreSQL,
// a table whose REPLICA IDENTITY is not FULL).
export const keyOnlyText =
  'Only the key of the earlier row was recorded: the table does not keep its other columns for replication ' +
  '(REPLICA IDENTITY is not FULL).';

// Turn on DBTrail: one click adds the database to DBTrail and starts
// recording it, through the plugin's registration token.

export interface TurnOnState {
  configured: boolean;
  problem?: string;
  // Why this user may not turn DBTrail on for this database, added already
  // or not: OpenEverest does not let them update it.
  not_allowed?: string;
  // Why this database cannot be added from the tab.
  refusal?: string;
  // What DBTrail would connect with and to. The password is never sent here.
  account?: string;
  address?: string;
  // PostgreSQL: the slot DBTrail creates there, and the publication it needs.
  slot?: string;
  publication?: string;
  // The databases the tab offers to record, for a database DBTrail does not
  // have yet: on MySQL and MariaDB the ones DBTrail's list names, all chosen
  // at first; on PostgreSQL, when OpenEverest publishes no database name, the
  // ones to choose one from, each with its slot. databases_left_out are the
  // instance's databases whose names DBTrail's list cannot hold, each with
  // why; they come with a refusal too when they are all there is.
  databases?: OfferedDatabase[];
  databases_left_out?: LeftOutDatabase[];
}

export interface LeftOutDatabase {
  name: string;
  // not_utf8, empty, line_break, comma, control, edge_space or too_long.
  reason: string;
}

export interface OfferedDatabase {
  name: string;
  slot?: string;
}

export interface FailedCheck {
  name: string;
  detail?: string;
  remediation?: string;
}

export interface TurnOnResponse {
  started: boolean;
  already_on?: boolean;
  added: boolean;
  // The click named databases, but DBTrail had the server already, so it
  // records the ones saved in it.
  choice_unused?: boolean;
  server: string;
  state?: string;
  checks?: FailedCheck[];
  fix_block?: string;
  fix_notes?: string[];
  // What DBTrail's checks warned about, started or not.
  warnings?: FailedCheck[];
  // The first full read of the copy, as a command ready to paste.
  snapshot_command?: string;
}

// turnOnLostText is a click whose answer is not the plugin's: DBTrail may
// have done it all.
export const turnOnLostText =
  'The answer to the click did not arrive. DBTrail may have added this database and started recording it: ' +
  'the state above says whether it did. It is safe to press Turn on DBTrail again.';

export const turnOnDeniedText = (status: number): string =>
  `The request to turn on DBTrail was refused (HTTP ${status}). Your OpenEverest session may have ended, or you may not have access.`;

// turnOn sends the click with the databases chosen. The plugin checks them
// against the instance, and reads them only for a database DBTrail does not
// have yet.
export const turnOn = async (pluginFetch: PluginFetch, ref: InstanceRef, databases: string[]): Promise<TurnOnResponse> => {
  const params = new URLSearchParams({ k8sCluster: ref.k8sCluster, namespace: ref.namespace, instance: ref.instance });
  let response: Response;
  try {
    response = await pluginFetch(`/api/turn-on?${params}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ databases }),
    });
  } catch {
    throw new Error(turnOnLostText);
  }
  const body = await response.json().catch(() => null);
  if (response.ok) {
    if (typeof body?.started === 'boolean') return body;
    throw new Error(turnOnLostText);
  }
  if (typeof body?.error === 'string' && body.error) throw new Error(body.error);
  // Not the plugin's own answer: something in front of it.
  if (response.status === 401 || response.status === 403) throw new Error(turnOnDeniedText(response.status));
  throw new Error(`${turnOnLostText} (HTTP ${response.status})`);
};

// turnOnOffer is what the DBTrail card shows about the button: 'add' for a
// database DBTrail does not have, 'start' for one it has and does not record
// (stopped, or failed with no retry of its own), 'not-allowed', 'refused' and
// 'off' for a
// line that says why there is no button, and 'none' when the card already
// says what is wrong, or nothing is.
export const turnOnOffer = (status: StatusResponse): 'add' | 'start' | 'not-allowed' | 'refused' | 'off' | 'none' => {
  const d = status.dbtrail;
  const t = status.turn_on;
  if (!t || !status.supported || !d.configured || d.other_family || d.other_cluster || d.ambiguous || d.error) return 'none';
  let offer: 'add' | 'start' = 'add';
  if (d.registered) {
    const s = d.server;
    if (!s || !(s.state === 'stopped' || (s.state === 'failed' && !s.retrying))) return 'none';
    offer = 'start';
  }
  if (!t.configured) return 'off';
  if (t.not_allowed) return 'not-allowed';
  if (offer === 'start') return 'start';
  if (t.refusal) return 'refused';
  return t.account ? 'add' : 'none';
};

export const turnOnOffText = (problem?: string): string =>
  problem
    ? `Turn on DBTrail is off: ${problem}.`
    : 'To add this database from here, set dbtrail.registrationTokenSecret in the plugin (see its README).';

export const turnOnNotAllowedText = (why: string): string => `You cannot turn on DBTrail for this database: ${why}.`;

export const turnOnRefusedText = (refusal: string): string => `This database cannot be added from here: ${refusal}.`;

// turnOnFirstChoice is what the database list starts with: every database on
// MySQL and MariaDB, the only one on PostgreSQL when there is one, else none.
export const turnOnFirstChoice = (status: StatusResponse): string[] => {
  const dbs = (status.turn_on?.databases ?? []).map((d) => d.name);
  if (status.family === 'postgres') return dbs.length === 1 ? dbs : [];
  return dbs;
};

// turnOnPickLabel names the database list.
export const turnOnPickLabel = (family: string): string =>
  family === 'postgres'
    ? 'The database DBTrail records. DBTrail records one database per server.'
    : 'The databases DBTrail records';

// leftOutWhy says why DBTrail's list cannot hold a name, for each reason
// the plugin gives. A reason this tab does not know is said as it came.
const leftOutWhy = (reason: string, family: string): string =>
  ({
    comma: 'a comma',
    line_break: 'a line break',
    control: 'a control character such as a tab',
    edge_space: 'a space at the start or the end',
    empty: 'an empty name',
    too_long: family === 'postgres' ? 'longer than 63 bytes' : 'longer than 64 characters',
    not_utf8: 'not valid UTF-8, shown here with \uFFFD in place of the bytes that are not',
  })[reason] ?? reason;

// turnOnLeftOutText names the databases the list leaves out, and why.
export const turnOnLeftOutText = (left: LeftOutDatabase[], family: string): string =>
  `Not offered, because DBTrail's list of databases cannot hold the name as it is: ${left
    .map((d) => `${JSON.stringify(d.name)} (${leftOutWhy(d.reason, family)})`)
    .join(', ')}. Rename one to record it.`;

// turnOnSent is what a click sends: the databases chosen that the tab offers
// now (the status is read again while the dialog is open), one at most on
// PostgreSQL. What is shown, sent and confirmed is this one value.
export const turnOnSent = (status: StatusResponse, chosen: string[]): string[] => {
  const offered = (status.turn_on?.databases ?? []).map((d) => d.name);
  const sent = chosen.filter((n, i) => offered.includes(n) && chosen.indexOf(n) === i);
  return status.family === 'postgres' ? sent.slice(0, 1) : sent;
};

// recordedDatabasesText says which databases DBTrail records on a MySQL or
// MariaDB server, that one created later is not, or that the saved list
// holds a name the plugin cannot read. null on PostgreSQL. Only a capture
// that runs records: in any other state the sentence says what the list is
// for once it does, not that something is recorded now (#3782).
export const recordedDatabasesText = (family: string, server: ServerState): string | null => {
  if (family === 'postgres') return null;
  const records = server.state === 'running' ? 'DBTrail records' : 'Once its capture runs, DBTrail records';
  if (server.records_every) {
    return `${records} every database of this server, those created later too.`;
  }
  if (server.schemas_unread) {
    return (
      `DBTrail's saved list of databases for this server holds a name the plugin cannot read as a database: ${server.schemas_unread}. ` +
      'So this tab does not say which databases DBTrail records: look at the server in DBTrail.'
    );
  }
  if (!server.schemas?.length) return null;
  return (
    `${records} ${server.schemas.length === 1 ? 'the database' : 'the databases'} ${server.schemas.join(', ')}, and no other. ` +
    'A database created later is not recorded. Adding a database to this list is not done from this tab yet.'
  );
};

// turnOnConfirmText is what the user reads before the click that does it:
// which account DBTrail connects with, and that it keeps the password. Each
// line is one paragraph. chosen are the databases chosen in the list.
export const turnOnConfirmText = (status: StatusResponse, offer: 'add' | 'start', chosen: string[] = []): string[] => {
  const t = status.turn_on;
  if (offer === 'start') {
    const server = status.dbtrail.server;
    return [
      // DBTrail answers the same for both, so the text names both.
      server?.state === 'stopped'
        ? `DBTrail has this database as ${server.name}, and its capture is stopped: somebody stopped it, or it never started. This starts it again.`
        : `DBTrail has this database as ${server?.name ?? ''}, and stopped retrying its capture after it failed. This starts it again.`,
      'DBTrail checks the database first, and connects with the address, account, password and TLS mode already saved in it.',
    ];
  }
  const lines = [
    `DBTrail will connect to ${t?.address} with the account ${t?.account}, the one OpenEverest publishes for this database, ` +
      'and will keep its password. The plugin does not store it.',
    "It connects over TLS only, and does not check the server's certificate.",
  ];
  const offered = t?.databases ?? [];
  if (status.family === 'postgres') {
    const picked = offered.length ? offered.find((d) => d.name === chosen[0]) : undefined;
    const slot = offered.length ? picked?.slot : t?.slot;
    lines.push(
      (picked
        ? `DBTrail records the database ${picked.name}, and creates the replication slot ${slot} on it. `
        : slot
          ? `DBTrail creates the replication slot ${slot} on the database. `
          : 'Choose the database DBTrail records below: DBTrail creates a replication slot named after it. ') +
        `The publication ${t?.publication} must already exist${offered.length ? ' in that database' : ''}: DBTrail does not create it. ` +
        'If this database is already saved in DBTrail under another address, start it there instead: both would use the same slot.'
    );
  } else if (offered.length) {
    lines.push(
      'DBTrail records only the databases chosen below. A database created later is not recorded.'
    );
  }
  lines.push('It then checks the database and records its changes from that moment on.');
  return lines;
};

// turnOnIsOn: an already_on capture that records, or is about to.
export const turnOnIsOn = (r: TurnOnResponse): boolean => r.state === 'running' || r.state === 'pending';

// choiceUnusedText ends a click that found the server saved already: the
// databases chosen in the dialog were not sent to DBTrail.
const choiceUnusedText =
  ' DBTrail had this database already, added by another click or by hand, so the databases chosen here were not used: it records the ones saved in it.';

// captureRoleWarning is the name of DBTrail's warning about the rights of the
// account it connects with on PostgreSQL (captureRoleCheck in the core's
// internal/pgstreamrun, whose test pins it). Its remedy creates a role by
// hand, which DBTrail's own login does from this tab.
export const captureRoleWarning = 'Power of the user DBTrail connects with';

// ownLoginFirstText goes before DBTrail's warnings when one of them is about
// the account DBTrail connects with and the tab offers DBTrail's own login:
// the tab's own way comes before the commands the warning offers for it.
export const ownLoginFirstText =
  "For the warning about the user DBTrail connects with, use DBTrail's own login, below on this tab: it creates a login with only " +
  'what DBTrail reads and makes DBTrail connect with it. The commands in that warning do the same by hand, and are not needed then.';

// ownLoginFirst: whether ownLoginFirstText is said for these warnings.
export const ownLoginFirst = (warnings: FailedCheck[], ownLogin: boolean): boolean =>
  ownLogin && warnings.some((w) => w.name === captureRoleWarning);

// turnOnResultText says how a click ended, for the three ways it can.
// commandAbove: the Reports row above the result shows the same full-read
// command now, so the result points at it and does not show it a second time.
export const turnOnResultText = (r: TurnOnResponse, commandAbove = false): string => {
  if (r.started) {
    return (
      (r.warnings?.length
        ? `DBTrail is starting to record this database as ${r.server}, and its checks gave the warnings below: ` +
          'a table they name may be left out of the history. '
        : `DBTrail's checks passed and it is starting to record this database as ${r.server}. `) +
      'The state above says how that goes.' +
      (r.choice_unused ? choiceUnusedText : '') +
      // The command itself is not in these words: TurnOnResult draws
      // r.snapshot_command after them, in a box of its own, as the Reports
      // row does.
      (r.snapshot_command && commandAbove
        ? ' The copy that reports read needs a first full read, which this does not take: the Reports row above has the command for it.'
        : r.snapshot_command
        ? ' The copy that reports read needs a first full read, which this does not take. To take it, run:'
        : ' The copy that reports read needs a first full read, which this does not take: ' +
          `run ${runInWords}`)
    );
  }
  if (r.already_on) {
    // The plugin answers already_on to a failed capture only when DBTrail
    // retries it by itself.
    return (
      (turnOnIsOn(r)
        ? `DBTrail already has this database as ${r.server} and its capture is on: nothing was changed.`
        : `DBTrail already has this database as ${r.server}, and nothing was changed. Its capture: ${stateWords(r.state ?? '', true).text}.`) +
      (r.choice_unused ? choiceUnusedText : '')
    );
  }
  return (
    (r.added ? `The database was added to DBTrail as ${r.server}, but it is not being recorded: ` : `DBTrail has this database as ${r.server}, and it is not being recorded: `) +
    'the checks below failed. Fix them on the database and press Turn on DBTrail again.' +
    (r.choice_unused ? choiceUnusedText : '')
  );
};

// Allow forwarding: on PostgreSQL, DBTrail's port answers for a server only
// once it may send to the database what the copy does not answer. The plugin
// allows that for DBTrail's own login, never for the account OpenEverest
// publishes.

// ForwardOffer is what the status says about it. button: the tab offers
// Allow forwarding (the plugin has a registration token and the user may
// update the database in OpenEverest). forward: a click lets DBTrail's port
// forward as DBTrail's own login. needs_own_login: DBTrail connects with
// another account, so DBTrail's own login comes first.
export interface ForwardOffer {
  button?: boolean;
  forward?: boolean;
  needs_own_login?: boolean;
  // With needs_own_login: that other account is the one OpenEverest
  // publishes. Left out for an account made by hand.
  published_account?: boolean;
}

// ForwardResult is how a click of Allow forwarding went. forward is one of
// on, nothing, needs_own_login, refused, old_dbtrail, maybe.
export interface ForwardResult {
  server: string;
  forward?: string;
  forward_note?: string;
  forward_warning?: string;
  // With forward needs_own_login: DBTrail connected with the account
  // OpenEverest publishes.
  published_account?: boolean;
}

const asSentence = (s: string): string =>
  /[.!?]$/.test(s.trim()) ? s.trim() : `${s.trim()}.`;

// forwardResultText says how the click went, as what happened then: it
// stays on screen, under the time of the click, while the card above it says
// what the port does now. A word this tab does not know is a newer plugin's,
// and is said as not known.
export const forwardResultText = (r: ForwardResult): string => {
  const note = r.forward_note ? ` ${asSentence(r.forward_note)}` : "";
  switch (r.forward) {
    case "on":
      return (
        "DBTrail saved that its PostgreSQL port may send to the database, as DBTrail's own login, what the copy does not answer: " +
        "reads only, and only of tables of the copy." +
        (r.forward_warning?.trim()
          ? ` DBTrail warned about that login: ${asSentence(r.forward_warning)}`
          : "")
      );
    case "nothing":
      return "There was nothing to allow: DBTrail's port answered for this database already, or forwarded with an account of the server's own.";
    case "needs_own_login":
      return (
        (r.published_account
          ? "DBTrail connected with the account OpenEverest publishes, which can do everything, so the plugin did not let the port use it. "
          : "DBTrail connected with an account that is not the login the plugin created, so the plugin did not let the port use it: " +
            "from this tab it allows that only for the login it created. ") +
        "Create DBTrail's own login below: the plugin then lets the port send to the database, as that login, what the copy does not answer."
      );
    case "old_dbtrail":
      return (
        "DBTrail did not let the plugin allow its PostgreSQL port to forward for this database, " +
        "so this DBTrail is older than this plugin. Upgrade DBTrail and its chart."
      );
    case "maybe":
      return (
        `DBTrail's answer about its PostgreSQL port did not arrive, so DBTrail may or may not have saved the permission.${note} ` +
        "The card above shows whether the port answers for this database."
      );
    case "refused":
      return `DBTrail did not let its PostgreSQL port forward as DBTrail's own login.${note}`;
  }
  return "The plugin answered about DBTrail's PostgreSQL port with a word this tab does not know. Reload the tab.";
};

// forwardResultGood: DBTrail saved the yes and warned about nothing, or
// there was nothing to do. A yes with DBTrail's warning (it could not check
// what the login may do) was saved unchecked, so it is a warning.
export const forwardResultGood = (r: ForwardResult): boolean =>
  (r.forward === "on" && !r.forward_warning?.trim()) || r.forward === "nothing";

// forwardOfferText is what the button's confirmation says a click does.
export const forwardOfferText =
  "DBTrail's PostgreSQL port is allowed to send to the database, as DBTrail's own login, what the copy does not answer: " +
  "reads only, and only of tables of the copy. The port answers for this database only then.";

// forwardPortText is what the tab adds under DBTrail's reason for a port
// that does not serve the server: what to do from this tab.
export const forwardPortText = (o?: ForwardOffer): string => {
  if (o?.needs_own_login) {
    return (
      "From this tab: create DBTrail's own login below first. The plugin then lets the port send to the database, as that login, " +
      "what the copy does not answer. " +
      (o.published_account
        ? "It does not allow that for the account OpenEverest publishes, which can do everything."
        : "From this tab it allows that only for the login the plugin created, not for the account DBTrail connects with now.")
    );
  }
  if (o?.forward && o.button)
    return "From this tab: Allow forwarding below allows it for DBTrail's own login.";
  return "";
};

export const allowForwardingLostText =
  "The answer to the click did not arrive. DBTrail may have saved it: the card shows whether the port answers for this database. " +
  "It is safe to press Allow forwarding again.";

export const allowForwardingDeniedText = (status: number): string =>
  `The request to allow forwarding was refused (HTTP ${status}). Your OpenEverest session may have ended, or you may not have access.`;

// allowForwarding sends the click of the Allow forwarding button.
export const allowForwarding = async (
  pluginFetch: PluginFetch,
  ref: InstanceRef,
): Promise<ForwardResult> => {
  const params = new URLSearchParams({
    k8sCluster: ref.k8sCluster,
    namespace: ref.namespace,
    instance: ref.instance,
  });
  let response: Response;
  try {
    response = await pluginFetch(`/api/allow-forwarding?${params}`, {
      method: "POST",
    });
  } catch {
    throw new Error(allowForwardingLostText);
  }
  const body = await response.json().catch(() => null);
  if (response.ok) {
    if (typeof body?.server === "string") return body;
    throw new Error(allowForwardingLostText);
  }
  if (typeof body?.error === "string" && body.error)
    throw new Error(body.error);
  // Not the plugin's own answer: something in front of it.
  if (response.status === 401 || response.status === 403)
    throw new Error(allowForwardingDeniedText(response.status));
  throw new Error(`${allowForwardingLostText} (HTTP ${response.status})`);
};

// DBTrail's own login: a login on the database with only what DBTrail reads,
// in place of the account OpenEverest publishes. The plugin answers a plan
// first (GET /api/own-login), and runs it only when it is sent the hash of
// that plan (POST /api/own-login). Every text about the database or DBTrail is
// the plugin's: the tab shows it as it came.

export interface OwnLoginPlan {
  // create, rotate, manual, already or refused. Another one is a newer
  // plugin's, and the tab offers nothing to confirm for it.
  action: string;
  engine: string;
  server: string;
  // The account DBTrail connects with now, and the one the plan is about.
  current_user: string;
  account: string;
  host?: string;
  schemas?: string[];
  database?: string;
  publication?: string;
  tables?: number;
  // The SQL the plugin would run, the password left out; for manual, the SQL
  // to run by hand.
  statements?: string[];
  notes?: string[];
  reason?: string;
  next_step?: string;
  hash: string;
}

export interface OwnLoginResult {
  account: string;
  server: string;
  created: boolean;
  // DBTrail's: the login it has saved now (new, old or other), whether its
  // capture runs with it, and what went wrong ("" when nothing did).
  login: string;
  capturing: boolean;
  state?: string;
  error_code?: string;
  // What happened, in the plugin's words.
  message: string;
  checks?: FailedCheck[];
  warnings?: FailedCheck[];
  forwarding_off?: boolean;
  // On PostgreSQL, once DBTrail uses the new login, how letting its port
  // forward as it went: on, refused, old_dbtrail or maybe (a ForwardResult
  // word). Left out when the plugin did not ask.
  forward?: string;
  // Why DBTrail refused it, in the plugin's words (also in message).
  forward_note?: string;
  // DBTrail's warning when it saved the yes for its port without checking
  // what the login may do (PostgreSQL).
  forward_warning?: string;
}

// OwnLoginError is a request that did not end in a plan or a result. status
// is the HTTP status when there was an answer; lost, a click whose answer
// did not arrive.
export class OwnLoginError extends Error {
  status?: number;
  lost: boolean;
  // The text is the plugin's own answer, not something in front of it.
  own: boolean;
  // The plugin answered, and marked its answer: it cannot say what the click
  // left behind ("outcome_unknown").
  unknown: boolean;
  constructor(message: string, status?: number, lost = false, own = false, unknown = false) {
    super(message);
    this.status = status;
    this.lost = lost;
    this.own = own;
    this.unknown = unknown;
  }
  // uncertain: how the click ended is not known, whoever says so.
  get uncertain(): boolean {
    return this.lost || this.unknown;
  }
}

// A click runs up to 100 seconds in the plugin, which gives its answer 5
// more. The tab waits longer than that, so it never gives up on a click the
// plugin is still answering.
export const OWN_LOGIN_APPLY_TIMEOUT_MS = 120_000;
// The plan is read within 20 seconds in the plugin.
export const OWN_LOGIN_PLAN_TIMEOUT_MS = 40_000;

// within runs work, which is given a signal that aborts after ms, and fails
// after ms even when what work waits for ignores the signal.
const within = <T>(ms: number, work: (signal: AbortSignal) => Promise<T>): Promise<T> => {
  const stop = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  const late = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      stop.abort();
      reject(new Error('no answer in time'));
    }, ms);
  });
  return Promise.race([work(stop.signal), late]).finally(() => clearTimeout(timer));
};

const ownLoginPath = (ref: InstanceRef): string =>
  `/api/own-login?${new URLSearchParams({ k8sCluster: ref.k8sCluster, namespace: ref.namespace, instance: ref.instance })}`;

const pluginError = (body: unknown): string => {
  const e = (body as { error?: unknown } | null)?.error;
  return typeof e === 'string' ? e : '';
};

// outcomeUnknown reads the plugin's mark on a refusal of a click: only the
// field counts, never the words next to it.
const outcomeUnknown = (body: unknown): boolean => (body as { outcome_unknown?: unknown } | null)?.outcome_unknown === true;

export const ownLoginPlanNoAnswerText = 'the request for it got no answer. Nothing was changed.';

export const ownLoginPlanUnreadableText = (status: number): string =>
  `the answer was not the plugin's (HTTP ${status}). Nothing was changed.`;

export const ownLoginDeniedText = (status: number): string =>
  `The request about DBTrail's own login was refused (HTTP ${status}). Your OpenEverest session may have ended, or you may not have access.`;

// texts and listed keep a list the plugin answered only when it is one, so
// an answer of another shape shows without it and does not break the tab.
const texts = (v: unknown): string[] | undefined =>
  Array.isArray(v) ? v.filter((x): x is string => typeof x === 'string') : undefined;

const listed = (v: unknown): FailedCheck[] | undefined =>
  Array.isArray(v)
    ? v.filter((x): x is FailedCheck => !!x && typeof x === 'object' && typeof (x as FailedCheck).name === 'string')
    : undefined;

// getOwnLoginPlan reads what creating DBTrail's own login would do. It
// changes nothing.
export const getOwnLoginPlan = async (pluginFetch: PluginFetch, ref: InstanceRef): Promise<OwnLoginPlan> => {
  let answer: { response: Response; body: unknown };
  try {
    answer = await within(OWN_LOGIN_PLAN_TIMEOUT_MS, async (signal) => {
      const response = await pluginFetch(ownLoginPath(ref), { signal });
      return { response, body: await response.json().catch(() => null) };
    });
  } catch (cause) {
    // The words on screen stay the same; why it failed goes to the console.
    console.error("DBTrail's own login: the request for the plan got no answer.", cause);
    throw new OwnLoginError(ownLoginPlanNoAnswerText);
  }
  const { response, body } = answer;
  if (response.ok) {
    const plan = body as Partial<OwnLoginPlan> | null;
    if (plan && typeof plan.action === 'string' && plan.action && typeof plan.hash === 'string' && plan.hash) {
      return { ...plan, statements: texts(plan.statements), notes: texts(plan.notes) } as OwnLoginPlan;
    }
    throw new OwnLoginError(ownLoginPlanUnreadableText(response.status), response.status);
  }
  const own = pluginError(body);
  if (own) throw new OwnLoginError(own, response.status, false, true);
  if (response.status === 401 || response.status === 403) {
    throw new OwnLoginError(ownLoginDeniedText(response.status), response.status);
  }
  throw new OwnLoginError(ownLoginPlanUnreadableText(response.status), response.status);
};

// ownLoginLostText is a click whose answer is not the plugin's: the plugin
// may have done all of it, part of it, or nothing.
export const ownLoginLostText =
  'The answer to the click did not arrive, so how it ended is not known: the login may have been created and ' +
  'DBTrail may be using it, or not. Wait a minute: this section then says which account DBTrail connects with. ' +
  'Do not confirm again before that.';

// applyOwnLogin runs the plan of that hash. It is sent once: an answer that
// does not arrive is not asked for again.
export const applyOwnLogin = async (pluginFetch: PluginFetch, ref: InstanceRef, hash: string): Promise<OwnLoginResult> => {
  let answer: { response: Response; body: unknown };
  try {
    answer = await within(OWN_LOGIN_APPLY_TIMEOUT_MS, async (signal) => {
      const response = await pluginFetch(ownLoginPath(ref), {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ plan: hash }),
        signal,
      });
      return { response, body: await response.json().catch(() => null) };
    });
  } catch (cause) {
    console.error("DBTrail's own login: the click got no answer.", cause);
    throw new OwnLoginError(ownLoginLostText, undefined, true);
  }
  const { response, body } = answer;
  if (response.ok) {
    const result = body as Partial<OwnLoginResult> | null;
    if (result && typeof result.login === 'string' && typeof result.message === 'string' && result.message) {
      return { ...result, checks: listed(result.checks), warnings: listed(result.warnings) } as OwnLoginResult;
    }
    throw new OwnLoginError(ownLoginLostText, response.status, true);
  }
  const own = pluginError(body);
  if (own) throw new OwnLoginError(own, response.status, false, true, outcomeUnknown(body));
  // Not the plugin's own answer: something in front of it.
  if (response.status === 401 || response.status === 403) {
    throw new OwnLoginError(ownLoginDeniedText(response.status), response.status);
  }
  throw new OwnLoginError(`${ownLoginLostText} (HTTP ${response.status})`, response.status, true);
};

// ownLoginOffered: the section shows once DBTrail has this database as one
// server, the only time the plugin has a plan for it.
export const ownLoginOffered = (status: StatusResponse): boolean => {
  const d = status.dbtrail;
  return status.supported && d.configured && d.registered && !!d.server && !d.ambiguous && !d.other_family && !d.other_cluster;
};

// ownLoginCanRun: the plans a confirmation runs.
export const ownLoginCanRun = (plan: OwnLoginPlan): boolean => plan.action === 'create' || plan.action === 'rotate';

// ownLoginAccountText says the account DBTrail connects with, as the status
// has it (it is read again every 30 seconds). Nothing when the status does
// not say, and nothing when the last read of the status failed (stale): the
// status on screen is then an older one, and so would the account be.
export const ownLoginAccountText = (status: StatusResponse | undefined, stale = false): string => {
  const user = status?.dbtrail.source_user;
  return !stale && typeof user === 'string' && user.trim() ? `DBTrail connects to this database as ${user}.` : '';
};

// clickTimeText says which click the notice under it is about, in
// the browser's local time, from the time it was pressed. Both clicks that keep
// their result use it (DBTrail's own login, Allow forwarding): the result stays
// while the lines around it move on.
export const clickTimeText = (at: number): string =>
  `Result of the click at ${new Date(at).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })}`;

export const ownLoginDismissLabel = 'Dismiss this result';

export const ownLoginIntroText =
  'DBTrail can have a login of its own on this database, with only what it reads. The button reads what creating ' +
  'it would do and shows it. Nothing is changed until you confirm.';

// ownLoginPlanText is the first line of a plan: what it would do, or the
// plugin's reason for doing nothing.
export const ownLoginPlanText = (plan: OwnLoginPlan): string => {
  const reason = plan.reason ?? '';
  switch (plan.action) {
    case 'create':
      return `This would create the login ${plan.account} on the database and make DBTrail (server ${plan.server}) connect with it.`;
    case 'rotate':
      return (
        `This would replace the login ${plan.account}, which exists already, and make DBTrail (server ${plan.server}) ` +
        'connect with it. The notes below say what is replaced.'
      );
    case 'manual':
      return `The plugin does not create the login ${plan.account} here: ${reason}`;
    case 'already':
      return reason;
    case 'refused':
      return `Nothing would be created: ${reason}`;
    default:
      return (
        `This tab does not know the plan the plugin answered (${plan.action}), so there is nothing to confirm here.` +
        (reason ? ` The plugin's reason: ${reason}` : '')
      );
  }
};

export const ownLoginSQLText = (plan: OwnLoginPlan): string =>
  plan.action === 'manual'
    ? 'The SQL to run by hand. The plugin ran none of it.'
    : ownLoginCanRun(plan)
      ? 'The SQL it would run, with the password left out. None of it was run yet.'
      : 'The SQL of the plan. None of it was run.';

export const ownLoginConfirmLabel = (plan: OwnLoginPlan): string =>
  plan.action === 'rotate' ? 'Confirm and replace the login' : 'Confirm and create the login';

export const ownLoginRunningText =
  'The plugin is changing the login and DBTrail is checking it. This can take up to two minutes: keep this page open. ' +
  'If you open another database before it ends, its result is not shown: when you come back, this section says ' +
  'which account DBTrail connects with.';

export const ownLoginReadingText = 'Reading from the database and from DBTrail what this would do.';

export const ownLoginRereadText =
  'The plan was read again after that answer, and it may have changed. Read it before you confirm.';

// ownLoginPlanErrorText is a plan that was not read, with the plugin's
// reason.
export const ownLoginPlanErrorText = (why: string): string => `The plan was not read: ${why}${/[.!?]$/.test(why) ? '' : '.'}`;

type Severity = 'success' | 'info' | 'warning' | 'error';

// TextBlock is one piece of a text of the plugin or of DBTrail: running
// text, or code to copy.
export interface TextBlock {
  kind: 'text' | 'code';
  text: string;
}

// textBlocks splits a text into running text and code (#3774). Code is a
// paragraph, between blank lines, whose every line starts with two spaces:
// how the plugin backend writes a command to run (commandLine) and how
// DBTrail's checks write the statements of a fix. The two spaces are taken
// off. A text with no such paragraph is one block.
export const textBlocks = (text: string): TextBlock[] => {
  const out: TextBlock[] = [];
  for (const part of text.split(/\n{2,}/)) {
    if (!part.trim()) continue;
    const lines = part.split('\n');
    const code = lines.every((l) => l.startsWith('  '));
    const piece = code ? lines.map((l) => l.slice(2)).join('\n') : part.trim();
    const last = out[out.length - 1];
    if (!code && last?.kind === 'text') last.text += '\n\n' + piece;
    else out.push({ kind: code ? 'code' : 'text', text: piece });
  }
  return out;
};

// ownLoginSeverity says how a click the plugin answered ended, from DBTrail's
// own fields: success when DBTrail uses the new login, its capture runs and
// no check failed. A warning of DBTrail's checks does not make it less of a
// success (#3773): the click did what it was asked, and the warnings are
// listed under it. Some providers always carry one. DBTrail's warning about
// its port is not one of them: it saved the yes for the port without checking
// what the login may do. A port DBTrail did not let forward as the new login
// (refused, older DBTrail, no answer) is a warning too.
export const ownLoginSeverity = (r: OwnLoginResult): Severity => {
  if (r.login === 'old') return 'error';
  if (r.login !== 'new') return 'warning';
  if (r.error_code || !r.capturing || r.forwarding_off || (r.forward && r.forward !== 'on') || r.forward_warning?.trim() || r.checks?.length) return 'warning';
  return 'success';
};

// ownLoginFailureSeverity: a click the plugin refused because something else
// holds the database or the plan changed (409), or whose outcome is not
// known, is a warning; any other failure an error.
export const ownLoginFailureSeverity = (e: OwnLoginError): Severity => (e.uncertain || e.status === 409 ? 'warning' : 'error');

// ownLoginPlanErrorSeverity: the plugin's refusals to plan at all (no
// permission, a database it does not do this for, no token) are information;
// a plan it could not read is a warning.
export const ownLoginPlanErrorSeverity = (e: OwnLoginError): Severity =>
  e.own && e.status !== undefined && [403, 404, 422, 503].includes(e.status) ? 'info' : 'warning';
