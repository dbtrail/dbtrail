import { ReactNode, useState } from 'react';
import { useMutation, useQuery } from '@tanstack/react-query';
import {
  Alert,
  Box,
  Button,
  Card,
  CardContent,
  Chip,
  CircularProgress,
  Stack,
  Tab,
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableRow,
  Tabs,
  Typography,
} from '@mui/material';
import {
  allowForwarding,
  ambiguousText,
  Check,
  copyChip,
  CopyState,
  copyParagraphs,
  databaseUnknownText,
  getStatus,
  forwardPortText,
  noProviderText,
  notRecordedText,
  otherClusterText,
  otherFamilyText,
  ownLoginAccountText,
  ownLoginOffered,
  placeholderNote,
  poolerUnknownText,
  recordedDatabasesText,
  stateWords,
  StatusResponse,
  turnOn,
  unsupportedText,
} from './api';
import { commandBox, CopyBox, HistoryView } from './history-view';
import { OwnLogin, useOwnLogin } from './own-login';
import { AllowForwarding } from './reports';
import { TurnOn } from './turn-on';

const DOCS_URL = 'https://dbtrail.com/docs';

interface Props {
  pluginFetch: (path: string, init?: RequestInit) => Promise<Response>;
  k8sCluster: string;
  namespace: string;
  instanceName: string;
}

const CheckRow = ({ c }: { c: Check }) => (
  <TableRow>
    <TableCell>
      <Typography variant="body2" sx={{ fontFamily: 'monospace' }}>
        {c.name}
      </Typography>
    </TableCell>
    <TableCell>{c.have}</TableCell>
    <TableCell>{c.want}</TableCell>
    <TableCell>
      {c.na ? (
        <Chip size="small" label="Not available" />
      ) : c.unchecked ? (
        <Chip size="small" label="Not checked" />
      ) : c.ok ? (
        <Chip size="small" color="success" label="OK" />
      ) : (
        <Chip
          size="small"
          color={c.level === 'required' ? 'error' : 'warning'}
          label={c.level === 'required' ? 'Needed' : 'Advised'}
        />
      )}
    </TableCell>
    <TableCell>
      {!c.ok && !c.unchecked && c.fix ? (
        <Typography variant="body2" sx={{ fontFamily: 'monospace' }}>
          {c.fix}
        </Typography>
      ) : null}
    </TableCell>
  </TableRow>
);

export const CaptureCard = ({ status }: { status: StatusResponse }) => {
  const { capture } = status;
  return (
    <Card variant="outlined">
      <CardContent>
        <Stack direction="row" spacing={1} alignItems="center" sx={{ mb: 1 }}>
          <Typography variant="h6">Can DBTrail record this database?</Typography>
          {capture.checked ? (
            capture.incomplete ? (
              // Nothing judged failed; some checks could not be judged.
              <Chip size="small" label="Not fully checked" />
            ) : (
              <Chip
                size="small"
                color={capture.ready ? 'success' : 'error'}
                label={capture.ready ? 'Ready' : 'Not yet'}
              />
            )
          ) : null}
        </Stack>
        {!capture.checked ? (
          // Info only when the user may not read them; any other reason is a
          // problem to look at.
          <Alert severity={capture.not_allowed ? 'info' : 'warning'}>
            Its settings were not checked: {capture.reason}
            {capture.detail ? (
              <Box component="details" sx={{ mt: 1 }}>
                <summary>Technical detail</summary>
                <Box
                  component="pre"
                  sx={{ m: 0, mt: 0.5, whiteSpace: 'pre-wrap', wordBreak: 'break-word', fontSize: 12 }}
                >
                  {capture.detail}
                </Box>
              </Box>
            ) : null}
          </Alert>
        ) : (
          <>
            <Typography variant="body2" color="text.secondary" sx={{ mb: 1 }}>
              Read from the database just now
              {capture.database ? ` (database ${capture.database})` : ''}. Change what is not OK in
              this database's configuration: this tab does not change it.
            </Typography>
            {capture.database_assumed ? (
              <Alert severity="info" sx={{ mb: 1 }}>
                OpenEverest publishes no database name for this instance, so the checks used the database{' '}
                {capture.database}. The publication DBTrail reads may live in another database.
              </Alert>
            ) : null}
            {capture.database_unknown ? (
              <Alert severity="info" sx={{ mb: 1 }} data-testid="database-unknown">
                {databaseUnknownText(capture.database_unsaid_by)}
              </Alert>
            ) : null}
            <Table size="small">
              <TableHead>
                <TableRow>
                  <TableCell>Setting</TableCell>
                  <TableCell>Now</TableCell>
                  <TableCell>Needs</TableCell>
                  <TableCell />
                  <TableCell>To change</TableCell>
                </TableRow>
              </TableHead>
              <TableBody>
                {capture.checks.map((c) => (
                  <CheckRow key={c.name} c={c} />
                ))}
              </TableBody>
            </Table>
          </>
        )}
      </CardContent>
    </Card>
  );
};

// CopyLine is one command with a Copy button. The whole line shows: a line
// wider than the card wraps inside its box (commandBox).
const CopyLine = ({ line }: { line: string }) => {
  const [copied, setCopied] = useState<'no' | 'yes' | 'failed'>('no');
  const copy = async () => {
    try {
      // No clipboard outside a secure context (plain http): said, not silent.
      if (!navigator.clipboard) throw new Error('no clipboard');
      await navigator.clipboard.writeText(line);
      setCopied('yes');
    } catch {
      setCopied('failed');
    }
  };
  return (
    <Box>
      <Stack direction="row" spacing={1} alignItems="flex-start">
        <Box
          component="pre"
          sx={{ m: 0, p: 1, bgcolor: 'action.hover', borderRadius: 1, fontSize: 13, ...commandBox }}
        >
          {line}
        </Box>
        <Button
          size="small"
          variant="outlined"
          onClick={() => {
            void copy();
          }}
        >
          {copied === 'yes' ? 'Copied' : 'Copy'}
        </Button>
      </Stack>
      {copied === 'failed' ? (
        <Typography variant="body2" color="error" sx={{ mt: 0.5 }}>
          The browser did not let the tab copy it: select the line and copy it by hand.
        </Typography>
      ) : null}
    </Box>
  );
};

// passwordNote is DBTrail's own note under a client pod's line (dbtrail port
// status prints it too, k8sPasswordNote): the client asks for its password
// before kubectl is attached to the terminal, so its question never shows;
// what is typed before kubectl's notice is echoed and still sent to the
// client, and an Enter pressed at the notice is an empty password.
const passwordNote =
  "Type nothing while the client's pod starts: what you type then shows on screen and is still sent to the client. When kubectl prints \"If you don't see a command prompt, try pressing enter.\", do not press Enter: that sends an empty password and ends the session. Type the password, which does not show, then press Enter; the client never shows its own password question.";

// portLineLeftOut is said instead of the connection line when the backend
// leaves it and the password command out (port_line_left_out).
export const portLineLeftOut =
  "Reports read the copy through DBTrail's port. The command that connects to it is not shown: the server's name, DBTrail's namespace or release, or the port's host holds a character the tab does not put in a command.";

// PortLine is the line that reaches DBTrail's port and, when the backend
// sends the command for it, where that line's password comes from. The tab
// never has the password itself.
export const PortLine = ({ line, passwordCommand }: { line: string; passwordCommand?: string }) => (
  <Box sx={{ mt: 1 }}>
    <Typography variant="body2" sx={{ mb: 0.5 }}>
      Reports read the copy through DBTrail's port. From a pod of the cluster:
    </Typography>
    <CopyLine line={line} />
    {passwordCommand ? (
      <>
        <Typography variant="body2" sx={{ mt: 1, mb: 0.5 }} data-testid="port-password-text">
          On DBTrail's Helm charts the password is the key port-password of DBTrail's Secret, which is named after
          DBTrail's release unless its chart sets existingSecret. To print it:
        </Typography>
        <CopyLine line={passwordCommand} />
        {placeholderNote(line, passwordCommand) ? (
          <Typography variant="body2" sx={{ mt: 1 }} data-testid="port-password-text">
            {placeholderNote(line, passwordCommand)}
          </Typography>
        ) : null}
        <Typography variant="body2" sx={{ mt: 1 }} data-testid="port-password-text">
          {passwordNote}
        </Typography>
      </>
    ) : null}
  </Box>
);

// ReportsRow says whether the copy reports read is ready. portRefused:
// DBTrail's PostgreSQL port does not serve this server.
export const ReportsRow = ({ copy, portRefused = false }: { copy: CopyState; portRefused?: boolean }) => {
  const chip = copyChip(copy);
  return (
    <Box sx={{ mt: 1 }} data-testid="reports-row">
      <Stack direction="row" spacing={1} alignItems="center">
        <Typography variant="body1">Reports</Typography>
        <Chip size="small" color={chip.color} label={chip.label} />
      </Stack>
      {/* A paragraph's command is the backend's own field, drawn as sent in a
          box with a Copy button, never read back out of the words. */}
      {copyParagraphs(copy, portRefused).map((p) => (
        <Box key={p.text} sx={{ mt: 0.5 }} data-testid="reports-text">
          <Typography variant="body2">{p.text}</Typography>
          {p.command !== undefined ? (
            <Box sx={{ mt: 0.5 }}>
              <CopyBox text={p.command} label="Command to run" />
            </Box>
          ) : null}
        </Box>
      ))}
    </Box>
  );
};

// forward: the Allow forwarding button and its result, drawn under the
// notice of a PostgreSQL port that does not serve the server. Drawn under
// whatever the card says: a result stays when a later read of the status
// finds DBTrail not answering, and there is no button then.
export const DBTrailCard = ({ status, action, forward }: { status: StatusResponse; action?: ReactNode; forward?: ReactNode }) => {
  const d = status.dbtrail;
  let body;
  if (!d.configured) {
    body = (
      <Alert severity="info">
        No DBTrail is set for this plugin. Install DBTrail with its Helm chart, then set the plugin's
        dbtrail.url.
      </Alert>
    );
  } else if (d.other_family) {
    body = <Alert severity="info">{otherFamilyText(status.family)}</Alert>;
  } else if (d.other_cluster) {
    body = <Alert severity="info">{otherClusterText(d.instance_cluster, d.dbtrail_cluster)}</Alert>;
  } else if (d.error && !d.registered) {
    body = <Alert severity="warning">{d.error}</Alert>;
  } else if (d.ambiguous) {
    body = (
      <Alert severity="warning">{ambiguousText(d.candidates ?? [])}</Alert>
    );
  } else if (!d.registered || !d.server) {
    body = (
      <>
        <Alert severity="info">
          {notRecordedText(d.address, d.primary_address, {
            poolerUnknown: d.pooler_unknown,
            database: d.database,
            otherDatabases: d.other_databases,
            primaryOtherDatabases: d.primary_other_databases,
          })}{' '}
          (
          <a href={DOCS_URL} target="_blank" rel="noreferrer">
            docs
          </a>
          )
        </Alert>
      </>
    );
  } else {
    const words = stateWords(d.server.state, d.server.retrying, d.server.phase, d.server.phase_detail);
    body = (
      <>
        <Stack direction="row" spacing={1} alignItems="center">
          <Typography variant="body1">
            Recorded as <b>{d.server.name}</b>
          </Typography>
          <Chip size="small" color={words.good ? 'success' : 'error'} label={words.text} />
        </Stack>
        {d.server.since ? (
          <Typography variant="body2" color="text.secondary">
            Since {new Date(d.server.since).toLocaleString()}
          </Typography>
        ) : null}
        {recordedDatabasesText(status.family, d.server) ? (
          <Typography variant="body2" sx={{ mt: 1 }}>
            {recordedDatabasesText(status.family, d.server)}
          </Typography>
        ) : null}
        {d.error ? (
          <Alert severity="warning" sx={{ mt: 1 }}>
            Its capture state could not be read: {d.error}
          </Alert>
        ) : null}
        {d.server.last_error ? (
          <Alert severity="error" sx={{ mt: 1 }}>
            {d.server.last_error}
          </Alert>
        ) : null}
        {d.copy ? <ReportsRow copy={d.copy} portRefused={!!d.port_refused} /> : null}
        {d.port_line ? <PortLine line={d.port_line} passwordCommand={d.port_password_command} /> : null}
        {d.port_line_left_out ? (
          <Typography variant="body2" sx={{ mt: 1 }} data-testid="port-line-left-out">
            {portLineLeftOut}
          </Typography>
        ) : null}
        {d.port_refused && !d.port_off && forwardPortText(d.reports) ? (
          // The tab has a way of its own: it comes first, and DBTrail's own
          // words, which offer commands for the same, are folded under it.
          <Alert severity="info" sx={{ mt: 1 }}>
            Reports cannot read the copy through DBTrail's port yet.
            <Box sx={{ mt: 1 }} data-testid="forward-port-text">
              {forwardPortText(d.reports)}
            </Box>
            <Box component="details" sx={{ mt: 1 }} data-testid="port-refused-detail">
              <summary>What DBTrail says about it, with the commands that do the same by hand</summary>
              <Box sx={{ mt: 0.5 }}>{d.port_refused}</Box>
            </Box>
          </Alert>
        ) : d.port_refused ? (
          <Alert severity="info" sx={{ mt: 1 }}>
            Reports cannot read the copy through DBTrail's port yet: {d.port_refused}
            {forwardPortText(d.reports) ? (
              <Box sx={{ mt: 1 }} data-testid="forward-port-text">
                {forwardPortText(d.reports)}
              </Box>
            ) : null}
          </Alert>
        ) : null}
      </>
    );
  }
  return (
    <Card variant="outlined">
      <CardContent>
        <Typography variant="h6" sx={{ mb: 1 }}>
          DBTrail
        </Typography>
        {d.pooler_unknown ? (
          <Alert severity="warning" sx={{ mb: 1 }}>
            {poolerUnknownText}
          </Alert>
        ) : null}
        {body}
        {forward}
        {action}
      </CardContent>
    </Card>
  );
};

// One tab per instance: another one starts with no view, no click and no result
// of this one.
export const DBTrailTab = (props: Props) => (
  <InstanceTab key={JSON.stringify([props.k8sCluster, props.namespace, props.instanceName])} {...props} />
);

const InstanceTab = ({ pluginFetch, k8sCluster, namespace, instanceName }: Props) => {
  const [view, setView] = useState<'status' | 'history'>('status');
  const query = useQuery({
    queryKey: ['dbtrail-status', k8sCluster, namespace, instanceName],
    queryFn: () => getStatus(pluginFetch, k8sCluster, namespace, instanceName),
    refetchInterval: 30_000,
  });

  // Held here, so its result stays through the History view and a status
  // that fails to load.
  const click = useMutation({
    mutationFn: (databases: string[]) => turnOn(pluginFetch, { k8sCluster, namespace, instance: instanceName }, databases),
    // Offline it fails at once: paused, it would be sent later by itself.
    networkMode: 'always',
    // Not awaited: the result shows at once.
    onSettled: () => void query.refetch(),
  });

  // Held here too: its result stays while the status is read again.
  const forward = useMutation({
    mutationFn: () => allowForwarding(pluginFetch, { k8sCluster, namespace, instance: instanceName }),
    networkMode: 'always',
    onSettled: () => void query.refetch(),
  });

  // Held here for the same reason: a click of it runs up to two minutes.
  const ownLogin = useOwnLogin(
    pluginFetch,
    { k8sCluster, namespace, instance: instanceName },
    query.data ? ownLoginOffered(query.data) : false,
    () => void query.refetch()
  );

  if (query.isPending) {
    return (
      <Box sx={{ p: 2 }}>
        <CircularProgress size={24} />
      </Box>
    );
  }
  if (query.isLoadingError) {
    return (
      <Alert severity="error" sx={{ m: 2 }}>
        The DBTrail tab could not load: {query.error.message}
      </Alert>
    );
  }
  const status = query.data;
  if (!status.supported) {
    return (
      <Alert severity={status.no_provider ? 'warning' : 'info'} sx={{ m: 2 }}>
        {status.no_provider ? noProviderText : unsupportedText(status.provider)}
      </Alert>
    );
  }
  return (
    <Box sx={{ p: 2 }}>
      <Tabs value={view} onChange={(_, v) => setView(v)} sx={{ mb: 2 }}>
        <Tab value="status" label="Status" />
        <Tab value="history" label="History" />
      </Tabs>
      {query.isError ? (
        <Alert severity="warning" sx={{ mb: 2 }}>
          The state could not be read again, so what is below may be old: {query.error.message}
        </Alert>
      ) : null}
      {view === 'status' ? (
        <Stack spacing={2}>
          <CaptureCard status={status} />
          <DBTrailCard
            status={status}
            action={<TurnOn status={status} click={click} reading={query.isFetching} />}
            forward={<AllowForwarding offer={status.dbtrail.reports} click={forward} reading={query.isFetching} />}
          />
          <OwnLogin login={ownLogin} account={ownLoginAccountText(query.data, query.isError)} />
        </Stack>
      ) : (
        <HistoryView
          pluginFetch={pluginFetch}
          instance={{ k8sCluster, namespace, instance: instanceName }}
          history={status.history}
        />
      )}
    </Box>
  );
};
