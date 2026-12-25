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
  ambiguousText,
  Check,
  copyChip,
  CopyState,
  copyText,
  getStatus,
  noProviderText,
  notRecordedText,
  otherClusterText,
  otherFamilyText,
  ownLoginAccountText,
  ownLoginOffered,
  poolerUnknownText,
  prepareReports,
  recordedDatabasesText,
  reportsPortText,
  stateWords,
  StatusResponse,
  turnOn,
  TurnOnClick,
  unsupportedText,
} from './api';
import { HistoryView } from './history-view';
import { OwnLogin, useOwnLogin } from './own-login';
import { PrepareReports } from './reports';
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
      {!c.ok && c.fix ? (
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
            <Chip
              size="small"
              color={capture.ready ? 'success' : 'error'}
              label={capture.ready ? 'Ready' : 'Not yet'}
            />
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

export const PortLine = ({ line }: { line: string }) => {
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
    <Box sx={{ mt: 1 }}>
      <Typography variant="body2" sx={{ mb: 0.5 }}>
        Reports read the copy through DBTrail's port. From a pod of the cluster:
      </Typography>
      <Stack direction="row" spacing={1} alignItems="flex-start">
        <Box
          component="pre"
          sx={{ m: 0, p: 1, flex: 1, overflowX: 'auto', bgcolor: 'action.hover', borderRadius: 1, fontSize: 13 }}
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

// ReportsRow says whether the copy reports read is ready. portRefused:
// DBTrail's PostgreSQL port does not serve this server. canPrepare: the tab
// offers the Prepare reports button for a full read.
export const ReportsRow = ({
  copy,
  portRefused = false,
  canPrepare = false,
}: {
  copy: CopyState;
  portRefused?: boolean;
  canPrepare?: boolean;
}) => {
  const chip = copyChip(copy);
  return (
    <Box sx={{ mt: 1 }} data-testid="reports-row">
      <Stack direction="row" spacing={1} alignItems="center">
        <Typography variant="body1">Reports</Typography>
        <Chip size="small" color={chip.color} label={chip.label} />
      </Stack>
      {copyText(copy, portRefused, canPrepare).map((p) => (
        <Typography key={p} variant="body2" sx={{ mt: 0.5 }} data-testid="reports-text">
          {p}
        </Typography>
      ))}
    </Box>
  );
};

// reports: the Prepare reports button and its result, drawn under the
// Reports row of a database DBTrail records.
export const DBTrailCard = ({ status, action, reports }: { status: StatusResponse; action?: ReactNode; reports?: ReactNode }) => {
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
        {d.copy ? (
          <ReportsRow copy={d.copy} portRefused={!!d.port_refused} canPrepare={!!d.reports?.button && !!d.reports.read} />
        ) : null}
        {d.port_line ? <PortLine line={d.port_line} /> : null}
        {d.port_refused ? (
          <Alert severity="info" sx={{ mt: 1 }}>
            Reports cannot read the copy through DBTrail's port yet: {d.port_refused}
            {reportsPortText(d.reports) ? (
              <Box sx={{ mt: 1 }} data-testid="reports-port-text">
                {reportsPortText(d.reports)}
              </Box>
            ) : null}
          </Alert>
        ) : null}
        {reports}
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
    mutationFn: (sent: TurnOnClick) => turnOn(pluginFetch, { k8sCluster, namespace, instance: instanceName }, sent),
    // Offline it fails at once: paused, it would be sent later by itself.
    networkMode: 'always',
    // Not awaited: the result shows at once.
    onSettled: () => void query.refetch(),
  });

  // Held here too: its result stays while the status is read again.
  const reports = useMutation({
    mutationFn: () => prepareReports(pluginFetch, { k8sCluster, namespace, instance: instanceName }),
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
            reports={<PrepareReports offer={status.dbtrail.reports} click={reports} reading={query.isFetching} />}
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
