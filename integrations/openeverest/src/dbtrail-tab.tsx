import { useState } from 'react';
import { useQuery } from '@tanstack/react-query';
import {
  Alert,
  Box,
  Button,
  Card,
  CardContent,
  Chip,
  CircularProgress,
  Stack,
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableRow,
  Typography,
} from '@mui/material';
import {
  ambiguousText,
  Check,
  getStatus,
  notRecordedText,
  otherFamilyText,
  stateWords,
  StatusResponse,
  unsupportedText,
} from './api';
import { LoginButton } from './logins';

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
      {c.ok ? (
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
          <Alert severity="info">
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
              this database's configuration. This tab only reads: it changes nothing.
            </Typography>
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

const PortLine = ({ line }: { line: string }) => {
  const [copied, setCopied] = useState(false);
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
            void navigator.clipboard?.writeText(line).then(() => setCopied(true));
          }}
        >
          {copied ? 'Copied' : 'Copy'}
        </Button>
      </Stack>
    </Box>
  );
};

export const DBTrailCard = ({ status }: { status: StatusResponse }) => {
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
    body = (
      <Alert severity="info">
        Not recorded here: this database runs in another cluster than the DBTrail this plugin uses.
      </Alert>
    );
  } else if (d.error && !d.registered) {
    body = <Alert severity="warning">{d.error}</Alert>;
  } else if (d.ambiguous) {
    body = (
      <Alert severity="warning">{ambiguousText(d.candidates ?? [])}</Alert>
    );
  } else if (!d.registered || !d.server) {
    body = (
      <Alert severity="info">
        {notRecordedText(d.address, d.primary_address)} (
        <a href={DOCS_URL} target="_blank" rel="noreferrer">
          docs
        </a>
        )
      </Alert>
    );
  } else {
    const words = stateWords(d.server.state);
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
        {d.port_line ? <PortLine line={d.port_line} /> : null}
      </>
    );
  }
  return (
    <Card variant="outlined">
      <CardContent>
        <Typography variant="h6" sx={{ mb: 1 }}>
          DBTrail
        </Typography>
        {body}
      </CardContent>
    </Card>
  );
};

export const DBTrailTab = ({ pluginFetch, k8sCluster, namespace, instanceName }: Props) => {
  const query = useQuery({
    queryKey: ['dbtrail-status', k8sCluster, namespace, instanceName],
    queryFn: () => getStatus(pluginFetch, k8sCluster, namespace, instanceName),
    refetchInterval: 30_000,
  });

  if (query.isPending) {
    return (
      <Box sx={{ p: 2 }}>
        <CircularProgress size={24} />
      </Box>
    );
  }
  if (query.isError) {
    return (
      <Alert severity="error" sx={{ m: 2 }}>
        DBTrail status could not be read: {query.error.message}
      </Alert>
    );
  }
  const status = query.data;
  if (!status.supported) {
    return (
      <Alert severity="info" sx={{ m: 2 }}>
        {unsupportedText(status.provider)}
      </Alert>
    );
  }
  return (
    <Stack spacing={2} sx={{ p: 2 }}>
      <CaptureCard status={status} />
      <DBTrailCard status={status} />
      {status.family !== '' && status.dbtrail.configured && !status.dbtrail.other_family && !status.dbtrail.other_cluster ? (
        <Box>
          <LoginButton
            pluginFetch={pluginFetch}
            k8sCluster={k8sCluster}
            namespace={namespace}
            instanceName={instanceName}
            family={status.family}
          />
        </Box>
      ) : null}
    </Stack>
  );
};
