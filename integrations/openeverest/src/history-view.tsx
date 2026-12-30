import { Fragment, useState } from 'react';
import { useMutation, useQuery } from '@tanstack/react-query';
import {
  Alert,
  Box,
  Button,
  Checkbox,
  Chip,
  CircularProgress,
  MenuItem,
  Stack,
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableRow,
  TextField,
  Typography,
} from '@mui/material';
import {
  anchorTime,
  emptyFilters,
  EventType,
  generateUndo,
  getHistory,
  HistoryColumn,
  HistoryEvent,
  HistoryFilters,
  historyNotSetUpText,
  historySetupSteps,
  HistoryState,
  InstanceRef,
  keyOnlyText,
  MAX_UNDO,
  newerChanges,
  pressShowText,
  rowKey,
  sameRowText,
  undoNoteText,
  textBlocks,
} from './api';

type PluginFetch = (path: string, init?: RequestInit) => Promise<Response>;

// commandBox is the layout of a box that shows text to copy, beside its Copy
// button: it takes the width left in the row and no more (minWidth 0: a pre
// in a row is otherwise as wide as its longest line, past the card's edge,
// where the card cuts it), and a line wider than that wraps, so the whole
// text can be read and selected by hand. Line breaks of the text stay.
export const commandBox = {
  flex: 1,
  minWidth: 0,
  whiteSpace: 'pre-wrap',
  overflowWrap: 'anywhere',
} as const;

// CopyBox is read-only text with a Copy button.
export const CopyBox = ({ text, label }: { text: string; label: string }) => {
  const [copied, setCopied] = useState<'no' | 'yes' | 'failed'>('no');
  const copy = async () => {
    try {
      // No clipboard outside a secure context (plain http): said, not silent.
      if (!navigator.clipboard) throw new Error('no clipboard');
      await navigator.clipboard.writeText(text);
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
          aria-label={label}
          sx={{
            m: 0,
            p: 1,
            ...commandBox,
            maxHeight: 400,
            overflow: 'auto',
            bgcolor: 'action.hover',
            borderRadius: 1,
            fontSize: 13,
          }}
        >
          {text}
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
          The browser did not let the tab copy it: select the text and copy it by hand.
        </Typography>
      ) : null}
    </Box>
  );
};

const saidPre = { whiteSpace: 'pre-wrap', wordBreak: 'break-word' } as const;

// Said draws a text of the plugin or of DBTrail. A command or a statement
// inside it (textBlocks) gets a box of its own with a Copy button, as the SQL
// of a plan has, so it is not wrapped in the middle of a sentence (#3774). A
// text with none is drawn as it always was. bare: inside an Alert, which
// sets the type itself.
export const Said = ({ text, color, bare }: { text: string; color?: string; bare?: boolean }) => {
  const prose = (t: string, key?: number) =>
    bare ? (
      <Box key={key} sx={saidPre}>
        {t}
      </Box>
    ) : (
      <Typography key={key} variant="body2" color={color} sx={saidPre}>
        {t}
      </Typography>
    );
  const blocks = textBlocks(text);
  if (!blocks.some((b) => b.kind === 'code')) return bare ? <>{text}</> : prose(text);
  return (
    <Stack spacing={1}>
      {blocks.map((b, i) => (b.kind === 'code' ? <CopyBox key={i} text={b.text} label="Command to run" /> : prose(b.text, i)))}
    </Stack>
  );
};

export const HistoryNotSetUp = ({ history }: { history?: HistoryState }) => (
  <Stack spacing={1}>
    {history?.problem ? (
      <Alert severity="warning">The plugin was given a history token it cannot use: {history.problem}.</Alert>
    ) : null}
    <Alert severity="info">{historyNotSetUpText}</Alert>
    <Typography variant="body2">To set it up:</Typography>
    <Box component="ol" sx={{ m: 0, pl: 3 }}>
      {historySetupSteps.map((s) => (
        <Typography component="li" variant="body2" key={s} sx={{ mb: 0.5, wordBreak: 'break-word' }}>
          {s}
        </Typography>
      ))}
    </Box>
  </Stack>
);

const typeColor = (t: string): 'success' | 'warning' | 'error' | 'default' =>
  t === 'INSERT' ? 'success' : t === 'UPDATE' ? 'warning' : t === 'DELETE' ? 'error' : 'default';

// RowImages is the expanded change: each column before and after.
export const RowImages = ({ e }: { e: HistoryEvent }) => {
  const before = new Map((e.row_before ?? []).map((c: HistoryColumn) => [c.name, c.value]));
  const after = new Map((e.row_after ?? []).map((c: HistoryColumn) => [c.name, c.value]));
  const names = [...new Set([...before.keys(), ...after.keys(), ...(e.unchanged_columns ?? [])])].sort();
  const changed = new Set(e.changed_columns ?? []);
  const unchanged = new Set(e.unchanged_columns ?? []);
  const cell = (v: string | undefined, missing: string) =>
    v === undefined ? (
      <Typography variant="body2" color="text.secondary">
        {missing}
      </Typography>
    ) : (
      <Box component="span" sx={{ fontFamily: 'monospace', whiteSpace: 'pre-wrap', wordBreak: 'break-all' }}>
        {v}
      </Box>
    );
  return (
    <Box sx={{ maxHeight: 360, overflow: 'auto' }}>
      {e.before_image === 'key_only' ? (
        <Alert severity="info" sx={{ mb: 1 }}>
          {keyOnlyText}
        </Alert>
      ) : null}
      <Table size="small">
        <TableHead>
          <TableRow>
            <TableCell>Column</TableCell>
            <TableCell>Before</TableCell>
            <TableCell>After</TableCell>
          </TableRow>
        </TableHead>
        <TableBody>
          {names.map((n) => (
            <TableRow key={n}>
              <TableCell sx={{ fontWeight: changed.has(n) ? 'bold' : undefined }}>{n}</TableCell>
              <TableCell>{cell(before.get(n), e.row_before ? 'not recorded' : '-')}</TableCell>
              <TableCell>
                {unchanged.has(n) && !after.has(n) ? cell(undefined, 'unchanged, not resent') : cell(after.get(n), e.row_after ? 'not recorded' : '-')}
              </TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
    </Box>
  );
};

interface Props {
  pluginFetch: PluginFetch;
  instance: InstanceRef;
  history?: HistoryState;
}

export const HistoryView = ({ pluginFetch, instance, history }: Props) => {
  const [draft, setDraft] = useState<HistoryFilters>(emptyFilters);
  const [applied, setApplied] = useState<HistoryFilters>(emptyFilters);
  // The cursors of the pages before this one, newest first: [] on the first.
  const [cursors, setCursors] = useState<string[]>([]);
  const [open, setOpen] = useState<string | null>(null);
  const [selected, setSelected] = useState<Map<string, HistoryEvent>>(new Map());
  // The DBTrail server the selected changes were listed from. The undo
  // sends it, and the plugin refuses if it no longer records the database.
  const [selServer, setSelServer] = useState('');
  const before = cursors.length > 0 ? cursors[cursors.length - 1] : undefined;
  const configured = history?.configured === true;

  const page = useQuery({
    queryKey: ['dbtrail-history', instance, applied, before],
    queryFn: () => getHistory(pluginFetch, instance, applied, before),
    enabled: configured,
    retry: false,
  });
  const undo = useMutation({
    mutationFn: ({ server, events }: { server: string; events: HistoryEvent[] }) =>
      generateUndo(pluginFetch, instance, server, events),
  });

  if (!configured) return <HistoryNotSetUp history={history} />;

  const apply = () => {
    // The same filters on the first page are the same query: ask again, so
    // "reload the list" reloads it.
    if (cursors.length === 0 && JSON.stringify(draft) === JSON.stringify(applied)) void page.refetch();
    setApplied(draft);
    setCursors([]);
    setSelected(new Map());
    setOpen(null);
    undo.reset();
  };
  const listServer = page.isSuccess ? page.data.server_id : '';
  const toggle = (e: HistoryEvent) => {
    // A list read from another server than the selection's starts a new
    // selection: one undo is for one server's changes.
    const next = selServer === listServer ? new Map(selected) : new Map<string, HistoryEvent>();
    if (next.has(e.anchor)) next.delete(e.anchor);
    else next.set(e.anchor, e);
    setSelected(next);
    setSelServer(listServer);
    undo.reset();
  };
  // The selection as this list sees it: none when it was made on a list
  // from another server, so no box of this list is held by it.
  const onList = selServer === listServer ? selected : new Map<string, HistoryEvent>();
  const selectedRows = new Set([...onList.values()].map(rowKey));
  const rowTaken = (e: HistoryEvent) => !onList.has(e.anchor) && selectedRows.has(rowKey(e));
  const edited = JSON.stringify(draft) !== JSON.stringify(applied);
  const set = (k: keyof HistoryFilters) => (ev: { target: { value: string } }) =>
    setDraft({ ...draft, [k]: ev.target.value });
  const shrink = { inputLabel: { shrink: true } };

  return (
    <Stack spacing={2}>
      <Stack direction="row" spacing={1} flexWrap="wrap" useFlexGap alignItems="center">
        <TextField size="small" label="Schema" value={draft.schema} onChange={set('schema')} />
        <TextField size="small" label="Table" value={draft.table} onChange={set('table')} />
        <TextField
          size="small"
          select
          label="Type"
          value={draft.eventType}
          onChange={(ev) => setDraft({ ...draft, eventType: ev.target.value as EventType })}
          sx={{ minWidth: 120 }}
        >
          <MenuItem value="">Any</MenuItem>
          <MenuItem value="INSERT">INSERT</MenuItem>
          <MenuItem value="UPDATE">UPDATE</MenuItem>
          <MenuItem value="DELETE">DELETE</MenuItem>
        </TextField>
        <TextField size="small" type="datetime-local" label="From" value={draft.since} onChange={set('since')} slotProps={shrink} />
        <TextField size="small" type="datetime-local" label="To" value={draft.until} onChange={set('until')} slotProps={shrink} />
        <Button variant="outlined" onClick={apply}>
          Show
        </Button>
        {edited ? (
          <Typography variant="body2" color="text.secondary">
            {pressShowText}
          </Typography>
        ) : null}
      </Stack>

      {page.isPending ? (
        <CircularProgress size={24} />
      ) : page.isError ? (
        <Alert severity="error">The history could not be read: {page.error.message}</Alert>
      ) : (
        <>
          <Typography variant="body2" color="text.secondary">
            Recorded by DBTrail as <b>{page.data.server}</b>, newest first. Times are in your browser's time zone.
          </Typography>
          {(page.data.warnings ?? []).map((w) => (
            <Alert severity="warning" key={w}>
              {w}
            </Alert>
          ))}
          {(page.data.notes ?? []).map((n) => (
            <Alert severity="info" key={n}>
              {n}
            </Alert>
          ))}
          {page.data.events.length === 0 ? (
            <Alert severity="info">
              {cursors.length > 0 ? 'No older changes match these filters.' : 'No changes match these filters.'}
            </Alert>
          ) : (
            <Table size="small">
              <TableHead>
                <TableRow>
                  <TableCell padding="checkbox" />
                  <TableCell>Time</TableCell>
                  <TableCell>Table</TableCell>
                  <TableCell>Type</TableCell>
                  <TableCell>Changed columns</TableCell>
                  <TableCell />
                </TableRow>
              </TableHead>
              <TableBody>
                {page.data.events.map((e) => {
                  const isOpen = open === e.anchor;
                  const isSelected = onList.has(e.anchor);
                  return (
                    <Fragment key={e.anchor}>
                      <TableRow>
                        <TableCell padding="checkbox">
                          <Checkbox
                            size="small"
                            checked={isSelected}
                            disabled={!isSelected && (onList.size >= MAX_UNDO || rowTaken(e))}
                            onChange={() => toggle(e)}
                            slotProps={{ input: { 'aria-label': `select the change at ${e.anchor}` } }}
                          />
                        </TableCell>
                        <TableCell>{anchorTime(e.anchor)}</TableCell>
                        <TableCell sx={{ fontFamily: 'monospace' }}>
                          {e.schema_name}.{e.table_name}
                        </TableCell>
                        <TableCell>
                          <Chip size="small" color={typeColor(e.event_type)} label={e.event_type} />
                        </TableCell>
                        <TableCell sx={{ fontFamily: 'monospace' }}>{(e.changed_columns ?? []).join(', ')}</TableCell>
                        <TableCell>
                          <Button size="small" onClick={() => setOpen(isOpen ? null : e.anchor)}>
                            {isOpen ? 'Hide' : 'Before and after'}
                          </Button>
                        </TableCell>
                      </TableRow>
                      {isOpen ? (
                        <TableRow>
                          <TableCell colSpan={6}>
                            <RowImages e={e} />
                          </TableCell>
                        </TableRow>
                      ) : null}
                    </Fragment>
                  );
                })}
              </TableBody>
            </Table>
          )}
          {page.data.events.some(rowTaken) ? (
            <Typography variant="body2" color="text.secondary">
              {sameRowText}
            </Typography>
          ) : null}
          <Stack direction="row" spacing={1}>
            {cursors.length > 0 ? (
              <Button size="small" onClick={() => {
                  setCursors(cursors.slice(0, -1));
                  undo.reset();
                }}>
                Newer changes
              </Button>
            ) : null}
            {page.data.has_more && page.data.next_before ? (
              <Button size="small" onClick={() => {
                  setCursors([...cursors, page.data.next_before as string]);
                  undo.reset();
                }}>
                Older changes
              </Button>
            ) : null}
          </Stack>
        </>
      )}

      <Stack direction="row" spacing={1} alignItems="center">
        <Button
          variant="contained"
          disabled={selected.size === 0 || undo.isPending}
          onClick={() => undo.mutate({ server: selServer, events: [...selected.values()] })}
        >
          Generate undo SQL{selected.size > 0 ? ` (${selected.size})` : ''}
        </Button>
        <Typography variant="body2" color="text.secondary">
          {selected.size >= MAX_UNDO
            ? `At most ${MAX_UNDO} changes at once.`
            : 'Select changes to get the SQL that undoes them. Nothing is run.'}
        </Typography>
      </Stack>
      {undo.isPending ? <CircularProgress size={24} /> : null}
      {undo.isError ? <Alert severity="error">The undo SQL could not be generated: {undo.error.message}</Alert> : null}
      {undo.isSuccess ? (
        <Stack spacing={1}>
          <Alert severity="info">{undoNoteText}</Alert>
          {newerChanges(page.isSuccess ? page.data.events : [], [...selected.values()]).map((w, i) => (
            <Alert severity="warning" key={`newer-${i}`}>
              {w}
            </Alert>
          ))}
          {(undo.data.warnings ?? []).map((w) => (
            <Alert severity="warning" key={w}>
              {w}
            </Alert>
          ))}
          {(undo.data.notes ?? []).map((n) => (
            <Alert severity="info" key={n}>
              {n}
            </Alert>
          ))}
          <CopyBox text={undo.data.sql} label="undo SQL" />
        </Stack>
      ) : null}
    </Stack>
  );
};
