import { useState } from 'react';
import type { UseMutationResult } from '@tanstack/react-query';
import {
  Alert,
  Box,
  Button,
  Checkbox,
  FormControl,
  FormControlLabel,
  FormGroup,
  FormLabel,
  Radio,
  RadioGroup,
  Stack,
  Typography,
} from '@mui/material';
import {
  FailedCheck,
  OfferedDatabase,
  ownLoginFirst,
  ownLoginFirstText,
  ownLoginOffered,
  placeholderNote,
  StatusResponse,
  turnOnConfirmText,
  turnOnFirstChoice,
  turnOnLeftOutText,
  turnOnPickLabel,
  turnOnIsOn,
  turnOnOffer,
  turnOnNotAllowedText,
  turnOnOffText,
  turnOnRefusedText,
  TurnOnResponse,
  turnOnResultText,
  turnOnSent,
} from './api';
import { CopyBox, Said } from './history-view';

const pre = { whiteSpace: 'pre-wrap', wordBreak: 'break-word' } as const;

export const CheckList = ({ checks }: { checks: FailedCheck[] }) => (
  <>
    {checks.map((c, i) => (
      <Box key={`${i} ${c.name}`} sx={{ pl: 2 }}>
        <Typography variant="body2">
          <b>{c.name}</b>
        </Typography>
        {c.detail ? (
          <Typography variant="body2" sx={pre}>
            {c.detail}
          </Typography>
        ) : null}
        {c.remediation ? (
          <Said text={c.remediation} color="text.secondary" />
        ) : null}
      </Box>
    ))}
  </>
);

// TurnOnResult is how the last click ended. The checks are DBTrail's own
// words; nothing they suggest was run. commandAbove: the Reports row above
// shows the same full-read command now, so it is not drawn a second time.
// ownLogin: the tab offers DBTrail's own login, which is said before a
// warning whose commands do the same by hand.
export const TurnOnResult = ({
  result,
  commandAbove = false,
  ownLogin = false,
}: {
  result: TurnOnResponse;
  commandAbove?: boolean;
  ownLogin?: boolean;
}) => {
  const warnings = result.warnings ?? [];
  const ownFirst = ownLoginFirst(warnings, ownLogin) ? (
    <Alert severity="info" data-testid="own-login-first">
      {ownLoginFirstText}
    </Alert>
  ) : null;
  if (result.already_on) {
    return <Alert severity={turnOnIsOn(result) ? 'info' : 'warning'}>{turnOnResultText(result)}</Alert>;
  }
  if (result.started) {
    return (
      <Stack spacing={1}>
        <Alert severity={warnings.length ? 'warning' : 'success'}>
          {/* The first full read's command is the backend's own field, drawn
              as sent in a box of its own, never read back out of the words. */}
          <Stack spacing={1}>
            <Box>{turnOnResultText(result, commandAbove)}</Box>
            {result.snapshot_command && !commandAbove ? <CopyBox text={result.snapshot_command} label="Command to run" /> : null}
            {result.snapshot_command && !commandAbove && placeholderNote(result.snapshot_command) ? (
              <Box>{placeholderNote(result.snapshot_command)}</Box>
            ) : null}
          </Stack>
        </Alert>
        {ownFirst}
        <CheckList checks={warnings} />
      </Stack>
    );
  }
  return (
    <Stack spacing={1}>
      <Alert severity="error">{turnOnResultText(result)}</Alert>
      <CheckList checks={result.checks ?? []} />
      {result.fix_block ? (
        <>
          <Typography variant="body2">
            DBTrail wrote this block to fix them. It was not run: review it, and run it yourself.
          </Typography>
          <CopyBox text={result.fix_block} label="Commands that fix the failed checks" />
        </>
      ) : null}
      {(result.fix_notes ?? []).map((n) => (
        <Typography variant="body2" sx={pre} key={n}>
          {n}
        </Typography>
      ))}
      {warnings.length ? (
        <>
          <Alert severity="warning">DBTrail's checks also gave these warnings, which do not stop it from recording:</Alert>
          {ownFirst}
          <CheckList checks={warnings} />
        </>
      ) : null}
    </Stack>
  );
};

const notRecorded = (r: TurnOnResponse) => !r.started && !r.already_on;

// DatabasePicker is the list of databases to record: one to choose on
// PostgreSQL, any number on MySQL and MariaDB. The plugin checks the choice
// against the instance when the click arrives.
const DatabasePicker = ({
  family,
  databases,
  chosen,
  onChange,
}: {
  family: string;
  databases: OfferedDatabase[];
  chosen: string[];
  onChange: (chosen: string[]) => void;
}) => (
  <FormControl component="fieldset">
    <FormLabel component="legend">
      <Typography variant="body2">{turnOnPickLabel(family)}</Typography>
    </FormLabel>
    {family === 'postgres' ? (
      <RadioGroup value={chosen[0] ?? ''} onChange={(e) => onChange([e.target.value])}>
        {databases.map((d) => (
          <FormControlLabel key={d.name} value={d.name} control={<Radio size="small" />} label={d.name} />
        ))}
      </RadioGroup>
    ) : (
      <FormGroup>
        {databases.map((d) => (
          <FormControlLabel
            key={d.name}
            label={d.name}
            control={
              <Checkbox
                size="small"
                checked={chosen.includes(d.name)}
                onChange={(e) =>
                  onChange(databases.map((x) => x.name).filter((n) => (n === d.name ? e.target.checked : chosen.includes(n))))
                }
              />
            }
          />
        ))}
      </FormGroup>
    )}
  </FormControl>
);

interface Props {
  status: StatusResponse;
  // The click, held by the tab: its result outlives this card.
  click: UseMutationResult<TurnOnResponse, Error, string[]>;
  // The status is being read again: after a click, the one shown is from
  // before it.
  reading: boolean;
}

export const TurnOn = ({ status, click, reading }: Props) => {
  const [confirming, setConfirming] = useState(false);
  const [chosen, setChosen] = useState<string[]>([]);
  const offer = turnOnOffer(status);
  const running = click.isPending;
  // It records now: a click that says it does not is of before.
  const recording = status.dbtrail.server?.state === 'running';
  const button = (label: string, onClick: () => void, more = false) => (
    <Button variant="contained" size="small" disabled={running || (reading && !click.isIdle) || more} onClick={onClick}>
      {running ? 'Turning on' : label}
    </Button>
  );
  let action = null;
  if (offer === 'off') {
    action = (
      <Typography variant="body2" color="text.secondary">
        {turnOnOffText(status.turn_on?.problem)}
      </Typography>
    );
  } else if (offer === 'not-allowed') {
    action = (
      <Typography variant="body2" color="text.secondary">
        {turnOnNotAllowedText(status.turn_on?.not_allowed ?? '')}
      </Typography>
    );
  } else if (offer === 'refused') {
    const leftOut = status.turn_on?.databases_left_out ?? [];
    action = (
      <Stack spacing={1}>
        <Typography variant="body2" color="text.secondary">
          {turnOnRefusedText(status.turn_on?.refusal ?? '')}
        </Typography>
        {leftOut.length ? (
          <Typography variant="body2" color="text.secondary" sx={pre}>
            {turnOnLeftOutText(leftOut, status.family)}
          </Typography>
        ) : null}
      </Stack>
    );
  } else if (running) {
    action = (
      <Stack spacing={1} alignItems="flex-start">
        <Typography variant="body2">DBTrail is connecting to the database and checking it. This can take half a minute.</Typography>
        {button('Turn on DBTrail', () => undefined)}
      </Stack>
    );
  } else if (offer === 'add' || offer === 'start') {
    // Only a database DBTrail does not have yet takes a list: a saved one is
    // started with its own.
    const databases = offer === 'add' ? (status.turn_on?.databases ?? []) : [];
    const leftOut = offer === 'add' ? (status.turn_on?.databases_left_out ?? []) : [];
    // The status is read again while the dialog is open: only what is
    // offered now is shown as chosen, sent and confirmed.
    const sent = databases.length ? turnOnSent(status, chosen) : [];
    action = confirming ? (
      <Stack spacing={1} alignItems="flex-start" role="group" aria-label="Turn on DBTrail">
        {turnOnConfirmText(status, offer, sent).map((line) => (
          <Typography variant="body2" key={line}>
            {line}
          </Typography>
        ))}
        {databases.length ? <DatabasePicker family={status.family} databases={databases} chosen={sent} onChange={setChosen} /> : null}
        {leftOut.length ? (
          <Typography variant="body2" color="text.secondary" sx={pre}>
            {turnOnLeftOutText(leftOut, status.family)}
          </Typography>
        ) : null}
        <Stack direction="row" spacing={1}>
          {button(
            'Confirm and turn on',
            () => {
              setConfirming(false);
              click.mutate(sent);
            },
            databases.length > 0 && sent.length === 0
          )}
          <Button size="small" onClick={() => setConfirming(false)}>
            Cancel
          </Button>
        </Stack>
      </Stack>
    ) : (
      button('Turn on DBTrail', () => {
        click.reset();
        setChosen(turnOnFirstChoice(status));
        setConfirming(true);
      })
    );
  }
  return (
    <Stack spacing={1} sx={{ mt: 1 }} alignItems="stretch">
      {click.isError && !recording ? <Alert severity="error" sx={pre}>
          <Said text={click.error.message} bare />
        </Alert> : null}
      {click.isSuccess && !(recording && notRecorded(click.data)) ? (
        <TurnOnResult
          result={click.data}
          // The Reports row, drawn above this result, shows the full-read
          // command only for some states of the copy: the result keeps its
          // own box unless that very command is on screen there.
          commandAbove={!!click.data.snapshot_command && status.dbtrail.copy?.command === click.data.snapshot_command}
          ownLogin={ownLoginOffered(status)}
        />
      ) : null}
      {action ? <Box>{action}</Box> : null}
    </Stack>
  );
};
