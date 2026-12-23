import { useState } from 'react';
import type { UseMutationResult } from '@tanstack/react-query';
import { Alert, Box, Button, Stack, Typography } from '@mui/material';
import {
  FailedCheck,
  StatusResponse,
  turnOnConfirmText,
  turnOnIsOn,
  turnOnOffer,
  turnOnNotAllowedText,
  turnOnOffText,
  turnOnRefusedText,
  TurnOnResponse,
  turnOnResultText,
} from './api';
import { CopyBox } from './history-view';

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
          <Typography variant="body2" color="text.secondary" sx={pre}>
            {c.remediation}
          </Typography>
        ) : null}
      </Box>
    ))}
  </>
);

// TurnOnResult is how the last click ended. The checks are DBTrail's own
// words; nothing they suggest was run.
export const TurnOnResult = ({ result }: { result: TurnOnResponse }) => {
  const warnings = result.warnings ?? [];
  if (result.already_on) {
    return <Alert severity={turnOnIsOn(result) ? 'info' : 'warning'}>{turnOnResultText(result)}</Alert>;
  }
  if (result.started) {
    return (
      <Stack spacing={1}>
        <Alert severity={warnings.length ? 'warning' : 'success'}>{turnOnResultText(result)}</Alert>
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
          <CheckList checks={warnings} />
        </>
      ) : null}
    </Stack>
  );
};

const notRecorded = (r: TurnOnResponse) => !r.started && !r.already_on;

interface Props {
  status: StatusResponse;
  // The click, held by the tab: its result outlives this card.
  click: UseMutationResult<TurnOnResponse, Error, void>;
  // The status is being read again: after a click, the one shown is from
  // before it.
  reading: boolean;
}

export const TurnOn = ({ status, click, reading }: Props) => {
  const [confirming, setConfirming] = useState(false);
  const offer = turnOnOffer(status);
  const running = click.isPending;
  // It records now: a click that says it does not is of before.
  const recording = status.dbtrail.server?.state === 'running';
  const button = (label: string, onClick: () => void) => (
    <Button variant="contained" size="small" disabled={running || (reading && !click.isIdle)} onClick={onClick}>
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
    action = (
      <Typography variant="body2" color="text.secondary">
        {turnOnRefusedText(status.turn_on?.refusal ?? '')}
      </Typography>
    );
  } else if (running) {
    action = (
      <Stack spacing={1} alignItems="flex-start">
        <Typography variant="body2">DBTrail is connecting to the database and checking it. This can take half a minute.</Typography>
        {button('Turn on DBTrail', () => undefined)}
      </Stack>
    );
  } else if (offer === 'add' || offer === 'start') {
    action = confirming ? (
      <Stack spacing={1} alignItems="flex-start" role="group" aria-label="Turn on DBTrail">
        {turnOnConfirmText(status, offer).map((line) => (
          <Typography variant="body2" key={line}>
            {line}
          </Typography>
        ))}
        <Stack direction="row" spacing={1}>
          {button('Confirm and turn on', () => {
            setConfirming(false);
            click.mutate();
          })}
          <Button size="small" onClick={() => setConfirming(false)}>
            Cancel
          </Button>
        </Stack>
      </Stack>
    ) : (
      button('Turn on DBTrail', () => {
        click.reset();
        setConfirming(true);
      })
    );
  }
  return (
    <Stack spacing={1} sx={{ mt: 1 }} alignItems="stretch">
      {click.isError && !recording ? <Alert severity="error">{click.error.message}</Alert> : null}
      {click.isSuccess && !(recording && notRecorded(click.data)) ? <TurnOnResult result={click.data} /> : null}
      {action ? <Box>{action}</Box> : null}
    </Stack>
  );
};
