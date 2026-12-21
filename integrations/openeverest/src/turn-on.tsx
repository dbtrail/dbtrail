import { useState } from 'react';
import { useMutation } from '@tanstack/react-query';
import { Alert, Box, Button, Stack, Typography } from '@mui/material';
import {
  InstanceRef,
  StatusResponse,
  turnOn,
  turnOnConfirmText,
  turnOnOffer,
  turnOnNotAllowedText,
  turnOnOffText,
  turnOnRefusedText,
  TurnOnResponse,
  turnOnResultText,
} from './api';
import { CopyBox } from './history-view';

const pre = { whiteSpace: 'pre-wrap', wordBreak: 'break-word' } as const;

// TurnOnResult is how the last click ended. The failed checks are DBTrail's
// own words; nothing they suggest was run.
export const TurnOnResult = ({ result }: { result: TurnOnResponse }) => {
  const checks = result.checks ?? [];
  if (result.started || result.already_on) {
    return <Alert severity={result.started ? 'success' : 'info'}>{turnOnResultText(result)}</Alert>;
  }
  return (
    <Stack spacing={1}>
      <Alert severity="error">{turnOnResultText(result)}</Alert>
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
    </Stack>
  );
};

interface Props {
  pluginFetch: (path: string, init?: RequestInit) => Promise<Response>;
  instance: InstanceRef;
  status: StatusResponse;
  // Reads the status again after a click, however it ended.
  refresh: () => Promise<unknown>;
}

export const TurnOn = ({ pluginFetch, instance, status, refresh }: Props) => {
  const [confirming, setConfirming] = useState(false);
  const click = useMutation({
    mutationFn: () => turnOn(pluginFetch, instance),
    // The button stays off until the status is read again, so it is not
    // offered on what was true before the click.
    onSettled: async () => {
      setConfirming(false);
      await refresh();
    },
  });
  const offer = turnOnOffer(status);
  const running = click.isPending;
  const button = (label: string, onClick: () => void) => (
    <Button variant="contained" size="small" disabled={running} onClick={onClick}>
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
          {button('Confirm and turn on', () => click.mutate())}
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
      {click.isError ? <Alert severity="error">{click.error.message}</Alert> : null}
      {click.isSuccess ? <TurnOnResult result={click.data} /> : null}
      {action ? <Box>{action}</Box> : null}
    </Stack>
  );
};
