import { useState } from 'react';
import type { UseMutationResult } from '@tanstack/react-query';
import { Alert, Box, Button, Stack, Typography } from '@mui/material';
import { ReportsOffer, reportsOfferText, ReportsResult, reportsResultGood, reportsResultText } from './api';
import { Said } from './history-view';

const pre = { whiteSpace: 'pre-wrap', wordBreak: 'break-word' } as const;

// ReportsResultView is how the last click of Prepare reports ended.
export const ReportsResultView = ({ result }: { result: ReportsResult }) => (
  <Alert severity={reportsResultGood(result) ? 'success' : 'warning'} data-testid="reports-result">
    {reportsResultText(result).map((p) => (
      <Box key={p} sx={pre}>
        {p}
      </Box>
    ))}
  </Alert>
);

interface Props {
  // What a click would do, from the status; undefined when there is nothing.
  offer?: ReportsOffer;
  // The click, held by the tab: its result outlives this card.
  click: UseMutationResult<ReportsResult, Error, void>;
  // The status is being read again: after a click, the one shown is from
  // before it.
  reading: boolean;
}

// PrepareReports is the button that starts the first full read and, on
// PostgreSQL, lets DBTrail's port forward as DBTrail's own login. The full
// read loads the database, so the click is confirmed first.
export const PrepareReports = ({ offer, click, reading }: Props) => {
  const [confirming, setConfirming] = useState(false);
  const running = click.isPending;
  const offered = !!offer?.button && (!!offer.read || !!offer.forward);
  let action = null;
  if (running) {
    action = (
      <Stack spacing={1} alignItems="flex-start">
        <Typography variant="body2">DBTrail is being asked. This takes a few seconds.</Typography>
        <Button variant="contained" size="small" disabled>
          Preparing reports
        </Button>
      </Stack>
    );
  } else if (offered && offer) {
    action = confirming ? (
      <Stack spacing={1} alignItems="flex-start" role="group" aria-label="Prepare reports">
        {reportsOfferText(offer).map((line) => (
          <Typography variant="body2" key={line}>
            {line}
          </Typography>
        ))}
        <Stack direction="row" spacing={1}>
          <Button
            variant="contained"
            size="small"
            onClick={() => {
              setConfirming(false);
              click.mutate();
            }}
          >
            Confirm and prepare
          </Button>
          <Button size="small" onClick={() => setConfirming(false)}>
            Cancel
          </Button>
        </Stack>
      </Stack>
    ) : (
      <Button
        variant="contained"
        size="small"
        // After a click, the offer on screen is of before it until the
        // status is read again.
        disabled={reading && !click.isIdle}
        onClick={() => {
          click.reset();
          setConfirming(true);
        }}
      >
        Prepare reports
      </Button>
    );
  }
  if (!action && !click.isError && !click.isSuccess) return null;
  return (
    <Stack spacing={1} sx={{ mt: 1 }} alignItems="stretch" data-testid="prepare-reports">
      {click.isError ? (
        <Alert severity="error" sx={pre}>
          <Said text={click.error.message} bare />
        </Alert>
      ) : null}
      {click.isSuccess ? <ReportsResultView result={click.data} /> : null}
      {action ? <Box>{action}</Box> : null}
    </Stack>
  );
};
