import { useState } from "react";
import type { UseMutationResult } from "@tanstack/react-query";
import { Alert, Box, Button, Stack, Typography } from "@mui/material";
import {
  clickTimeText,
  ForwardOffer,
  forwardOfferText,
  ForwardResult,
  forwardResultGood,
  forwardResultText,
} from "./api";
import { Said } from "./history-view";

const pre = { whiteSpace: "pre-wrap", wordBreak: "break-word" } as const;

// ForwardResultView is how the last click of Allow forwarding ended, as
// what happened then: green only for a yes DBTrail saved with no warning,
// or nothing to do.
export const ForwardResultView = ({ result }: { result: ForwardResult }) => (
  <Alert
    severity={forwardResultGood(result) ? "success" : "warning"}
    sx={pre}
    data-testid="forward-result"
  >
    {forwardResultText(result)}
  </Alert>
);

interface Props {
  // What a click would do, from the status; undefined when there is nothing.
  offer?: ForwardOffer;
  // The click, held by the tab: its result outlives this card.
  click: UseMutationResult<ForwardResult, Error, void>;
  // The status is being read again: after a click, the one shown is from
  // before it.
  reading: boolean;
}

// AllowForwarding is the button that, on PostgreSQL, lets DBTrail's port
// forward as DBTrail's own login. It changes what the port may send to the
// database, so the click is confirmed first.
export const AllowForwarding = ({ offer, click, reading }: Props) => {
  const [confirming, setConfirming] = useState(false);
  const running = click.isPending;
  const offered = !!offer?.button && !!offer.forward;
  let action = null;
  if (running) {
    action = (
      <Stack spacing={1} alignItems="flex-start">
        <Typography variant="body2">
          DBTrail is being asked. This takes a few seconds.
        </Typography>
        <Button variant="contained" size="small" disabled>
          Allowing forwarding
        </Button>
      </Stack>
    );
  } else if (offered) {
    action = confirming ? (
      <Stack
        spacing={1}
        alignItems="flex-start"
        role="group"
        aria-label="Allow forwarding"
      >
        <Typography variant="body2">{forwardOfferText}</Typography>
        <Stack direction="row" spacing={1}>
          <Button
            variant="contained"
            size="small"
            onClick={() => {
              setConfirming(false);
              click.mutate();
            }}
          >
            Confirm and allow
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
        Allow forwarding
      </Button>
    );
  }
  if (!action && !click.isError && !click.isSuccess) return null;
  return (
    <Stack
      spacing={1}
      sx={{ mt: 1 }}
      alignItems="stretch"
      data-testid="allow-forwarding"
    >
      {/* Which click this is about, in the time it was pressed: it stays
          while the card above, read again every 30 seconds, says what the
          port does now. */}
      {(click.isError || click.isSuccess) && click.submittedAt ? (
        <Typography variant="caption" color="text.secondary" component="p" data-testid="forward-time">
          {clickTimeText(click.submittedAt)}
        </Typography>
      ) : null}
      {click.isError ? (
        <Alert severity="error" sx={pre}>
          <Said text={click.error.message} bare />
        </Alert>
      ) : null}
      {click.isSuccess ? <ForwardResultView result={click.data} /> : null}
      {action ? <Box>{action}</Box> : null}
    </Stack>
  );
};
