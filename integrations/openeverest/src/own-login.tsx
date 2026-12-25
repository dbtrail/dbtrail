import { ReactNode, useCallback, useEffect, useRef, useState } from 'react';
import { Alert, Box, Button, Card, CardContent, Stack, Typography } from '@mui/material';
import {
  applyOwnLogin,
  forwardButtonLabel,
  ForwardError,
  forwardingLineText,
  forwardOffText,
  forwardNotSavedText,
  forwardNotAllowedText,
  forwardOffered,
  ForwardResult,
  forwardRunningText,
  forwardSeverity,
  forwardWarningText,
  postForward,
  StatusResponse,
  getOwnLoginPlan,
  InstanceRef,
  ownLoginCanRun,
  ownLoginClickTimeText,
  ownLoginForwardHeading,
  ownLoginConfirmLabel,
  ownLoginDismissLabel,
  OwnLoginError,
  ownLoginFailureSeverity,
  ownLoginIntroText,
  OwnLoginPlan,
  ownLoginPlanErrorSeverity,
  ownLoginPlanErrorText,
  ownLoginPlanText,
  ownLoginReadingText,
  ownLoginRereadText,
  OwnLoginResult,
  ownLoginRunningText,
  ownLoginSeverity,
  ownLoginSQLText,
} from './api';
import { CopyBox, Said } from './history-view';
import { CheckList } from './turn-on';

const pre = { whiteSpace: 'pre-wrap', wordBreak: 'break-word' } as const;

type PluginFetch = (path: string, init?: RequestInit) => Promise<Response>;

interface Said {
  text: string;
  severity: 'success' | 'info' | 'warning' | 'error';
}

interface State {
  // The last plan read, and why the last read gave none. A plan is read only
  // when it is asked for.
  plan?: OwnLoginPlan;
  planError?: Said;
  reading: boolean;
  // The plan is on screen, to confirm or to close.
  open: boolean;
  // The plan on screen was read again after a click that failed.
  reread: boolean;
  running: boolean;
  // How the last click ended: the plugin's result, or why there is none. It
  // stays on screen until another click ends or it is dismissed. at is when
  // that click was pressed.
  result?: OwnLoginResult;
  failure?: Said;
  at?: number;
}

export interface OwnLoginHandle extends State {
  offered: boolean;
  show: () => void;
  close: () => void;
  confirm: () => void;
  dismiss: () => void;
}

// asError: an error that is not the request's own leaves the outcome unknown.
const asError = (e: unknown): OwnLoginError => (e instanceof OwnLoginError ? e : new OwnLoginError(String(e), undefined, true));

// useOwnLogin holds the section's plan and click. The tab holds it, so a
// click that runs for two minutes and its result outlive a visit to the
// History view. offered turns it on, and it stays on: a status that fails to
// load for a moment does not take a running click off the screen.
export const useOwnLogin = (pluginFetch: PluginFetch, ref: InstanceRef, offered: boolean, onClick: () => void): OwnLoginHandle => {
  const [state, setState] = useState<State>({ reading: false, open: false, reread: false, running: false });
  const [on, setOn] = useState(false);
  // What is on screen, for a click to read: never a plan from an older render.
  const shown = useRef(state);
  shown.current = state;
  // One click at a time, also for two clicks before the button is disabled.
  const busy = useRef(false);
  // Only the latest read of the plan counts.
  const reads = useRef(0);
  const { k8sCluster, namespace, instance } = ref;

  const read = useCallback(
    async (then: Partial<State>) => {
      const mine = ++reads.current;
      setState((s) => ({ ...s, reading: true }));
      try {
        const plan = await getOwnLoginPlan(pluginFetch, { k8sCluster, namespace, instance });
        if (mine !== reads.current) return;
        setState((s) => ({ ...s, reading: false, plan, planError: undefined, ...then }));
      } catch (e) {
        if (mine !== reads.current) return;
        const err = asError(e);
        setState((s) => ({
          ...s,
          reading: false,
          plan: undefined,
          planError: { text: ownLoginPlanErrorText(err.message), severity: ownLoginPlanErrorSeverity(err) },
          open: false,
          reread: false,
        }));
      }
    },
    [pluginFetch, k8sCluster, namespace, instance]
  );

  // Nothing is asked of the plugin here: reading a plan logs in to the
  // database as its administrator, so it waits for the button.
  useEffect(() => {
    if (offered) setOn(true);
  }, [offered]);

  // How the last click ended stays where it is: only a click that ends
  // replaces it.
  const show = () => {
    if (busy.current) return;
    void read({ open: true, reread: false });
  };

  const close = () => setState((s) => ({ ...s, open: false, reread: false }));

  const confirm = () => {
    const now = shown.current;
    if (busy.current || now.running || !now.open || now.reading || !now.plan || !ownLoginCanRun(now.plan)) return;
    busy.current = true;
    // The hash of the plan on screen, and of no other.
    const hash = now.plan.hash;
    const at = Date.now();
    setState((s) => ({ ...s, running: true }));
    void (async () => {
      try {
        const result = await applyOwnLogin(pluginFetch, { k8sCluster, namespace, instance }, hash);
        // The plan is done with: it names the account from before the click.
        setState((s) => ({ ...s, running: false, open: false, reread: false, plan: undefined, planError: undefined, result, failure: undefined, at }));
      } catch (e) {
        const err = asError(e);
        const failure = { text: err.message, severity: ownLoginFailureSeverity(err) };
        if (err.uncertain) {
          // How it ended is not known, whether the answer did not arrive or
          // the plugin says so itself: no plan is shown, and none is asked
          // for until the button is pressed again.
          reads.current++;
          setState((s) => ({
            ...s,
            running: false,
            reading: false,
            open: false,
            reread: false,
            plan: undefined,
            planError: undefined,
            result: undefined,
            failure,
            at,
          }));
        } else {
          setState((s) => ({ ...s, running: false, result: undefined, failure, at }));
          // The plugin's answer: the plan is read again and shown again, and
          // only a new confirmation runs it.
          void read({ open: true, reread: true });
        }
      } finally {
        busy.current = false;
        onClick();
      }
    })();
  };

  // dismiss takes how the last click ended off the screen. Only the person
  // does: nothing here knows when it stopped being news.
  const dismiss = () => setState((s) => ({ ...s, result: undefined, failure: undefined, at: undefined }));

  return { ...state, offered: on, show, close, confirm, dismiss };
};

// PlanView is the plan as the plugin answered it. Its texts are the plugin's.
const PlanView = ({ plan }: { plan: OwnLoginPlan }) => {
  const statements = plan.statements ?? [];
  const notes = plan.notes ?? [];
  return (
    <>
      <Said text={ownLoginPlanText(plan)} />
      {statements.length ? (
        <>
          <Typography variant="body2">{ownLoginSQLText(plan)}</Typography>
          <CopyBox text={statements.join('\n')} label="SQL of the plan" />
        </>
      ) : null}
      {plan.next_step ? (
        <Said text={plan.next_step} />
      ) : null}
      {notes.length ? (
        <Box component="ul" aria-label="What the plan does" sx={{ m: 0, pl: 3 }}>
          {notes.map((n, i) => (
            <Typography component="li" variant="body2" sx={pre} key={`${i} ${n}`}>
              {n}
            </Typography>
          ))}
        </Box>
      ) : null}
    </>
  );
};

// OwnLoginResultView is how a click the plugin answered ended, in the
// plugin's words and DBTrail's.
export const OwnLoginResultView = ({ result }: { result: OwnLoginResult }) => {
  const checks = result.checks ?? [];
  const warnings = result.warnings ?? [];
  return (
    <Stack spacing={1}>
      <Alert severity={ownLoginSeverity(result)} sx={pre}>
        <Said text={result.message} bare />
      </Alert>
      {checks.length ? (
        <>
          <Typography variant="body2">DBTrail's checks that failed with the new login:</Typography>
          <CheckList checks={checks} />
        </>
      ) : null}
      {warnings.length ? (
        <>
          <Typography variant="body2">DBTrail's checks gave these warnings with the new login:</Typography>
          <CheckList checks={warnings} />
        </>
      ) : null}
      {result.forwarding ? (
        <>
          <Typography variant="body2">{ownLoginForwardHeading}</Typography>
          <ForwardResultView result={result.forwarding} />
        </>
      ) : null}
    </Stack>
  );
};

// account is the line about the account DBTrail connects with, from the
// status ('' when the status does not say).
export const OwnLogin = ({ login, account, forwarding }: { login: OwnLoginHandle; account: string; forwarding?: ReactNode }) => {
  const { plan, planError, reading, open, reread, running, result, failure, at } = login;
  const outcome = useRef<HTMLDivElement>(null);
  const planBox = useRef<HTMLDivElement>(null);
  const planOnScreen = open && !reading && !!plan;

  // Focus follows what the last press brought: its outcome first, else the
  // plan it asked for.
  // Not what was there already when the section came back on screen (a
  // return from the History view): that would take the focus from the tabs.
  const outcomeSeen = useRef<unknown>(result ?? failure);
  const planSeen = useRef(planOnScreen);
  useEffect(() => {
    const now = result ?? failure;
    if (now && now !== outcomeSeen.current && !running) outcome.current?.focus();
    outcomeSeen.current = now;
  }, [running, result, failure]);
  useEffect(() => {
    if (planOnScreen && !planSeen.current && !reread) planBox.current?.focus();
    planSeen.current = planOnScreen;
  }, [planOnScreen, reread]);

  if (!login.offered) return null;
  const progress = running ? ownLoginRunningText : reading ? ownLoginReadingText : '';
  return (
    <Card variant="outlined">
      <CardContent>
        <Typography variant="h6" sx={{ mb: 1 }}>
          DBTrail's own login
        </Typography>
        <Stack spacing={1} alignItems="stretch">
          {account ? <Typography variant="body1">{account}</Typography> : null}
          {forwarding}
          <Typography variant="body2" color="text.secondary">
            {ownLoginIntroText}
          </Typography>
          <Box ref={outcome} tabIndex={-1} sx={{ outline: 'none' }}>
            {/* Which click this is about: it stays while the lines around
                it move on, so it says its time and can be put away. */}
            {(result || failure) && at !== undefined ? (
              <Typography variant="caption" color="text.secondary" component="p">
                {ownLoginClickTimeText(at)}
              </Typography>
            ) : null}
            {result ? <OwnLoginResultView result={result} /> : null}
            {failure ? (
              <Alert severity={failure.severity} sx={pre}>
                <Said text={failure.text} bare />
              </Alert>
            ) : null}
            {result || failure ? (
              <Button size="small" onClick={login.dismiss} sx={{ mt: 0.5 }}>
                {ownLoginDismissLabel}
              </Button>
            ) : null}
          </Box>
          {/* Always there, like the line below it: a region that comes with
              its text already in it is not announced by every screen reader. */}
          <Box role="status" aria-live="polite" aria-label="Reading of the plan">
            {planError && !reading ? (
              <Alert severity={planError.severity} role="presentation" sx={pre}>
                <Said text={planError.text} bare />
              </Alert>
            ) : null}
          </Box>
          {/* Always there, so a screen reader hears it change. */}
          <Typography variant="body2" role="status" aria-live="polite">
            {progress}
          </Typography>
          {planOnScreen ? (
            <Stack
              spacing={1}
              alignItems="stretch"
              role="group"
              aria-label="Plan for DBTrail's own login"
              ref={planBox}
              tabIndex={-1}
              sx={{ outline: 'none' }}
            >
              {reread ? <Alert severity="info">{ownLoginRereadText}</Alert> : null}
              <PlanView plan={plan} />
              <Stack direction="row" spacing={1}>
                {ownLoginCanRun(plan) ? (
                  <>
                    <Button variant="contained" size="small" disabled={running} onClick={login.confirm}>
                      {running ? 'Working on it' : ownLoginConfirmLabel(plan)}
                    </Button>
                    <Button size="small" disabled={running} onClick={login.close}>
                      Cancel
                    </Button>
                  </>
                ) : (
                  <Button size="small" variant="outlined" onClick={login.close}>
                    Close
                  </Button>
                )}
              </Stack>
            </Stack>
          ) : (
            <Box>
              <Button variant="contained" size="small" disabled={reading || running} onClick={login.show}>
                {reading ? 'Reading the plan' : 'Show what it would do'}
              </Button>
            </Box>
          )}
        </Stack>
      </CardContent>
    </Card>
  );
};

interface ForwardState {
  running: boolean;
  // How the last press ended: the plugin's result, or why there is none.
  result?: ForwardResult;
  failure?: Said;
  // When it was pressed, and what the status said of the port then.
  at?: number;
  before?: string;
  // How many readings of the status the tab had when the answer came.
  readsAt?: number;
}

export interface ForwardHandle extends ForwardState {
  ask: () => void;
}

// useForward holds the press of the forwarding button. It asks the plugin
// only when ask is called, once per press: never on a timer or a reading of
// the status, since every call makes DBTrail log in to the database. current
// is what the status says of the port now (capture_forwarding).
// reads counts the tab's readings of the status.
export const useForward = (
  pluginFetch: PluginFetch,
  ref: InstanceRef,
  onDone: () => void,
  current?: string,
  reads = 0,
): ForwardHandle => {
  const [state, setState] = useState<ForwardState>({ running: false });
  // One press at a time, also for two clicks before the button is disabled.
  const busy = useRef(false);
  const now = useRef(current);
  now.current = current;
  const readCount = useRef(reads);
  readCount.current = reads;
  const { k8sCluster, namespace, instance } = ref;
  const ask = () => {
    if (busy.current) return;
    busy.current = true;
    const at = Date.now();
    const before = now.current;
    setState({ running: true, at, before });
    void (async () => {
      try {
        const result = await postForward(pluginFetch, { k8sCluster, namespace, instance });
        setState({ running: false, result, at, before, readsAt: readCount.current });
      } catch (e) {
        const err = e instanceof ForwardError ? e : new ForwardError(String(e), undefined, true);
        setState({ running: false, failure: { text: err.message, severity: err.lost ? 'warning' : 'error' }, at, before });
      } finally {
        busy.current = false;
        onDone();
      }
    })();
  };
  return { ...state, ask };
};

// ForwardResultView is how asking DBTrail ended, in the plugin's words.
export const ForwardResultView = ({ result }: { result: ForwardResult }) => (
  <Alert severity={forwardSeverity(result)} sx={pre} data-testid="forward-result">
    <Said text={result.message} bare />
    {result.warning ? (
      <Typography variant="body2" sx={{ mt: 0.5 }}>
        {forwardWarningText(result.warning)}
      </Typography>
    ) : null}
  </Alert>
);

// The states a press's result says the port is in. Any other result (not
// asked, refused, not known) says only that nothing is known to have changed.
const claimedStates = ['capture_account', 'forwarding_user', 'off'];

// forwardOutdated says whether a later reading of the status contradicts the
// press's result: the status changed since the press, to a state the result
// does not claim. The status line then says what is.
export const forwardOutdated = (forward: ForwardState, status: StatusResponse | undefined, stale: boolean): boolean => {
  if (stale || !status || forward.at === undefined) return false;
  // No state and an error: the plugin could not read DBTrail's list, which
  // contradicts nothing. No state without one is a list that says something
  // else: the database is not in it, two servers may record it, or DBTrail no
  // longer captures with its own login.
  if (status.dbtrail.capture_forwarding === undefined) return !status.dbtrail.error;
  const now = status.dbtrail.capture_forwarding;
  if (now === (forward.before ?? '')) return false;
  const claim = forward.result && claimedStates.includes(forward.result.state) ? forward.result.state : undefined;
  return claim === undefined || now !== claim;
};

// Forwarding is the part of the section about DBTrail's port, shown while
// DBTrail captures a PostgreSQL database with its own login. The button
// shows only when DBTrail was not told yet, and the user may ask.
// notSaved says whether a "not known" result has its answer: a reading of the
// status after it still says DBTrail was not told.
export const forwardNotSaved = (forward: ForwardState, status: StatusResponse | undefined, stale: boolean, reads: number): boolean =>
  forward.result?.state === 'unknown' &&
  forward.readsAt !== undefined &&
  reads > forward.readsAt &&
  !stale &&
  forward.before === 'not_asked' &&
  status?.dbtrail.capture_forwarding === 'not_asked';

export const Forwarding = ({
  status,
  stale,
  forward,
  reads = 0,
}: {
  status: StatusResponse | undefined;
  stale: boolean;
  forward: ForwardHandle;
  reads?: number;
}) => {
  const offered = !stale && forwardOffered(status);
  const shown = (forward.result || forward.failure) && !forwardOutdated(forward, status, stale);
  if (!offered && !shown && !forward.running) return null;
  const account = (status?.dbtrail.source_user ?? '').trim();
  const state = offered ? status?.dbtrail.capture_forwarding : undefined;
  const t = status?.turn_on;
  const why = !t?.configured ? forwardOffText(t?.problem) : t.not_allowed ? forwardNotAllowedText(t.not_allowed) : '';
  const result =
    forward.result && forwardNotSaved(forward, status, stale, reads)
      ? { state: 'not_asked', message: forwardNotSavedText(account) }
      : forward.result;
  return (
    <Stack spacing={1} alignItems="stretch" role="group" aria-label="Forwarding through DBTrail's port">
      {state ? (
        <Typography variant="body2" data-testid="forward-line">
          {forwardingLineText(state, account, status?.dbtrail.capture_forwarding_reason)}
        </Typography>
      ) : null}
      {state === 'not_asked' && why ? (
        <Typography variant="body2" color="text.secondary">
          {why}
        </Typography>
      ) : null}
      {state === 'not_asked' && !why ? (
        <Box>
          <Button variant="outlined" size="small" disabled={forward.running} onClick={forward.ask}>
            {forwardButtonLabel(account)}
          </Button>
        </Box>
      ) : null}
      <Typography variant="body2" role="status" aria-live="polite">
        {forward.running ? forwardRunningText : ''}
      </Typography>
      {shown && forward.at !== undefined ? (
        <Typography variant="caption" color="text.secondary" component="p" data-testid="forward-time">
          {ownLoginClickTimeText(forward.at)}
        </Typography>
      ) : null}
      {shown && result ? <ForwardResultView result={result} /> : null}
      {shown && forward.failure ? (
        <Alert severity={forward.failure.severity} sx={pre} data-testid="forward-failure">
          <Said text={forward.failure.text} bare />
        </Alert>
      ) : null}
    </Stack>
  );
};
