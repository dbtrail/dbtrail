import { act } from 'react';
import { createRoot, Root } from 'react-dom/client';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { ForwardResult, OwnLoginResult, StatusResponse } from './api';
import {
  forwardButtonLabel,
  forwardDeniedText,
  forwardingLineText,
  forwardLostText,
  forwardNoTokenText,
  forwardOffText,
  forwardUnreadableText,
  ownLoginForwardHeading,
  applyOwnLogin,
  forwardNotAllowedText,
  forwardNotAskedText,
  forwardRunningText,
  forwardResultText,
  forwardSeeLineText,
  forwardAnsweredText,
  forwardResultOf,
} from './api';
import { DBTrailTab } from './dbtrail-tab';
import { OwnLoginResultView } from './own-login';
import * as fx from './own-login.fixtures';
import fixtures from './testdata/forwarding-answers.json';

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

let root: Root | null = null;
let host: HTMLElement | null = null;

afterEach(async () => {
  await act(async () => root?.unmount());
  host?.remove();
  root = null;
  host = null;
  vi.restoreAllMocks();
});

const settle = async () => {
  for (let i = 0; i < 8; i++) {
    await act(async () => {
      await new Promise((r) => setTimeout(r, 0));
    });
  }
};

const json = (status: number, body: unknown) =>
  new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } });

const ACCOUNT = fixtures.account;

// pg is the plugin's real status of a PostgreSQL database DBTrail captures
// with its own login (own-login.fixtures.ts), with what DBTrail's port does.
const pg = (capture_forwarding?: string, d: Partial<StatusResponse['dbtrail']> = {}, turn_on?: StatusResponse['turn_on']): StatusResponse => ({
  ...fx.pgStatusOwn,
  dbtrail: { ...fx.pgStatusOwn.dbtrail, capture_forwarding, ...d },
  turn_on: turn_on ?? fx.pgStatusOwn.turn_on,
});

type Reply = { status: number; body: unknown } | (() => Response | Promise<Response>);

// open renders the tab on a plugin that answers the status with statuses in
// order (the last from then on, 'fail' an error) and each press with
// forwards in order.
const open = async (statuses: (StatusResponse | 'fail')[], forwards: Reply[] = []) => {
  const calls: { path: string; method: string }[] = [];
  let s = 0;
  let f = 0;
  const pluginFetch = async (path: string, init?: RequestInit): Promise<Response> => {
    const method = init?.method ?? 'GET';
    calls.push({ path, method });
    if (path.startsWith('/api/status')) {
      const st = statuses[Math.min(s++, statuses.length - 1)];
      return st === 'fail' ? json(500, { error: 'the status broke' }) : json(200, st);
    }
    if (path.startsWith('/api/forward') && method === 'POST') {
      if (forwards.length === 0) throw new Error('no press was expected');
      const r = forwards[Math.min(f++, forwards.length - 1)];
      return typeof r === 'function' ? r() : json(r.status, r.body);
    }
    return json(404, { error: `not in this test: ${path}` });
  };
  host = document.createElement('div');
  document.body.appendChild(host);
  root = createRoot(host);
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  await act(async () =>
    root?.render(
      <QueryClientProvider client={client}>
        <DBTrailTab pluginFetch={pluginFetch} k8sCluster="main" namespace="ns" instanceName="db" />
      </QueryClientProvider>
    )
  );
  await settle();
  const el = host;
  const text = () => el.textContent ?? '';
  const button = (name: string) => [...el.querySelectorAll('button')].find((b) => b.textContent === name);
  const line = () => el.querySelector('[data-testid="forward-line"]')?.textContent ?? null;
  const presses = () => calls.filter((c) => c.path.startsWith('/api/forward'));
  const statusReads = () => calls.filter((c) => c.path.startsWith('/api/status')).length;
  const alert = (severity: 'Success' | 'Info' | 'Warning' | 'Error') =>
    [...el.querySelectorAll(`.MuiAlert-standard${severity}`)].map((a) => a.textContent ?? '');
  const refetch = async () => {
    // What the 30-second timer does: the status is read again.
    await act(async () => client.refetchQueries());
    await settle();
  };
  return { el, text, button, line, presses, statusReads, alert, refetch, client };
};

const severityOf: Record<string, 'Success' | 'Info' | 'Warning' | 'Error'> = {
  capture_account: 'Success',
  forwarding_user: 'Info',
  off: 'Warning',
  refused: 'Error',
  old_dbtrail: 'Info',
  unknown: 'Warning',
  not_asked: 'Info',
};

describe('the line about DBTrail\'s port', () => {
  // Each status case of the fixture: the backend's TestForwardStatus checks
  // the plugin answers capture_forwarding for that server.
  for (const [name, c] of Object.entries(fixtures.status)) {
    it(name, async () => {
      const server = c.server as Record<string, unknown>;
      const user = typeof server.source_user === 'string' ? server.source_user : ACCOUNT;
      const reason = 'reason' in c ? c.reason : undefined;
      const t = await open([pg(c.capture_forwarding || undefined, { source_user: user, capture_forwarding_reason: reason })]);
      expect(t.line()).toBe(c.line || null);
      if (c.line) expect(forwardingLineText(c.capture_forwarding, user, reason)).toBe(c.line);
      expect(!!t.button(forwardButtonLabel(user))).toBe(c.capture_forwarding === 'not_asked');
      expect(t.text()).not.toMatch(/MySQL|MariaDB/);
      expect(t.presses()).toHaveLength(0);
    });
  }

  it('is not on a MySQL database, and nothing is asked', async () => {
    // As if a plugin sent a state for it: the tab still offers nothing there.
    const my = fx.mysqlStatusOwn as StatusResponse;
    const t = await open([{ ...my, dbtrail: { ...my.dbtrail, capture_forwarding: 'not_asked' } }]);
    expect(t.line()).toBeNull();
    expect(t.text()).not.toContain("DBTrail's port may");
    expect([...t.el.querySelectorAll('button')].some((b) => (b.textContent ?? '').startsWith('Let DBTrail'))).toBe(false);
  });

  it('is not shown on a status that could not be read again', async () => {
    const t = await open([pg('not_asked'), 'fail']);
    expect(t.line()).not.toBeNull();
    await t.refetch();
    expect(t.text()).toContain('could not be read again');
    expect(t.line()).toBeNull();
    expect(t.button(forwardButtonLabel(ACCOUNT))).toBeUndefined();
  });

  // The backend's own reasons, as Turn on DBTrail shows them: one that could
  // not check the permission reads as that.
  for (const [name, turnOn, said] of [
    ['no registration token', { configured: false }, 'The plugin has no registration token, so it cannot ask DBTrail for this.'],
    [
      'a registration token the plugin cannot use',
      { configured: false, problem: 'the Secret dbtrail-registration has no key registration-token' },
      'The plugin cannot ask DBTrail for this: the Secret dbtrail-registration has no key registration-token.',
    ],
    [
      'no permission',
      { configured: true, not_allowed: 'you may not update this database in OpenEverest (action update on instances)' },
      'You cannot ask DBTrail for this: you may not update this database in OpenEverest (action update on instances).',
    ],
    [
      'a permission that could not be checked',
      { configured: true, not_allowed: 'whether you may turn on DBTrail for this database could not be checked: the OpenEverest API answered HTTP 502' },
      "The button is not shown: whether you may let DBTrail's port forward with DBTrail's own login for this database could not be checked: the OpenEverest API answered HTTP 502.",
    ],
  ] as const) {
    it(`says why there is no button: ${name}`, async () => {
      const t = await open([pg('not_asked', {}, turnOn as StatusResponse['turn_on'])]);
      const got = 'problem' in turnOn ? forwardOffText(turnOn.problem) : 'not_allowed' in turnOn ? forwardNotAllowedText(turnOn.not_allowed) : forwardNoTokenText;
      expect(got).toBe(said);
      expect(t.text()).toContain(said);
      expect(t.button(forwardButtonLabel(ACCOUNT))).toBeUndefined();
    });
  }

  it('never asks while the status is read again', async () => {
    const t = await open([pg('not_asked')]);
    for (let i = 0; i < 4; i++) await t.refetch();
    expect(t.statusReads()).toBeGreaterThanOrEqual(5);
    expect(t.presses()).toHaveLength(0);
  });
});

describe('a press', () => {
  // The press time, as the result says it.
  const PRESSED = new Date(2026, 11, 25, 14, 7).getTime();
  const when = `At ${new Date(PRESSED).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })}`;
  const banner = (t: Awaited<ReturnType<typeof open>>) =>
    t.el.querySelector('[data-testid="forward-result"], [data-testid="forward-failure"]')?.textContent ?? null;
  const press = async (t: Awaited<ReturnType<typeof open>>) => {
    vi.spyOn(Date, 'now').mockReturnValue(PRESSED);
    await act(async () => t.button(forwardButtonLabel(ACCOUNT))?.click());
    await settle();
  };
  // A status read that could not read DBTrail's list: no state, and the error.
  const unread = pg(undefined, { error: "DBTrail's web interface does not answer at http://dbtrail:8080", registered: false, server: undefined, source_user: undefined });
  const resultOf = (c: (typeof fixtures.answers)[keyof typeof fixtures.answers]): ForwardResult => ({
    state: c.state,
    message: c.message,
    ...('warning' in c ? { warning: c.warning } : {}),
  });

  // Each answer case of the fixture, as the backend's TestForwardAnswers
  // produced it, shown as the fixture's shown says: nothing when DBTrail
  // answered without a warning, since the line says what the port does.
  for (const [name, c] of Object.entries(fixtures.answers)) {
    it(name, async () => {
      const t = await open([pg('not_asked'), unread], [{ status: 200, body: resultOf(c) }]);
      await press(t);
      expect(t.presses()).toEqual([{ path: '/api/forward?k8sCluster=main&namespace=ns&instance=db', method: 'POST' }]);
      expect(banner(t)).toBe(c.shown ? c.shown.replace('{time}', when) : null);
      if (c.shown) expect(t.alert('warning' in c && c.warning ? 'Warning' : severityOf[c.state])).toContain(banner(t));
      expect(t.text()).not.toMatch(/MySQL|MariaDB/);
    });
  }

  // What the port does is the line's to say, never a result's.
  it('has no result text that says what the port does', () => {
    const texts = Object.values(fixtures.answers).flatMap((c) => [c.message, c.shown, c.login]);
    texts.push(forwardLostText, forwardUnreadableText, forwardSeeLineText, forwardAnsweredText);
    for (const state of ["capture_account", "forwarding_user", "off"]) texts.push(forwardResultText({ state, message: "" }, ACCOUNT), forwardResultText({ state, message: "" }, ACCOUNT, PRESSED));
    for (const s of texts) expect(s).not.toMatch(/may now forward|may forward|forwards|does not forward|\bnow\b/);
  });

  it('is sent once for two clicks, and says it is running', async () => {
    let release: () => void = () => undefined;
    const gate = new Promise<void>((r) => (release = r));
    const t = await open([pg('not_asked'), pg('capture_account')], [
      async () => {
        await gate;
        return json(200, { state: 'capture_account', message: '' });
      },
    ]);
    const b = t.button(forwardButtonLabel(ACCOUNT));
    await act(async () => {
      b?.click();
      b?.click();
    });
    await settle();
    expect(t.text()).toContain(forwardRunningText);
    expect(b?.disabled).toBe(true);
    release();
    await settle();
    expect(t.presses()).toHaveLength(1);
    // The status read after the press says what is now, and the button goes.
    expect(t.line()).toBe(forwardingLineText('capture_account', ACCOUNT));
    expect(t.button(forwardButtonLabel(ACCOUNT))).toBeUndefined();
    expect(banner(t)).toMatch(/^At .+ DBTrail answered. /);
  });

  it("shows the plugin's refusal with its reason and the time", async () => {
    const why = "DBTrail connects to this database as postgres, not with its own login dbtrail_db, so the plugin does not let its port forward with that account. Create DBTrail's own login first, in this section";
    const t = await open([pg('not_asked')], [{ status: 409, body: { error: why } }]);
    await press(t);
    expect(forwardNotAskedText(why)).toBe(`DBTrail was not asked: ${why}.`);
    expect(t.alert('Error')).toEqual([`${when}: ${forwardNotAskedText(why)}`]);
  });

  it('says how it ended is not known when no answer arrives', async () => {
    vi.spyOn(console, 'error').mockImplementation(() => undefined);
    const t = await open([pg('not_asked')], [
      () => {
        throw new TypeError('Failed to fetch');
      },
    ]);
    await press(t);
    expect(t.alert('Warning')).toEqual([`${when}: ${forwardLostText}`]);
    expect(forwardLostText).toBe(
      "The answer did not arrive, so how this ended is not known. The line above says what DBTrail's port does once the tab has read DBTrail again."
    );
    expect(t.presses()).toHaveLength(1);
  });

  it('says it was refused when something in front of the plugin refuses', async () => {
    const t = await open([pg('not_asked')], [() => new Response('no', { status: 403 })]);
    await press(t);
    expect(t.alert('Error')).toEqual([`${when}: ${forwardDeniedText(403)}`]);
  });

  it('reads an answer that is not a result as not known', async () => {
    const t = await open([pg('not_asked')], [{ status: 200, body: { hello: 1 } }]);
    await press(t);
    expect(t.alert('Warning')).toEqual([`${when}: ${forwardLostText}`]);
  });

  it('clears the result on the next press', async () => {
    let release: () => void = () => undefined;
    const gate = new Promise<void>((r) => (release = r));
    const t = await open([pg('not_asked')], [
      { status: 409, body: { error: 'DBTrail does not record this database yet: press Turn on DBTrail first' } },
      async () => {
        await gate;
        return json(409, { error: 'the same reason' });
      },
    ]);
    await press(t);
    expect(banner(t)).not.toBeNull();
    await act(async () => t.button(forwardButtonLabel(ACCOUNT))?.click());
    await settle();
    expect(banner(t)).toBeNull();
    release();
    await settle();
    expect(banner(t)).toBe(`${when}: ${forwardNotAskedText('the same reason')}`);
    expect(t.presses()).toHaveLength(2);
  });

  // The text stays while the status says the state the press left, and goes
  // when a later read says another.
  const warned = fixtures.answers['capture account with a warning'];
  const after = async (...later: StatusResponse[]) => {
    const t = await open([pg('not_asked'), pg('capture_account'), ...later], [{ status: 200, body: resultOf(warned) }]);
    await press(t);
    expect(banner(t)).toBe(warned.shown.replace('{time}', when));
    for (let i = 0; i < later.length; i++) await t.refetch();
    return banner(t);
  };
  it('keeps the warning while the status says what DBTrail answered', async () => {
    expect(await after(pg('capture_account'))).toBe(warned.shown.replace('{time}', when));
  });
  it('clears the result when the state changes', async () => {
    expect(await after(pg('off'))).toBeNull();
  });
  it("keeps the result when the status could not read DBTrail's list", async () => {
    expect(await after(unread)).toBe(warned.shown.replace('{time}', when));
  });
  it('clears the result on an empty state without an error', async () => {
    expect(await after(pg(undefined))).toBeNull();
  });
  it('clears the result when DBTrail captures this database with another account', async () => {
    expect(await after(pg(undefined, { source_user: 'postgres' }))).toBeNull();
  });
  it("clears the result when the server is no longer in DBTrail's list", async () => {
    expect(await after(pg(undefined, { registered: false, server: undefined, source_user: undefined }))).toBeNull();
  });
  it('clears the result when two servers may record this database', async () => {
    expect(await after(pg(undefined, { server: undefined, ambiguous: true, candidates: ['db.ns', 'db2.ns'] }))).toBeNull();
  });
  it('clears a refusal once the state changes from the one before the press', async () => {
    const t = await open([pg('not_asked'), pg('not_asked'), pg('capture_account')], [{ status: 200, body: resultOf(fixtures.answers['save_failed']) }]);
    await press(t);
    expect(banner(t)).toBe(fixtures.answers['save_failed'].shown.replace('{time}', when));
    await t.refetch();
    expect(banner(t)).toBeNull();
  });

  // A press DBTrail answered says so in the past, also when nothing else is
  // on screen: the status read after it failed, or could not read the list.
  const answered = async (name: keyof typeof fixtures.answers, later: StatusResponse | 'fail') => {
    const c = fixtures.answers[name];
    const t = await open([pg('not_asked'), later], [{ status: 200, body: resultOf(c) }]);
    await press(t);
    return { t, want: c.shown.replace('{time}', when) };
  };
  it('says DBTrail answered off when the status read after it fails', async () => {
    const { t, want } = await answered('off, the source address', 'fail');
    expect(t.line()).toBeNull();
    expect(banner(t)).toBe(want);
  });
  it("says DBTrail answered forwarding_user when the status read after it cannot read DBTrail's list", async () => {
    const { t, want } = await answered('forwarding user', unread);
    expect(t.line()).toBeNull();
    expect(banner(t)).toBe(want);
  });
  it('keeps the answer beside the line once the status says what the port does', async () => {
    const { t, want } = await answered('capture account', pg('capture_account'));
    expect(t.line()).toBe(forwardingLineText('capture_account', ACCOUNT));
    expect(banner(t)).toBe(want);
    await t.refetch();
    expect(banner(t)).toBe(want);
  });
});

describe('an own-login answer with forwarding', () => {
  it('that cannot be read says so', async () => {
    const logged = vi.spyOn(console, 'error').mockImplementation(() => undefined);
    const pluginFetch = async () => json(200, { ...fx.pgApplied, forwarding: { state: 7 } });
    const got = await applyOwnLogin(pluginFetch, { k8sCluster: 'main', namespace: 'ns', instance: 'db' }, 'h');
    expect(got.forwarding).toEqual({ state: 'unknown', message: forwardUnreadableText });
    expect(logged).toHaveBeenCalledWith("DBTrail's own login: the answer about DBTrail's port is not one.", { state: 7 });
    expect(forwardUnreadableText).toBe(
      "The plugin's answer about DBTrail's port could not be read, so how this ended is not known. The line above says what DBTrail's port does once the tab has read DBTrail again."
    );
  });

  it('that has none has none', async () => {
    const pluginFetch = async () => json(200, { ...fx.pgApplied });
    const got = await applyOwnLogin(pluginFetch, { k8sCluster: 'main', namespace: 'ns', instance: 'db' }, 'h');
    expect(got.forwarding).toBeUndefined();
  });

  it('with an empty sentence from DBTrail is a result', async () => {
    const pluginFetch = async () => json(200, { ...fx.pgApplied, forwarding: { state: 'capture_account', message: '' } });
    const got = await applyOwnLogin(pluginFetch, { k8sCluster: 'main', namespace: 'ns', instance: 'db' }, 'h');
    expect(got.forwarding).toEqual({ state: 'capture_account', message: '', warning: undefined });
  });

  // Only an answer of DBTrail's may come without a sentence: any other state
  // without one is not a result, and reads as one that cannot be read.
  it('without a sentence is a result only when DBTrail answered', async () => {
    for (const state of ['capture_account', 'forwarding_user', 'off']) expect(forwardResultOf({ state, message: '' })).toEqual({ state, message: '', warning: undefined });
    for (const state of ['refused', 'unknown', 'not_asked', 'old_dbtrail', 'new']) expect(forwardResultOf({ state, message: '' })).toBeUndefined();
    const logged = vi.spyOn(console, 'error').mockImplementation(() => undefined);
    const pluginFetch = async () => json(200, { ...fx.pgApplied, forwarding: { state: 'refused', message: '' } });
    const got = await applyOwnLogin(pluginFetch, { k8sCluster: 'main', namespace: 'ns', instance: 'db' }, 'h');
    expect(got.forwarding).toEqual({ state: 'unknown', message: forwardUnreadableText });
    expect(logged).toHaveBeenCalledWith("DBTrail's own login: the answer about DBTrail's port is not one.", { state: 'refused', message: '' });
  });
});

describe('the own-login click', () => {
  const render = async (result: OwnLoginResult) => {
    host = document.createElement('div');
    document.body.appendChild(host);
    root = createRoot(host);
    await act(async () => root?.render(<OwnLoginResultView result={result} />));
    return host;
  };
  // Each answer case of the fixture, as the fixture's login says it.
  for (const [name, c] of Object.entries(fixtures.answers)) {
    it(name, async () => {
      const el = await render({ ...fx.pgApplied, account: ACCOUNT, forwarding: { state: c.state, message: c.message, warning: 'warning' in c ? c.warning : undefined } });
      expect(el.querySelector('[data-testid="forward-result"]')?.textContent).toBe(c.login);
      expect(el.textContent).toBe(fx.pgApplied.message + ownLoginForwardHeading + c.login);
    });
  }

  it('keeps the login a success when asking failed', async () => {
    const c = fixtures.answers['save_failed'];
    const el = await render({ ...fx.pgApplied, forwarding: { state: c.state, message: c.message } });
    const alerts = [...el.querySelectorAll('.MuiAlert-root')];
    expect(ownLoginForwardHeading).toBe("DBTrail's port, after this login:");
    expect(alerts[0].classList.contains('MuiAlert-standardSuccess')).toBe(true);
    expect(alerts[0].textContent).toBe(fx.pgApplied.message);
    expect(alerts[1].classList.contains('MuiAlert-standardError')).toBe(true);
    expect(alerts[1].textContent).toBe(c.message);
  });
});
