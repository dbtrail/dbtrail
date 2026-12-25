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
  forwardNotSavedText,
  forwardUnreadableText,
  ownLoginClickTimeText,
  ownLoginForwardHeading,
  applyOwnLogin,
  forwardNotAllowedText,
  forwardNotAskedText,
  forwardRunningText,
  forwardWarningText,
} from './api';
import { DBTrailTab } from './dbtrail-tab';
import { forwardNotSaved, OwnLoginResultView } from './own-login';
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
  // Each answer case of the fixture, as the backend's TestForwardAnswers
  // produced it, shown as it came.
  for (const [name, c] of Object.entries(fixtures.answers)) {
    it(name, async () => {
      const result: ForwardResult = { state: c.state, message: c.message, ...('warning' in c ? { warning: c.warning } : {}) };
      // The status read after the press carries no state (the plugin could not
      // read DBTrail's list), so the result stays as it came.
      const unread = pg(undefined, { error: "DBTrail's web interface does not answer at http://dbtrail:8080", registered: false, server: undefined, source_user: undefined });
      const t = await open([pg('not_asked'), unread], [{ status: 200, body: result }]);
      await act(async () => t.button(forwardButtonLabel(ACCOUNT))?.click());
      await settle();
      expect(t.presses()).toEqual([{ path: '/api/forward?k8sCluster=main&namespace=ns&instance=db', method: 'POST' }]);
      const shown = t.el.querySelector('[data-testid="forward-result"]');
      expect(shown?.textContent).toBe(c.message + ('warning' in c && c.warning ? forwardWarningText(c.warning) : ''));
      const sev = 'warning' in c && c.warning ? 'Warning' : severityOf[c.state];
      expect(t.alert(sev)).toContain(shown?.textContent);
      expect(t.text()).not.toMatch(/MySQL|MariaDB/);
    });
  }

  it('is sent once for two clicks, and says it is running', async () => {
    let release: () => void = () => undefined;
    const gate = new Promise<void>((r) => (release = r));
    const body = { state: 'capture_account', message: fixtures.answers['capture account'].message };
    const t = await open([pg('not_asked'), pg('capture_account')], [
      async () => {
        await gate;
        return json(200, body);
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
    expect(t.text()).toContain(body.message);
  });

  it('shows the plugin\'s refusal with its reason', async () => {
    const why = 'DBTrail connects to this database as postgres, not with its own login dbtrail_db, so the plugin does not let its port forward with that account. Create DBTrail\'s own login first, in this section';
    const t = await open([pg('not_asked')], [{ status: 409, body: { error: why } }]);
    await act(async () => t.button(forwardButtonLabel(ACCOUNT))?.click());
    await settle();
    expect(t.alert('Error')).toContain(forwardNotAskedText(why));
    expect(forwardNotAskedText(why)).toBe(`DBTrail was not asked: ${why}.`);
  });

  it('says how it ended is not known when no answer arrives', async () => {
    vi.spyOn(console, 'error').mockImplementation(() => undefined);
    const t = await open([pg('not_asked')], [
      () => {
        throw new TypeError('Failed to fetch');
      },
    ]);
    await act(async () => t.button(forwardButtonLabel(ACCOUNT))?.click());
    await settle();
    expect(t.alert('Warning')).toContain(forwardLostText);
    expect(t.presses()).toHaveLength(1);
  });

  it('says it was refused when something in front of the plugin refuses', async () => {
    const t = await open([pg('not_asked')], [() => new Response('no', { status: 403 })]);
    await act(async () => t.button(forwardButtonLabel(ACCOUNT))?.click());
    await settle();
    expect(t.alert('Error')).toContain(forwardDeniedText(403));
  });

  it('reads an answer that is not a result as not known', async () => {
    const t = await open([pg('not_asked')], [{ status: 200, body: { hello: 1 } }]);
    await act(async () => t.button(forwardButtonLabel(ACCOUNT))?.click());
    await settle();
    expect(t.alert('Warning')).toContain(forwardLostText);
    expect(forwardLostText).toBe(
      "The answer did not arrive, so whether DBTrail's port forwards now is not known. This section says it once the tab reads DBTrail again."
    );
  });

  it("says the press's time", async () => {
    const pressed = new Date(2026, 11, 25, 14, 7).getTime();
    const c = fixtures.answers['capture account'];
    const t = await open([pg('not_asked'), pg('capture_account')], [{ status: 200, body: { state: c.state, message: c.message } }]);
    vi.spyOn(Date, 'now').mockReturnValue(pressed);
    await act(async () => t.button(forwardButtonLabel(ACCOUNT))?.click());
    await settle();
    expect(t.el.querySelector('[data-testid="forward-time"]')?.textContent).toBe(ownLoginClickTimeText(pressed));
    expect(t.text()).toContain(c.message);
  });

  // The result goes once a later reading of the status says something else,
  // and stays while the status agrees with it.
  const banner = (t: Awaited<ReturnType<typeof open>>) =>
    t.el.querySelector('[data-testid="forward-result"], [data-testid="forward-failure"]')?.textContent ?? null;
  for (const [name, answer, after, kept, gone] of [
    ['DBTrail said it may forward', { status: 200, body: { state: 'capture_account', message: fixtures.answers['capture account'].message } }, 'capture_account', true, 'off'],
    ['not known', { status: 200, body: { state: 'unknown', message: fixtures.answers['no answer in time'].message } }, 'not_asked', true, 'capture_account'],
    ['not asked', { status: 409, body: { error: 'DBTrail does not record this database yet: press Turn on DBTrail first' } }, 'not_asked', true, 'capture_account'],
  ] as const) {
    it(`goes when the status says otherwise: ${name}`, async () => {
      const t = await open([pg('not_asked'), pg(after), pg(gone || undefined)], [answer]);
      await act(async () => t.button(forwardButtonLabel(ACCOUNT))?.click());
      await settle();
      expect(banner(t) !== null).toBe(kept);
      await t.refetch();
      expect(banner(t)).toBeNull();
      expect(t.el.querySelector('[data-testid="forward-time"]')).toBeNull();
    });
  }

  // An empty state keeps the result only when the plugin could not read
  // DBTrail's list. Without that error, it is a list that says something
  // else, and the result goes.
  const said = async (after: StatusResponse) => {
    const c = fixtures.answers["capture account"];
    const t = await open([pg("not_asked"), pg("capture_account"), after], [{ status: 200, body: { state: c.state, message: c.message } }]);
    await act(async () => t.button(forwardButtonLabel(ACCOUNT))?.click());
    await settle();
    expect(banner(t)).toBe(c.message);
    await t.refetch();
    return banner(t);
  };
  it("keeps the result when the status could not read DBTrail's list", async () => {
    expect(await said(pg(undefined, { error: "DBTrail's web interface does not answer at http://dbtrail:8080", registered: false, server: undefined, source_user: undefined }))).toBe(fixtures.answers["capture account"].message);
  });
  it("removes the result on an empty state without an error", async () => {
    expect(await said(pg(undefined))).toBeNull();
  });
  it("removes the result when DBTrail captures this database with another account", async () => {
    expect(await said(pg(undefined, { source_user: "postgres" }))).toBeNull();
  });
  it("removes the result when the server is no longer in DBTrail's list", async () => {
    expect(await said(pg(undefined, { registered: false, server: undefined, source_user: undefined }))).toBeNull();
  });
  it("removes the result when two servers may record this database", async () => {
    expect(await said(pg(undefined, { server: undefined, ambiguous: true, candidates: ["db.ns", "db2.ns"] }))).toBeNull();
  });

  // The answer was lost and DBTrail saved it: the first reading after the
  // press says so, the "not known" result goes, and the line keeps what the
  // lost answer would have carried about the warning.
  it("keeps the warning sentence when a lost answer was saved", async () => {
    const c = fixtures.answers["no answer in time"];
    const t = await open([pg("not_asked"), pg("capture_account")], [{ status: 200, body: { state: c.state, message: c.message } }]);
    await act(async () => t.button(forwardButtonLabel(ACCOUNT))?.click());
    await settle();
    expect(banner(t)).toBeNull();
    expect(t.line()).toBe(fixtures.status.told.line);
    expect(t.text()).toContain("A warning DBTrail may have about dbtrail_db is not shown here: DBTrail gives it only to a caller with full access.");
  });

  // The answer was lost and the first reading after the press still says
  // DBTrail was not told: the result says so, with the button there.
  it("says a lost answer was not saved once the status says so", async () => {
    const c = fixtures.answers["no answer in time"];
    const t = await open([pg("not_asked")], [{ status: 200, body: { state: c.state, message: c.message } }]);
    await act(async () => t.button(forwardButtonLabel(ACCOUNT))?.click());
    await settle();
    expect(banner(t)).toBe(forwardNotSavedText(ACCOUNT));
    expect(forwardNotSavedText(ACCOUNT)).toBe(
      "DBTrail's list, read after this press, does not show the answer saved: it says DBTrail's port does not forward with dbtrail_db. You can press the button again."
    );
    expect(t.button(forwardButtonLabel(ACCOUNT))).toBeDefined();
  });

  it("keeps a lost answer not known until a reading comes after it", () => {
    const lost = { running: false, result: { state: "unknown", message: "x" }, at: 1, before: "not_asked", readsAt: 3 };
    expect(forwardNotSaved(lost, pg("not_asked"), false, 3)).toBe(false);
    expect(forwardNotSaved(lost, pg("not_asked"), false, 4)).toBe(true);
    expect(forwardNotSaved(lost, pg("not_asked"), true, 4)).toBe(false);
  });

  // Each condition apart: with all the others met, it alone says no.
  it("says not saved only of a result that is not known", () => {
    const refused = { running: false, result: { state: "refused", message: "x" }, at: 1, before: "not_asked", readsAt: 3 };
    expect(forwardNotSaved(refused, pg("not_asked"), false, 4)).toBe(false);
  });
  it("says not saved only when DBTrail was not told before the press", () => {
    const lost = { running: false, result: { state: "unknown", message: "x" }, at: 1, readsAt: 3 };
    expect(forwardNotSaved({ ...lost, before: "not_asked" }, pg("not_asked"), false, 4)).toBe(true);
    expect(forwardNotSaved({ ...lost, before: undefined }, pg("not_asked"), false, 4)).toBe(false);
    expect(forwardNotSaved({ ...lost, before: "off" }, pg("not_asked"), false, 4)).toBe(false);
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
      "The plugin's answer about DBTrail's port could not be read, so whether DBTrail's port forwards now is not known. This section says it once the tab reads DBTrail again."
    );
  });

  it('that has none has none', async () => {
    const pluginFetch = async () => json(200, { ...fx.pgApplied });
    const got = await applyOwnLogin(pluginFetch, { k8sCluster: 'main', namespace: 'ns', instance: 'db' }, 'h');
    expect(got.forwarding).toBeUndefined();
  });
});

describe('the own-login click', () => {
  it('shows forwarding apart from the login', async () => {
    const c = fixtures.answers['capture account'];
    const result: OwnLoginResult = { ...fx.pgApplied, forwarding: { state: c.state, message: c.message } };
    host = document.createElement('div');
    document.body.appendChild(host);
    root = createRoot(host);
    await act(async () => root?.render(<OwnLoginResultView result={result} />));
    const text = host.textContent ?? '';
    expect(ownLoginForwardHeading).toBe("DBTrail's port, after this login:");
    expect(text).toBe(fx.pgApplied.message + ownLoginForwardHeading + c.message);
    expect(host.querySelector('.MuiAlert-standardSuccess[data-testid="forward-result"]')?.textContent).toBe(c.message);
  });

  it('keeps the login a success when asking failed', async () => {
    const c = fixtures.answers['save_failed'];
    const result: OwnLoginResult = { ...fx.pgApplied, forwarding: { state: c.state, message: c.message } };
    host = document.createElement('div');
    document.body.appendChild(host);
    root = createRoot(host);
    await act(async () => root?.render(<OwnLoginResultView result={result} />));
    const alerts = [...host.querySelectorAll('.MuiAlert-root')];
    expect(alerts[0].classList.contains('MuiAlert-standardSuccess')).toBe(true);
    expect(alerts[0].textContent).toBe(fx.pgApplied.message);
    expect(alerts[1].classList.contains('MuiAlert-standardError')).toBe(true);
    expect(alerts[1].textContent).toBe(c.message);
  });
});
