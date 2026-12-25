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
  forwardNotAllowedText,
  forwardNotAskedText,
  forwardRunningText,
  forwardWarningText,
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
      const t = await open([pg(c.capture_forwarding || undefined, { source_user: user })]);
      expect(t.line()).toBe(c.line || null);
      if (c.line) expect(forwardingLineText(c.capture_forwarding, user)).toBe(c.line);
      expect(!!t.button(forwardButtonLabel(user))).toBe(c.capture_forwarding === 'not_asked');
      expect(t.text()).not.toMatch(/MySQL|MariaDB/);
      expect(t.presses()).toHaveLength(0);
    });
  }

  it('is not on a MySQL database, and nothing is asked', async () => {
    const t = await open([fx.mysqlStatusOwn as StatusResponse]);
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

  it('says why there is no button without a registration token or the permission', async () => {
    let t = await open([pg('not_asked', {}, { configured: false })]);
    expect(t.text()).toContain(forwardNoTokenText);
    expect(t.button(forwardButtonLabel(ACCOUNT))).toBeUndefined();
    await act(async () => root?.unmount());
    host?.remove();
    t = await open([pg('not_asked', {}, { configured: true, not_allowed: 'you may not update this database' })]);
    expect(t.text()).toContain(forwardNotAllowedText);
    expect(t.button(forwardButtonLabel(ACCOUNT))).toBeUndefined();
  });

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
      const t = await open([pg('not_asked')], [{ status: 200, body: result }]);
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
    expect(text).toBe(fx.pgApplied.message + "DBTrail's port, asked right after:" + c.message);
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
