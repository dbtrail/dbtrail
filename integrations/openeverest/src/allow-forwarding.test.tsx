import { act } from 'react';
import { createRoot, Root } from 'react-dom/client';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { afterEach, describe, expect, it } from 'vitest';
import type { ForwardResult, StatusResponse } from './api';
import {
  allowForwarding,
  allowForwardingDeniedText,
  allowForwardingLostText,
  forwardOfferText,
  forwardPortText,
  forwardResultGood,
  forwardResultText,
} from './api';
import { DBTrailTab } from './dbtrail-tab';

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

let root: Root | null = null;
let host: HTMLElement | null = null;

afterEach(async () => {
  await act(async () => root?.unmount());
  host?.remove();
  root = null;
  host = null;
});

const settle = async () => {
  for (let i = 0; i < 8; i++) {
    await act(async () => {
      await new Promise((r) => setTimeout(r, 0));
    });
  }
};

const portRefused =
  'the PostgreSQL port does not serve server "db.ns": it has no forwarding user, and forwarding as the account DBTrail captures with is turned off for it.';

// recorded is a database DBTrail records, with what the status says about
// its copy and about its port.
const recorded = (family: 'mysql' | 'postgres', d: Partial<StatusResponse['dbtrail']>): StatusResponse => ({
  provider: family === 'mysql' ? 'percona-xtradb-cluster' : 'provider-cloudnative-pg',
  family,
  supported: true,
  capture: { checked: true, ready: true, checks: [] },
  history: { configured: false },
  turn_on: { configured: true },
  dbtrail: { configured: true, registered: true, server: { id: 'srv1', name: 'db.ns', state: 'running' }, ...d },
});

type Answer = ForwardResult | Error;

// open renders the tab on a backend that answers the statuses in order (the
// last one from then on) and every click with answer.
const open = async (statuses: StatusResponse[], answer?: Answer) => {
  const calls: { path: string; method: string; body: unknown }[] = [];
  let asked = 0;
  const json = (status: number, body: unknown) =>
    new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } });
  const pluginFetch = async (path: string, init?: RequestInit): Promise<Response> => {
    calls.push({ path, method: init?.method ?? 'GET', body: init?.body });
    if (path.startsWith('/api/status')) return json(200, statuses[Math.min(asked++, statuses.length - 1)]);
    if (path.startsWith('/api/own-login')) return json(503, { error: 'not part of this test' });
    if (answer instanceof Error) return json(409, { error: answer.message });
    return json(200, answer);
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
  const button = (text: string) => [...el.querySelectorAll('button')].find((b) => b.textContent === text);
  const click = async (text: string) => {
    const b = button(text);
    expect(b, `button ${text} in: ${el.textContent}`).toBeTruthy();
    await act(async () => b?.click());
    await settle();
  };
  const posts = (prefix: string) => calls.filter((c) => c.path.startsWith(prefix));
  return { el, button, click, calls, posts };
};

const waiting = recorded('postgres', {
  copy: { state: 'ready' },
  port_refused: portRefused,
  source_user: 'dbtrail_db',
  reports: { button: true, forward: true },
});

describe('forwardResultText', () => {
  const cases: [string, ForwardResult, string, boolean][] = [
    [
      'allowed',
      { server: 'db.ns', forward: 'on' },
      "DBTrail's PostgreSQL port may now send to the database, as DBTrail's own login, what the copy does not answer: reads only, and only of tables of the copy.",
      true,
    ],
    [
      'allowed, with a warning',
      { server: 'db.ns', forward: 'on', forward_warning: 'the role is a superuser' },
      "DBTrail's PostgreSQL port may now send to the database, as DBTrail's own login, what the copy does not answer: reads only, and only of tables of the copy. DBTrail warns about that login: the role is a superuser.",
      true,
    ],
    [
      'nothing to allow',
      { server: 'db.ns', forward: 'nothing' },
      "There was nothing to allow: DBTrail's port already answers for this database, or forwards with an account of the server's own.",
      true,
    ],
    [
      'the published account',
      { server: 'db.ns', forward: 'needs_own_login' },
      "DBTrail connects with the account OpenEverest publishes, which can do everything, so the plugin does not let the port use it. Create DBTrail's own login below: the plugin then lets the port send to the database, as that login, what the copy does not answer.",
      false,
    ],
    [
      'an older DBTrail',
      { server: 'db.ns', forward: 'old_dbtrail' },
      "DBTrail's PostgreSQL port does not answer for this database yet: this DBTrail does not let the plugin allow it to forward, so it is older than this plugin. Upgrade DBTrail and its chart.",
      false,
    ],
    [
      'no answer',
      { server: 'db.ns', forward: 'maybe', forward_note: 'DBTrail did not answer (HTTP 502)' },
      "DBTrail's answer about its PostgreSQL port did not arrive, so the port may or may not forward now. DBTrail did not answer (HTTP 502). The card above shows whether the port answers for this database.",
      false,
    ],
    [
      'refused',
      { server: 'db.ns', forward: 'refused', forward_note: 'the source is not a service name inside the cluster' },
      "DBTrail did not let its PostgreSQL port forward as DBTrail's own login. the source is not a service name inside the cluster.",
      false,
    ],
    [
      'a word of a newer plugin',
      { server: 'db.ns', forward: 'later' },
      "The plugin answered about DBTrail's PostgreSQL port with a word this tab does not know. Reload the tab.",
      false,
    ],
    [
      'no word',
      { server: 'db.ns' },
      "The plugin answered about DBTrail's PostgreSQL port with a word this tab does not know. Reload the tab.",
      false,
    ],
  ];
  for (const [name, result, text, good] of cases) {
    it(name, () => {
      expect(forwardResultText(result)).toBe(text);
      expect(forwardResultGood(result)).toBe(good);
    });
  }
});

describe('what the tab says before a click', () => {
  it("a refused port says what this tab does about it, and never offers the published account", () => {
    expect(forwardPortText(undefined)).toBe('');
    expect(forwardPortText({})).toBe('');
    expect(forwardPortText({ needs_own_login: true })).toContain("create DBTrail's own login below first");
    expect(forwardPortText({ needs_own_login: true, button: true, forward: true })).toContain("create DBTrail's own login below first");
    expect(forwardPortText({ forward: true, button: true })).toBe("From this tab: Allow forwarding below allows it for DBTrail's own login.");
    // Without the button (no registration token, or a user who may not
    // update the database) the tab promises nothing.
    expect(forwardPortText({ forward: true })).toBe('');
  });
});

describe('the Allow forwarding button', () => {
  it('confirms first, sends one click, shows the result and reads the status again', async () => {
    const after = recorded('postgres', { copy: { state: 'ready' }, port_line: 'kubectl run psql', source_user: 'dbtrail_db' });
    const t = await open([waiting, after], { server: 'db.ns', forward: 'on' });
    expect(t.el.querySelector('[data-testid="forward-port-text"]')?.textContent).toBe(
      "From this tab: Allow forwarding below allows it for DBTrail's own login."
    );
    await t.click('Allow forwarding');
    expect(t.posts('/api/allow-forwarding')).toEqual([]);
    expect(t.el.textContent).toContain(forwardOfferText);
    await t.click('Confirm and allow');
    expect(t.posts('/api/allow-forwarding')).toEqual([
      { path: '/api/allow-forwarding?k8sCluster=main&namespace=ns&instance=db', method: 'POST', body: undefined },
    ]);
    expect(t.el.querySelector('[data-testid="forward-result"]')?.textContent).toContain(
      "DBTrail's PostgreSQL port may now send to the database"
    );
    expect(t.calls.filter((c) => c.path.startsWith('/api/status')).length).toBe(2);
    // The port answers now: the button is gone, the result and the line stay.
    expect(t.button('Allow forwarding')).toBeUndefined();
    expect(t.el.textContent).toContain('kubectl run psql');
  });

  it('Cancel sends nothing', async () => {
    const t = await open([waiting], { server: 'db.ns', forward: 'on' });
    await t.click('Allow forwarding');
    await t.click('Cancel');
    expect(t.posts('/api/allow-forwarding')).toEqual([]);
    expect(t.button('Allow forwarding')).toBeTruthy();
  });

  it('is not offered without the button, on MySQL, or for the published account', async () => {
    let t = await open([recorded('postgres', { copy: { state: 'ready' }, port_refused: portRefused, reports: { forward: true } })]);
    expect(t.button('Allow forwarding')).toBeUndefined();
    expect(t.el.querySelector('[data-testid="allow-forwarding"]')).toBeNull();
    expect(t.el.querySelector('[data-testid="forward-port-text"]')).toBeNull();
    await act(async () => root?.unmount());
    host?.remove();
    t = await open([recorded('mysql', { copy: { state: 'none', command: 'dbtrail snapshot run db.ns' } })]);
    expect(t.button('Allow forwarding')).toBeUndefined();
    // The first full read stays a command.
    expect(t.el.textContent).toContain('dbtrail snapshot run db.ns in the DBTrail pod');
    await act(async () => root?.unmount());
    host?.remove();
    t = await open([
      recorded('postgres', { copy: { state: 'ready' }, port_refused: portRefused, source_user: 'postgres', reports: { needs_own_login: true } }),
    ]);
    expect(t.button('Allow forwarding')).toBeUndefined();
    expect(t.el.querySelector('[data-testid="forward-port-text"]')?.textContent).toContain("create DBTrail's own login below first");
  });

  it("shows the plugin's refusal as it came", async () => {
    const t = await open(
      [waiting],
      new Error("DBTrail's port is being allowed to forward for this database. Wait for that to end: the tab then shows whether the port answers for it")
    );
    await t.click('Allow forwarding');
    await t.click('Confirm and allow');
    expect(t.el.textContent).toContain("DBTrail's port is being allowed to forward for this database. Wait for that to end");
    expect(t.button('Allow forwarding')).toBeTruthy();
  });

  it('a click DBTrail refused is drawn as a warning', async () => {
    const t = await open([waiting], { server: 'db.ns', forward: 'refused', forward_note: 'the source is not a service name inside the cluster' });
    await t.click('Allow forwarding');
    await t.click('Confirm and allow');
    const result = t.el.querySelector('[data-testid="forward-result"]');
    expect(result?.textContent).toContain('the source is not a service name inside the cluster');
    expect(result?.className).toContain('Warning');
  });
});

describe('allowForwarding', () => {
  const ref = { k8sCluster: 'main', namespace: 'ns', instance: 'db' };
  const json = (status: number, body: unknown) => new Response(JSON.stringify(body), { status });
  it("an answer that is not the plugin's leaves the outcome open", async () => {
    await expect(allowForwarding(async () => json(200, { ok: true }), ref)).rejects.toThrow(allowForwardingLostText);
    await expect(allowForwarding(async () => new Response('<html>', { status: 502 }), ref)).rejects.toThrow(
      `${allowForwardingLostText} (HTTP 502)`
    );
    await expect(
      allowForwarding(async () => {
        throw new TypeError('network');
      }, ref)
    ).rejects.toThrow(allowForwardingLostText);
  });
  it('a refusal in front of the plugin says so', async () => {
    await expect(allowForwarding(async () => new Response('', { status: 403 }), ref)).rejects.toThrow(allowForwardingDeniedText(403));
  });
  it("the plugin's own error is passed on", async () => {
    await expect(allowForwarding(async () => json(409, { error: 'DBTrail does not record this database yet' }), ref)).rejects.toThrow(
      'DBTrail does not record this database yet'
    );
  });
});
