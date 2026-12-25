import { act } from 'react';
import { createRoot, Root } from 'react-dom/client';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { afterEach, describe, expect, it } from 'vitest';
import type { ReportsResult, StatusResponse, TurnOnResponse } from './api';
import {
  copyText,
  prepareReports,
  prepareReportsDeniedText,
  prepareReportsLostText,
  reportsOfferText,
  reportsPortText,
  reportsResultGood,
  reportsResultText,
  turnOnReportsBox,
  turnOnReportsLabel,
  turnOnResultText,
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
// its copy and about preparing reports.
const recorded = (
  family: 'mysql' | 'postgres',
  d: Partial<StatusResponse['dbtrail']>,
  state = 'running'
): StatusResponse => ({
  provider: family === 'mysql' ? 'percona-xtradb-cluster' : 'provider-cloudnative-pg',
  family,
  supported: true,
  capture: { checked: true, ready: true, checks: [] },
  history: { configured: false },
  turn_on: { configured: true },
  dbtrail: { configured: true, registered: true, server: { id: 'srv1', name: 'db.ns', state }, ...d },
});

const noCopy = { state: 'none', command: 'dbtrail snapshot run db.ns' };

const absent = (family: 'mysql' | 'postgres'): StatusResponse => ({
  ...recorded(family, {}),
  dbtrail: { configured: true, registered: false, address: 'db.ns.svc:3306' },
  turn_on:
    family === 'mysql'
      ? { configured: true, account: 'root', address: 'db-haproxy.ns.svc:3306', databases: [{ name: 'shop' }] }
      : { configured: true, account: 'postgres', address: 'db-rw.ns.svc:5432', slot: 'bintrail_shop', publication: 'bintrail_pub' },
});

type Answer = ReportsResult | TurnOnResponse | Error | (() => Response);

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
    if (typeof answer === 'function') return answer();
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
  const row = () => [...el.querySelectorAll('[data-testid="reports-text"]')].map((p) => p.textContent);
  return { el, button, click, calls, posts, row };
};

describe('reportsResultText', () => {
  it.each<[string, ReportsResult, string[], boolean]>([
    [
      'started',
      { server: 'db.ns', read: 'started' },
      ['DBTrail started the first full read of this database into the copy that reports read. The Reports row shows how it goes.'],
      true,
    ],
    [
      'running already',
      { server: 'db.ns', read: 'running' },
      ['A full read of this database was running already, so none was started. The Reports row shows how it goes.'],
      true,
    ],
    [
      'another job runs',
      { server: 'db.ns', read: 'busy', read_note: 'an update of the copy runs for this server' },
      [
        "Another job of this database's server runs in DBTrail, so no full read was started. an update of the copy runs for this server. Press Prepare reports again when it ends.",
      ],
      false,
    ],
    ['a copy exists', { server: 'db.ns', read: 'ready' }, ['DBTrail already has a copy of this database, so no full read was started.'], true],
    [
      'full reads off',
      { server: 'db.ns', read: 'off' },
      ['Full reads are turned off where DBTrail starts, so none was started. Turn them on there and restart DBTrail.'],
      false,
    ],
    [
      'not known',
      { server: 'db.ns', read: 'unknown', read_note: 'DBTrail could not read its snapshot folders to say whether a copy exists.' },
      [
        'No full read was started, because DBTrail did not say whether it already has a copy. DBTrail could not read its snapshot folders to say whether a copy exists.',
      ],
      false,
    ],
    [
      'refused',
      { server: 'db.ns', read: 'refused', read_note: 'DBTrail did not accept it: this server has no local snapshot folder', read_command: "dbtrail snapshot run 'my shop'" },
      [
        "The full read was not started. DBTrail did not accept it: this server has no local snapshot folder. Or run dbtrail snapshot run 'my shop' in the DBTrail pod.",
      ],
      false,
    ],
    [
      'an older DBTrail',
      { server: 'db.ns', read: 'old_dbtrail', read_command: 'dbtrail snapshot run db.ns' },
      [
        'The full read was not started: this DBTrail does not let the plugin start one, so it is older than this plugin. Upgrade DBTrail and its chart. Or run dbtrail snapshot run db.ns in the DBTrail pod.',
      ],
      false,
    ],
    [
      'no answer',
      { server: 'db.ns', read: 'maybe', read_note: 'DBTrail did not answer within the 25s the plugin gives one click', read_command: 'dbtrail snapshot run db.ns' },
      [
        "DBTrail's answer to the start of the full read did not arrive, so it may have started. DBTrail did not answer within the 25s the plugin gives one click. The Reports row shows whether it did. Or run dbtrail snapshot run db.ns in the DBTrail pod.",
      ],
      false,
    ],
    [
      'PostgreSQL, forwarding on, a copy there',
      { server: 'db.ns', read: 'ready', forward: 'on', forward_warning: 'the role is a superuser' },
      [
        'DBTrail already has a copy of this database, so no full read was started.',
        "DBTrail's PostgreSQL port may now send to the database, as DBTrail's own login, what the copy does not answer: reads only, and only of tables of the copy. DBTrail warns about that login: the role is a superuser.",
      ],
      true,
    ],
    [
      'PostgreSQL, the published account',
      { server: 'db.ns', read: 'started', forward: 'needs_own_login' },
      [
        'DBTrail started the first full read of this database into the copy that reports read. The Reports row shows how it goes.',
        "DBTrail's PostgreSQL port does not answer for this database yet. DBTrail connects with the account OpenEverest publishes, which can do everything, so the plugin does not let the port use it. Create DBTrail's own login below: the plugin then lets the port send to the database, as that login, what the copy does not answer.",
      ],
      false,
    ],
    [
      'forwarding refused',
      { server: 'db.ns', forward: 'refused', forward_note: 'DBTrail refused it (HTTP 403): no' },
      ["DBTrail did not let its PostgreSQL port forward as DBTrail's own login. DBTrail refused it (HTTP 403): no."],
      false,
    ],
    ['nothing to do', { server: 'db.ns' }, ['There was nothing left to prepare.'], true],
    [
      "a newer plugin's word",
      { server: 'db.ns', read: 'queued', forward: 'later' },
      [
        'The plugin answered about the full read with a word this tab does not know. Reload the tab.',
        "The plugin answered about DBTrail's PostgreSQL port with a word this tab does not know. Reload the tab.",
      ],
      false,
    ],
  ])('%s', (_, result, text, good) => {
    expect(reportsResultText(result)).toEqual(text);
    expect(reportsResultGood(result)).toBe(good);
  });
});

describe('what the tab says before a click', () => {
  it('the row points at the button only when there is one', () => {
    expect(copyText(noCopy, false, true)[1]).toBe('To start it, press Prepare reports below.');
    expect(copyText(noCopy, false, false)[1]).toBe('To start it, run dbtrail snapshot run db.ns in the DBTrail pod.');
    expect(copyText({ state: 'failed', reason: 'Why.', command: 'dbtrail snapshot run db.ns' }, false, true)[0]).toBe(
      "DBTrail's last full read of this database failed. Why. To try again, press Prepare reports below."
    );
    // Full reads off: no button could start one.
    expect(copyText({ state: 'none', reads_off: true }, false, true)[1]).toContain('Full reads are turned off where DBTrail starts');
  });

  it('the confirmation says each step a click takes', () => {
    expect(reportsOfferText({ button: true, read: true })).toHaveLength(1);
    expect(reportsOfferText({ button: true, read: true })[0]).toContain('The read loads the database while it runs');
    expect(reportsOfferText({ button: true, forward: true })).toEqual([
      "DBTrail's PostgreSQL port is allowed to send to the database, as DBTrail's own login, what the copy does not answer: reads only, and only of tables of the copy. The port answers for this database only then.",
    ]);
    expect(reportsOfferText({ button: true, read: true, forward: true })).toHaveLength(2);
  });

  it("a refused port says what this tab does about it, and never offers the published account", () => {
    expect(reportsPortText({ needs_own_login: true, read: true, button: true })).toContain("create DBTrail's own login below first");
    expect(reportsPortText({ forward: true, button: true })).toBe("From this tab: Prepare reports below allows it for DBTrail's own login.");
    // No button (no registration token, or a user who may not): nothing promised.
    expect(reportsPortText({ forward: true })).toBe('');
    expect(reportsPortText(undefined)).toBe('');
  });

  it('the box shows for a new database, and for a saved one only with something to prepare', () => {
    expect(turnOnReportsBox(absent('mysql'), 'add')).toBe(true);
    expect(turnOnReportsBox(recorded('mysql', {}, 'stopped'), 'start')).toBe(false);
    expect(turnOnReportsBox(recorded('mysql', { reports: { read: true } }, 'stopped'), 'start')).toBe(true);
    expect(turnOnReportsBox(recorded('postgres', { reports: { needs_own_login: true } }, 'stopped'), 'start')).toBe(false);
  });
});

describe('Turn on DBTrail says how reports went', () => {
  const started: TurnOnResponse = { started: true, added: true, server: 'db.ns', state: 'pending', snapshot_command: 'dbtrail snapshot run db.ns' };
  it('with the box ticked, the result is about the read, not the command', () => {
    const text = turnOnResultText({ ...started, reports: { server: 'db.ns', read: 'started' } });
    expect(text).toContain('DBTrail started the first full read of this database');
    expect(text).not.toContain('which this does not take');
    expect(text).not.toContain('dbtrail snapshot run');
  });
  it('without it, the command as before', () => {
    expect(turnOnResultText(started)).toContain('needs a first full read, which this does not take: run dbtrail snapshot run db.ns in the DBTrail pod.');
  });
  it('a capture that was on already', () => {
    const text = turnOnResultText({ started: false, already_on: true, added: false, server: 'db.ns', state: 'running', reports: { server: 'db.ns', read: 'ready' } });
    expect(text).toBe(
      'DBTrail already has this database as db.ns and its capture is on: nothing was changed. DBTrail already has a copy of this database, so no full read was started.'
    );
  });
});

describe('the Turn on DBTrail dialog', () => {
  const box = (el: HTMLElement) =>
    [...el.querySelectorAll('label')].find((l) => l.textContent === turnOnReportsLabel)?.querySelector('input') as HTMLInputElement | undefined;

  it('has the box ticked, and sends it', async () => {
    const t = await open([absent('mysql'), recorded('mysql', { copy: { state: 'reading' } }, 'pending')], {
      started: true,
      added: true,
      server: 'db.ns',
      state: 'pending',
      reports: { server: 'db.ns', read: 'started' },
    });
    await t.click('Turn on DBTrail');
    expect(box(t.el)?.checked).toBe(true);
    expect(t.el.textContent).toContain('the read loads the database while it runs');
    expect(t.el.textContent).not.toContain("DBTrail's own login");
    expect(t.posts('/api/turn-on')).toEqual([]);
    await t.click('Confirm and turn on');
    expect(t.posts('/api/turn-on').map((c) => c.body)).toEqual(['{"databases":["shop"],"prepare_reports":true}']);
    expect(t.el.textContent).toContain('DBTrail started the first full read of this database');
  });

  it('unticked, asks for nothing, and ticks again the next time it opens', async () => {
    const t = await open([absent('mysql')], new Error('refused for the test'));
    await t.click('Turn on DBTrail');
    await act(async () => box(t.el)?.click());
    expect(box(t.el)?.checked).toBe(false);
    await t.click('Confirm and turn on');
    expect(t.posts('/api/turn-on').map((c) => c.body)).toEqual(['{"databases":["shop"],"prepare_reports":false}']);
    await t.click('Turn on DBTrail');
    expect(box(t.el)?.checked).toBe(true);
  });

  it("on PostgreSQL, says DBTrail's own login comes first for the port", async () => {
    const t = await open([absent('postgres')]);
    await t.click('Turn on DBTrail');
    expect(box(t.el)?.checked).toBe(true);
    expect(t.el.textContent).toContain(
      "On PostgreSQL, reports through DBTrail's port also need DBTrail's own login: create it below once DBTrail records the database."
    );
  });

  it('a saved server with a copy has no box, and asks for nothing', async () => {
    const t = await open([recorded('mysql', { copy: { state: 'ready' } }, 'stopped')], new Error('refused for the test'));
    await t.click('Turn on DBTrail');
    expect(box(t.el)).toBeUndefined();
    await t.click('Confirm and turn on');
    expect(t.posts('/api/turn-on').map((c) => c.body)).toEqual(['{"databases":[],"prepare_reports":false}']);
  });
});

describe('the Prepare reports button', () => {
  it('confirms first, sends one click, shows the result and reads the status again', async () => {
    const before = recorded('mysql', { copy: noCopy, reports: { button: true, read: true } });
    const after = recorded('mysql', { copy: { state: 'reading' } });
    const t = await open([before, after], { server: 'db.ns', read: 'started' });
    expect(t.row()[1]).toBe('To start it, press Prepare reports below.');
    await t.click('Prepare reports');
    expect(t.posts('/api/prepare-reports')).toEqual([]);
    expect(t.el.textContent).toContain('The read loads the database while it runs');
    await t.click('Confirm and prepare');
    expect(t.posts('/api/prepare-reports')).toEqual([
      { path: '/api/prepare-reports?k8sCluster=main&namespace=ns&instance=db', method: 'POST', body: undefined },
    ]);
    expect(t.el.querySelector('[data-testid="reports-result"]')?.textContent).toBe(
      'DBTrail started the first full read of this database into the copy that reports read. The Reports row shows how it goes.'
    );
    expect(t.calls.filter((c) => c.path.startsWith('/api/status')).length).toBe(2);
    // The read runs: the button is gone, the result stays.
    expect(t.button('Prepare reports')).toBeUndefined();
    expect(t.row()[0]).toContain('DBTrail is reading the whole database');
  });

  it('Cancel sends nothing', async () => {
    const t = await open([recorded('mysql', { copy: noCopy, reports: { button: true, read: true } })], { server: 'db.ns', read: 'started' });
    await t.click('Prepare reports');
    await t.click('Cancel');
    expect(t.posts('/api/prepare-reports')).toEqual([]);
    expect(t.button('Prepare reports')).toBeTruthy();
  });

  it('without a button the row keeps the command', async () => {
    const t = await open([recorded('mysql', { copy: noCopy, reports: { read: true } })]);
    expect(t.button('Prepare reports')).toBeUndefined();
    expect(t.row()[1]).toBe('To start it, run dbtrail snapshot run db.ns in the DBTrail pod.');
    expect(t.el.querySelector('[data-testid="prepare-reports"]')).toBeNull();
  });

  it("shows the plugin's refusal as it came", async () => {
    const t = await open(
      [recorded('mysql', { copy: noCopy, reports: { button: true, read: true } })],
      new Error('reports are being prepared for this database. Wait for that to end: the tab then shows the state of the copy')
    );
    await t.click('Prepare reports');
    await t.click('Confirm and prepare');
    expect(t.el.textContent).toContain('reports are being prepared for this database. Wait for that to end');
    expect(t.button('Prepare reports')).toBeTruthy();
  });

  it("PostgreSQL with the published account: the port notice sends the user to DBTrail's own login", async () => {
    const t = await open([
      recorded('postgres', { copy: { state: 'ready' }, port_refused: portRefused, source_user: 'postgres', reports: { needs_own_login: true } }),
    ]);
    expect(t.button('Prepare reports')).toBeUndefined();
    expect(t.el.querySelector('[data-testid="reports-port-text"]')?.textContent).toContain("create DBTrail's own login below first");
  });

  it("PostgreSQL with DBTrail's own login: the button allows the port, and says so before the click", async () => {
    const before = recorded('postgres', {
      copy: { state: 'ready' },
      port_refused: portRefused,
      source_user: 'dbtrail_db',
      reports: { button: true, forward: true },
    });
    const after = recorded('postgres', { copy: { state: 'ready' }, port_line: 'kubectl run psql', source_user: 'dbtrail_db' });
    const t = await open([before, after], { server: 'db.ns', read: 'ready', forward: 'on' });
    expect(t.el.querySelector('[data-testid="reports-port-text"]')?.textContent).toBe(
      "From this tab: Prepare reports below allows it for DBTrail's own login."
    );
    await t.click('Prepare reports');
    expect(t.el.textContent).toContain('The port answers for this database only then.');
    expect(t.el.textContent).not.toContain('The read loads the database while it runs');
    await t.click('Confirm and prepare');
    expect(t.posts('/api/prepare-reports')).toHaveLength(1);
    expect(t.el.querySelector('[data-testid="reports-result"]')?.textContent).toContain("DBTrail's PostgreSQL port may now send to the database");
    expect(t.el.textContent).toContain('kubectl run psql');
  });
});

describe('prepareReports', () => {
  const ref = { k8sCluster: 'main', namespace: 'ns', instance: 'db' };
  const json = (status: number, body: unknown) => new Response(JSON.stringify(body), { status });
  it('an answer that is not the plugin\'s leaves the outcome open', async () => {
    await expect(prepareReports(async () => json(200, { ok: true }), ref)).rejects.toThrow(prepareReportsLostText);
    await expect(prepareReports(async () => new Response('<html>', { status: 502 }), ref)).rejects.toThrow(`${prepareReportsLostText} (HTTP 502)`);
    await expect(
      prepareReports(async () => {
        throw new TypeError('network');
      }, ref)
    ).rejects.toThrow(prepareReportsLostText);
  });
  it('a refusal in front of the plugin says so', async () => {
    await expect(prepareReports(async () => new Response('', { status: 403 }), ref)).rejects.toThrow(prepareReportsDeniedText(403));
  });
  it("the plugin's own error is passed on", async () => {
    await expect(prepareReports(async () => json(409, { error: 'DBTrail does not record this database yet' }), ref)).rejects.toThrow(
      'DBTrail does not record this database yet'
    );
  });
});
