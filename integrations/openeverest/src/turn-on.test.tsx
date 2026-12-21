import { act } from 'react';
import { createRoot, Root } from 'react-dom/client';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { StatusResponse, TurnOnResponse } from './api';
import { turnOnOffer } from './api';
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

const absent = (family: 'mysql' | 'postgres' = 'mysql'): StatusResponse => ({
  provider: family === 'mysql' ? 'percona-xtradb-cluster' : 'provider-cloudnative-pg',
  family,
  supported: true,
  capture: { checked: true, ready: true, checks: [] },
  history: { configured: false },
  dbtrail: { configured: true, registered: false, address: family === 'mysql' ? 'db-haproxy.ns.svc:3306' : 'db-rw.ns.svc:5432' },
  turn_on:
    family === 'mysql'
      ? { configured: true, account: 'root', address: 'db-haproxy.ns.svc:3306' }
      : { configured: true, account: 'postgres', address: 'db-rw.ns.svc:5432', slot: 'bintrail_shop', publication: 'bintrail_pub' },
});

const present = (state: string, retrying = false): StatusResponse => ({
  ...absent(),
  dbtrail: { configured: true, registered: true, server: { id: '1', name: 'shop', state, retrying } },
});

describe('turnOnOffer', () => {
  const change = (d: Partial<StatusResponse['dbtrail']>, t?: Partial<StatusResponse['turn_on']>): StatusResponse => {
    const s = absent();
    return { ...s, dbtrail: { ...s.dbtrail, ...d }, turn_on: { ...s.turn_on, configured: true, ...t } };
  };
  it.each<[string, StatusResponse, string]>([
    ['absent', absent(), 'add'],
    ['stopped', present('stopped'), 'start'],
    ['failed, given up', present('failed'), 'start'],
    ['failed, retrying', present('failed', true), 'none'],
    ['running', present('running'), 'none'],
    ['pending', present('pending'), 'none'],
    ['stalled', present('stalled'), 'none'],
    ['lost position', present('lost_position'), 'none'],
    ['unknown', present('unknown'), 'none'],
    ['no DBTrail', change({ configured: false }), 'none'],
    ['other family', change({ other_family: true }), 'none'],
    ['other cluster', change({ other_cluster: true }), 'none'],
    ['ambiguous', change({ ambiguous: true, candidates: ['a', 'b'] }), 'none'],
    ['an error (connection details not readable)', change({ error: 'x' }, { account: undefined }), 'none'],
    ['an error (DBTrail does not answer, the account is known)', change({ error: 'x' }), 'none'],
    ['refused', change({}, { refusal: 'no' }), 'refused'],
    ['refused, but already there and stopped', { ...present('stopped'), turn_on: { configured: true, refusal: 'no' } }, 'start'],
    ['not allowed', change({}, { account: undefined, not_allowed: 'no' }), 'not-allowed'],
    ['not allowed, there and stopped', { ...present('stopped'), turn_on: { configured: true, not_allowed: 'no' } }, 'not-allowed'],
    ['not allowed, and running', { ...present('running'), turn_on: { configured: true, not_allowed: 'no' } }, 'none'],
    ['off', change({}, { configured: false }), 'off'],
    ['off and running', { ...present('running'), turn_on: { configured: false } }, 'none'],
    ['no account', change({}, { account: undefined }), 'none'],
    ['a backend without it', { ...absent(), turn_on: undefined }, 'none'],
  ])('%s', (_, status, want) => {
    expect(turnOnOffer(status)).toBe(want);
  });
});

const settle = async () => {
  for (let i = 0; i < 8; i++) {
    await act(async () => {
      await new Promise((r) => setTimeout(r, 0));
    });
  }
};

// open renders the tab on a backend that answers the statuses in order (the
// last one from then on) and every click with answer.
const open = async (statuses: StatusResponse[], answer?: TurnOnResponse | Error | Promise<TurnOnResponse>) => {
  const calls: { path: string; method: string; body: unknown }[] = [];
  let asked = 0;
  const json = (status: number, body: unknown) =>
    new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } });
  const pluginFetch = async (path: string, init?: RequestInit): Promise<Response> => {
    calls.push({ path, method: init?.method ?? 'GET', body: init?.body });
    if (path.startsWith('/api/status')) return json(200, statuses[Math.min(asked++, statuses.length - 1)]);
    if (answer instanceof Error) return json(409, { error: answer.message });
    return json(200, await answer);
  };
  host = document.createElement('div');
  document.body.appendChild(host);
  root = createRoot(host);
  await act(async () =>
    root?.render(
      <QueryClientProvider client={new QueryClient()}>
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
  const posts = () => calls.filter((c) => c.path.startsWith('/api/turn-on'));
  return { el, button, click, calls, posts };
};

describe('Turn on DBTrail', () => {
  it('names the account and says DBTrail keeps its password, before anything is sent', async () => {
    const confirm = vi.spyOn(window, 'confirm');
    const t = await open([absent(), present('pending')], { started: true, added: true, server: 'db.ns', state: 'pending' });
    await t.click('Turn on DBTrail');
    const text = t.el.textContent ?? '';
    expect(text).toContain('DBTrail will connect to db-haproxy.ns.svc:3306 with the account root, the one OpenEverest publishes');
    expect(text).toContain('will keep its password');
    expect(text).toContain("over TLS only, and does not check the server's certificate");
    expect(t.posts()).toEqual([]);
    console.log(`confirm: ${text}`);

    await t.click('Confirm and turn on');
    expect(confirm).not.toHaveBeenCalled();
    expect(t.posts()).toEqual([{ path: '/api/turn-on?k8sCluster=main&namespace=ns&instance=db', method: 'POST', body: undefined }]);
    // The status was read again, and the button is gone.
    expect(t.calls.filter((c) => c.path.startsWith('/api/status')).length).toBe(2);
    expect(t.el.textContent).toContain('starting to record this database as db.ns');
    expect(t.el.textContent).toContain('dbtrail snapshot run db.ns');
    expect(t.button('Turn on DBTrail')).toBeUndefined();
  });

  it('Cancel sends nothing', async () => {
    const t = await open([absent()]);
    await t.click('Turn on DBTrail');
    await t.click('Cancel');
    expect(t.posts()).toEqual([]);
    expect(t.button('Turn on DBTrail')).toBeTruthy();
  });

  it('is disabled and says Turning on while it runs', async () => {
    let done: (r: TurnOnResponse) => void = () => undefined;
    const t = await open([absent(), present('pending')], new Promise((r) => (done = r)));
    await t.click('Turn on DBTrail');
    await t.click('Confirm and turn on');
    const b = t.button('Turning on');
    expect(b?.disabled).toBe(true);
    await act(async () => b?.click());
    expect(t.posts().length).toBe(1);
    await act(async () => done({ started: true, added: true, server: 'db.ns' }));
    await settle();
    expect(t.button('Turning on')).toBeUndefined();
  });

  it('failed checks are not success: shows each one, the block, and offers the button again', async () => {
    const t = await open([absent('postgres'), { ...absent('postgres'), dbtrail: { configured: true, registered: true, server: { id: '1', name: 'db.ns', state: 'stopped' } } }], {
      started: false,
      added: true,
      server: 'db.ns',
      state: 'stopped',
      checks: [{ name: 'Publication coverage', detail: 'publication "bintrail_pub" does not exist', remediation: 'Create the publication' }],
      fix_block: 'CREATE PUBLICATION bintrail_pub FOR ALL TABLES;',
      fix_notes: ['Table a.b was left out.'],
    });
    await t.click('Turn on DBTrail');
    const before = t.el.textContent ?? '';
    expect(before).toContain('DBTrail creates the replication slot bintrail_shop');
    expect(before).toContain('The publication bintrail_pub must already exist');
    expect(before).toContain("over TLS only, and does not check the server's certificate");
    await t.click('Confirm and turn on');
    const text = t.el.textContent ?? '';
    for (const want of [
      'The database was added to DBTrail as db.ns, but it is not being recorded',
      'Publication coverage',
      'does not exist',
      'CREATE PUBLICATION bintrail_pub FOR ALL TABLES;',
      'It was not run',
      'Table a.b was left out.',
    ]) {
      expect(text).toContain(want);
    }
    expect(t.el.querySelector('.MuiAlert-standardSuccess')).toBeNull();
    expect(t.button('Turn on DBTrail')).toBeTruthy();
    // Someone looking at a PostgreSQL database never reads the other name.
    expect(before + text).not.toMatch(/mysql/i);
    console.log(`failed checks: ${text}`);
    // The second time it is there: the saved account is used.
    await t.click('Turn on DBTrail');
    expect(t.el.textContent).toContain('has this database as db.ns, and its capture is stopped: somebody stopped it, or it never started. This starts it again.');
    expect(t.el.textContent).toContain('password and TLS mode already saved in it');
  });

  it('shows an error from the plugin and reads the status again', async () => {
    const t = await open([absent()], new Error('DBTrail did not answer. The database may have been added to DBTrail.'));
    await t.click('Turn on DBTrail');
    await t.click('Confirm and turn on');
    expect(t.el.querySelector('.MuiAlert-standardError')?.textContent).toContain('may have been added');
    expect(t.calls.filter((c) => c.path.startsWith('/api/status')).length).toBe(2);
    expect(t.button('Turn on DBTrail')).toBeTruthy();
  });

  it('off: one line that names the setting, and no button', async () => {
    const t = await open([{ ...absent(), turn_on: { configured: false } }]);
    expect(t.el.textContent).toContain('dbtrail.registrationTokenSecret');
    expect(t.button('Turn on DBTrail')).toBeUndefined();
    await act(async () => root?.unmount());
    const p = await open([{ ...absent(), turn_on: { configured: false, problem: 'the registration token is empty' } }]);
    expect(p.el.textContent).toContain('Turn on DBTrail is off: the registration token is empty.');
  });

  it('not allowed: says why, with no button', async () => {
    const t = await open([{ ...absent(), turn_on: { configured: true, not_allowed: 'you do not have the permission' } }]);
    expect(t.el.textContent).toContain('You cannot turn on DBTrail for this database: you do not have the permission.');
    expect(t.button('Turn on DBTrail')).toBeUndefined();
  });

  it('a capture that gave up is told apart from a stopped one', async () => {
    const t = await open([present('failed')]);
    await t.click('Turn on DBTrail');
    expect(t.el.textContent).toContain('stopped retrying its capture after it failed. This starts it again.');
    expect(t.el.textContent).not.toContain('somebody stopped it');
  });

  it('refused: says why, with no button', async () => {
    const t = await open([{ ...absent('postgres'), turn_on: { configured: true, refusal: 'OpenEverest publishes no database name' } }]);
    expect(t.el.textContent).toContain('This database cannot be added from here: OpenEverest publishes no database name.');
    expect(t.button('Turn on DBTrail')).toBeUndefined();
  });

  it("shows why the port does not serve a server, in place of its line", async () => {
    const s = present('running');
    const t = await open([{ ...s, dbtrail: { ...s.dbtrail, port_refused: 'run dbtrail server forward-user shop --capture-account' } }]);
    expect(t.el.textContent).toContain("Reports cannot read the copy through DBTrail's port yet: run dbtrail server forward-user");
  });
});
