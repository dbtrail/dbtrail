import { act } from 'react';
import { createRoot, Root } from 'react-dom/client';
import { onlineManager, QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { UseMutationResult } from '@tanstack/react-query';
import type { LeftOutDatabase, StatusResponse, TurnOnResponse } from './api';
import { captureRoleWarning, ownLoginFirstText, turnOnDeniedText, turnOnLostText, turnOnOffer, turnOnResultText } from './api';
import { DBTrailCard, DBTrailTab } from './dbtrail-tab';
import { TurnOn, TurnOnResult } from './turn-on';
// The same file the backend's TestTurnOnSnapshotCommandMatchesTab checks the
// command of a click that started recording against.
import hints from './testdata/tab-hints.json';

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
      ? { configured: true, account: 'root', address: 'db-haproxy.ns.svc:3306', databases: [{ name: 'shop' }] }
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

// An Error is the plugin's own; a function answers as it likes, or throws.
type Answer = TurnOnResponse | Error | Promise<TurnOnResponse> | (() => Response);

// open renders the tab on a backend that answers the statuses in order (the
// last one from then on) and every click with answer.
const open = async (statuses: (StatusResponse | Error)[], answer?: Answer) => {
  const calls: { path: string; method: string; body: unknown }[] = [];
  let asked = 0;
  const json = (status: number, body: unknown) =>
    new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } });
  const pluginFetch = async (path: string, init?: RequestInit): Promise<Response> => {
    calls.push({ path, method: init?.method ?? 'GET', body: init?.body });
    if (path.startsWith('/api/status')) {
      const s = statuses[Math.min(asked++, statuses.length - 1)];
      return s instanceof Error ? json(502, { error: s.message }) : json(200, path.includes('instance=db2') ? absent() : s);
    }
    // DBTrail's own login has its own tests (own-login.test.tsx).
    if (path.startsWith('/api/own-login')) return json(503, { error: 'not part of this test' });
    if (typeof answer === 'function') return answer();
    if (answer instanceof Error) return json(409, { error: answer.message });
    return json(200, await answer);
  };
  host = document.createElement('div');
  document.body.appendChild(host);
  root = createRoot(host);
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const show = (instanceName: string) =>
    act(async () =>
      root?.render(
        <QueryClientProvider client={client}>
          <DBTrailTab pluginFetch={pluginFetch} k8sCluster="main" namespace="ns" instanceName={instanceName} />
        </QueryClientProvider>
      )
    );
  await show('db');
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
  return { el, button, click, calls, posts, show };
};

describe('Turn on DBTrail', () => {
  it('names the account and says DBTrail keeps its password, before anything is sent', async () => {
    const confirm = vi.spyOn(window, 'confirm');
    const t = await open([absent(), present('pending')], { started: true, added: true, server: 'db.ns', state: 'pending', snapshot_command: 'kubectl -n dbtrail exec dbtrail-0 -- dbtrail snapshot run db.ns' });
    await t.click('Turn on DBTrail');
    const text = t.el.textContent ?? '';
    expect(text).toContain('DBTrail will connect to db-haproxy.ns.svc:3306 with the account root, the one OpenEverest publishes');
    expect(text).toContain('will keep its password');
    expect(text).toContain("over TLS only, and does not check the server's certificate");
    expect(t.posts()).toEqual([]);
    console.log(`confirm: ${text}`);

    await t.click('Confirm and turn on');
    expect(confirm).not.toHaveBeenCalled();
    expect(t.posts()).toEqual([{ path: '/api/turn-on?k8sCluster=main&namespace=ns&instance=db', method: 'POST', body: '{"databases":["shop"]}' }]);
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

  const started: TurnOnResponse = { started: true, added: true, server: 'db.ns', state: 'pending', snapshot_command: 'kubectl -n dbtrail exec dbtrail-0 -- dbtrail snapshot run db.ns' };
  const noKey = { name: 'Primary keys', detail: 'shop.log has no primary key', remediation: 'ALTER TABLE shop.log ADD PRIMARY KEY (id)' };
  const press = async (t: Awaited<ReturnType<typeof open>>) => {
    await t.click('Turn on DBTrail');
    await t.click('Confirm and turn on');
  };

  it("a start with warnings lists them, and does not say plainly that the checks passed", async () => {
    const t = await open([absent(), present('pending')], { ...started, warnings: [noKey] });
    await press(t);
    const text = t.el.textContent ?? '';
    for (const want of ['starting to record this database as db.ns', 'warnings below', noKey.name, noKey.detail, noKey.remediation]) {
      expect(text).toContain(want);
    }
    expect(text).not.toContain('checks passed');
    expect(t.el.querySelector('.MuiAlert-standardWarning')).toBeTruthy();
    expect(t.el.querySelector('.MuiAlert-standardSuccess')).toBeNull();
    console.log(`warnings: ${text}`);
  });

  it('a start that failed shows its warnings apart from the failed checks', async () => {
    const t = await open([absent()], { started: false, added: true, server: 'db.ns', checks: [{ name: 'Grants' }], warnings: [noKey] });
    await press(t);
    const text = t.el.textContent ?? '';
    expect(text.indexOf('Grants')).toBeLessThan(text.indexOf('do not stop it from recording'));
    expect(text.indexOf('do not stop it from recording')).toBeLessThan(text.indexOf(noKey.detail));
  });

  it('the result and the tab stay when the status cannot be read again', async () => {
    const t = await open([absent(), new Error('DBTrail is away')], { ...started, warnings: [noKey] });
    await press(t);
    const text = t.el.textContent ?? '';
    expect(text).toContain('starting to record this database as db.ns');
    expect(text).toContain('The state could not be read again, so what is below may be old: DBTrail is away');
    expect(text).not.toContain('could not load');
    // What the card shows is from before the click: pressing again is safe.
    expect(t.button('Turn on DBTrail')?.disabled).toBe(false);
  });

  it('a first status that fails still takes the whole tab', async () => {
    const t = await open([new Error('DBTrail is away')]);
    expect(t.el.textContent).toContain('The DBTrail tab could not load: DBTrail is away');
  });

  it('the result is there after a visit to History, and shows before the status is read again', async () => {
    let release: () => void = () => undefined;
    const t = await open([absent()], started);
    const real = globalThis.Response.prototype.json;
    // The next status stays unread until it is released.
    const held = vi.spyOn(globalThis.Response.prototype, 'json').mockImplementation(async function (this: Response) {
      const body = await real.call(this);
      if (body && 'capture' in body) await new Promise<void>((r) => (release = r));
      return body;
    });
    await press(t);
    expect(t.el.textContent).toContain('starting to record this database as db.ns');
    // The state shown is from before the click, so the button waits for it.
    expect(t.button('Turn on DBTrail')?.disabled).toBe(true);
    await act(async () => release());
    await settle();
    held.mockRestore();
    expect(t.button('Turn on DBTrail')?.disabled).toBe(false);
    await t.click('History');
    expect(t.el.textContent).not.toContain('starting to record');
    await t.click('Status');
    expect(t.el.textContent).toContain('starting to record this database as db.ns');
  });

  it("another instance does not show this one's result", async () => {
    let done: (r: TurnOnResponse) => void = () => undefined;
    const t = await open([absent()], new Promise((r) => (done = r)));
    await press(t);
    await t.show('db2');
    await settle();
    expect(t.button('Turning on')).toBeUndefined();
    await act(async () => done(started));
    await settle();
    expect(t.el.textContent).not.toContain('starting to record');
    expect(t.button('Turn on DBTrail')?.disabled).toBe(false);
  });

  it.each<[string, () => Response]>([
    ['the request fails', () => { throw new TypeError('Failed to fetch'); }],
    ['a 200 cut short', () => new Response('{"started":tr', { status: 200 })],
    ['a 200 that does not decode', () => new Response('<html>', { status: 200 })],
    ['a 200 of something else', () => new Response('null', { status: 200 })],
    ['a 200 without the result', () => new Response('{}', { status: 200 })],
  ])('an answer that did not arrive says DBTrail may have done it: %s', async (_, answer) => {
    const t = await open([absent()], answer);
    await press(t);
    expect(t.el.querySelector('.MuiAlert-standardError')?.textContent).toBe(turnOnLostText);
    expect(turnOnLostText).toContain('may have added');
    expect(turnOnLostText).toContain('safe');
  });

  it.each<[string, string, string]>([
    ['running', 'Info', 'its capture is on'],
    ['pending', 'Info', 'its capture is on'],
    ['stalled', 'Warning', 'Stalled: no progress for minutes'],
    ['lost_position', 'Warning', 'Lost its place in the log'],
    ['failed', 'Warning', 'Failing, DBTrail retries by itself'],
    ['', 'Warning', 'Unknown'],
  ])('already there, %s', async (state, severity, says) => {
    const t = await open([absent()], { started: false, already_on: true, added: false, server: 'shop', state });
    await press(t);
    const alert = [...t.el.querySelectorAll(`.MuiAlert-standard${severity}`)].find((a) => a.textContent?.includes('already has'));
    expect(alert?.textContent).toContain(says);
    expect(alert?.textContent?.includes('capture is on')).toBe(severity === 'Info');
  });

  // The command is the backend's own field (snapshot_command), drawn as sent
  // in a box of its own; it is not in the words, and never read back out of
  // them (tab-hints.json, turn_on, which the backend's
  // TestTurnOnSnapshotCommandMatchesTab produces). A server name with a
  // control character gets no command, and the words name it with a
  // placeholder.
  const drawTurnOn = async (result: TurnOnResponse) => {
    host = document.createElement('div');
    document.body.appendChild(host);
    root = createRoot(host);
    await act(async () => root?.render(<TurnOnResult result={result} />));
    return {
      alert: host.querySelector('.MuiAlert-standardSuccess')?.textContent,
      warned: host.querySelector('.MuiAlert-standardWarning')?.textContent,
      boxes: [...host.querySelectorAll('pre[aria-label="Command to run"]')].map((p) => p.textContent),
    };
  };

  it('shows the command the plugin quoted, not one of its own, in a box of its own', async () => {
    const command = "kubectl -n dbtrail exec dbtrail-0 -- dbtrail snapshot run -- '-x; $(id)'";
    const result = { ...started, server: '-x; $(id)', snapshot_command: command };
    expect(turnOnResultText(result)).not.toContain('dbtrail snapshot run');
    expect((await drawTurnOn(result)).boxes).toEqual([command]);
  });

  it.each(
    Object.entries(
      (hints as unknown as { turn_on: Record<string, { server: string; snapshot_command: string; text: string; note: string }> }).turn_on
    )
  )('a start shows the full read command in a box, %s', async (_, c) => {
    const result: TurnOnResponse = { started: true, added: true, server: c.server, state: 'pending', snapshot_command: c.snapshot_command || undefined };
    expect(turnOnResultText(result)).toBe(c.text);
    const got = await drawTurnOn(result);
    expect(got.alert).toBe(c.text + (c.snapshot_command ? `${c.snapshot_command}Copy` : '') + c.note);
    expect(got.boxes).toEqual(c.snapshot_command ? [c.snapshot_command] : []);
    console.log(`turn on result: ${got.alert}`);
  });

  it('a start whose chosen databases went unused says so, then leads to the command in its box', async () => {
    const command = 'kubectl -n dbtrail exec dbtrail-0 -- dbtrail snapshot run db.ns';
    const result: TurnOnResponse = { started: true, added: false, server: 'db.ns', state: 'pending', choice_unused: true, snapshot_command: command };
    const text =
      "DBTrail's checks passed and it is starting to record this database as db.ns. The state above says how that goes. " +
      'DBTrail had this database already, added by another click or by hand, so the databases chosen here were not used: it records the ones saved in it. ' +
      'The copy that reports read needs a first full read, which this does not take. To take it, run:';
    expect(turnOnResultText(result)).toBe(text);
    const got = await drawTurnOn(result);
    expect(got.alert).toBe(`${text}${command}Copy`);
    expect(got.boxes).toEqual([command]);
    console.log(`turn on, choice unused: ${got.alert}`);
  });

  it('a start with warnings still has the command box, in its yellow alert', async () => {
    const command = 'kubectl -n dbtrail exec dbtrail-0 -- dbtrail snapshot run db.ns';
    const warning = { name: 'Primary keys', detail: 'shop.log has no primary key', remediation: 'ALTER TABLE shop.log ADD PRIMARY KEY (id)' };
    const result: TurnOnResponse = { started: true, added: true, server: 'db.ns', state: 'pending', warnings: [warning], snapshot_command: command };
    const text =
      'DBTrail is starting to record this database as db.ns, and its checks gave the warnings below: a table they name may be left out of the history. ' +
      'The state above says how that goes. The copy that reports read needs a first full read, which this does not take. To take it, run:';
    expect(turnOnResultText(result)).toBe(text);
    const got = await drawTurnOn(result);
    expect(got.alert).toBeUndefined();
    expect(got.warned).toBe(`${text}${command}Copy`);
    expect(got.boxes).toEqual([command]);
    console.log(`turn on, warnings: ${got.warned}`);
  });

  // #3907: after Turn on DBTrail the full read's command showed twice, in the
  // Reports row and in the result under it.
  describe('one next step after a click (#3907)', () => {
    const command = 'kubectl -n dbtrail exec dbtrail-0 -- dbtrail snapshot run db.ns';
    const boxes = (el: HTMLElement) => [...el.querySelectorAll('pre[aria-label="Command to run"]')].map((p) => p.textContent);
    const after = (copy: StatusResponse['dbtrail']['copy']): StatusResponse => {
      const s = present('pending');
      return { ...s, dbtrail: { ...s.dbtrail, copy } };
    };

    it('shows the full read command once: in the Reports row, which the result points to', async () => {
      const t = await open([absent(), after({ state: 'none', command })], { ...started, snapshot_command: command });
      await press(t);
      expect(boxes(t.el)).toEqual([command]);
      expect(t.el.querySelector('[data-testid="reports-row"] pre')?.textContent).toBe(command);
      const result = t.el.querySelector('.MuiAlert-standardSuccess')?.textContent ?? '';
      expect(result).toBe(
        "DBTrail's checks passed and it is starting to record this database as db.ns. The state above says how that goes. " +
          'The copy that reports read needs a first full read, which this does not take: the Reports row above has the command for it.'
      );
      console.log(`one command: ${result}`);
    });

    it.each<[string, StatusResponse['dbtrail']['copy']]>([
      ['the Reports row does not say (an older DBTrail)', { state: 'unknown' }],
      ['a read already runs', { state: 'reading' }],
      ['the Reports row has another command', { state: 'none', command: `${command}-other` }],
      ['full reads are turned off', { state: 'none', reads_off: true }],
      ['no Reports row', undefined],
    ])('keeps the command in the result when %s', async (_, copy) => {
      const t = await open([absent(), after(copy)], { ...started, snapshot_command: command });
      await press(t);
      expect(boxes(t.el).filter((b) => b === command)).toEqual([command]);
      expect(t.el.querySelector('.MuiAlert-standardSuccess pre')?.textContent).toBe(command);
      expect(t.el.querySelector('.MuiAlert-standardSuccess')?.textContent).toContain('To take it, run:');
    });

    it('the result keeps its command while the status cannot be read again', async () => {
      const t = await open([absent(), new Error('DBTrail is away')], { ...started, snapshot_command: command });
      await press(t);
      expect(boxes(t.el)).toEqual([command]);
      expect(t.el.querySelector('.MuiAlert-standardSuccess pre')?.textContent).toBe(command);
    });

    const role = {
      name: captureRoleWarning,
      detail: 'The role "postgres" is a superuser',
      remediation: "give DBTrail a role that can only replicate:\n\n  CREATE ROLE dbtrail_repl LOGIN REPLICATION PASSWORD '<password>';\n\nThis does not stop the server from being added or started.",
    };

    it("says DBTrail's own login before the warning whose commands create a role by hand", async () => {
      const t = await open([absent('postgres'), { ...absent('postgres'), dbtrail: { configured: true, registered: true, server: { id: '1', name: 'db.ns', state: 'pending' }, copy: { state: 'none', command } } }], {
        ...started,
        snapshot_command: command,
        warnings: [noKey, role],
      });
      await press(t);
      const first = t.el.querySelector('[data-testid="own-login-first"]');
      expect(first?.textContent).toBe(ownLoginFirstText);
      const text = t.el.textContent ?? '';
      expect(text.indexOf(ownLoginFirstText)).toBeGreaterThan(-1);
      expect(text.indexOf(ownLoginFirstText)).toBeLessThan(text.indexOf(role.detail));
      expect(text.indexOf(ownLoginFirstText)).toBeLessThan(text.indexOf('CREATE ROLE dbtrail_repl'));
      // The warning itself stays whole, after it.
      expect(text).toContain(role.detail);
      expect(text).toContain('CREATE ROLE dbtrail_repl');
      console.log(`own login first: ${text}`);
    });

    it('says nothing of it for other warnings, or when the tab does not offer the login', async () => {
      let t = await open([absent(), after({ state: 'none', command })], { ...started, warnings: [noKey] });
      await press(t);
      expect(t.el.querySelector('[data-testid="own-login-first"]')).toBeNull();
      await act(async () => root?.unmount());
      host?.remove();
      // The status could not be read again: the card still says the database
      // is not recorded, and the section with the login is not on screen.
      t = await open([absent('postgres'), new Error('DBTrail is away')], { ...started, warnings: [role] });
      await press(t);
      expect(t.el.querySelector('[data-testid="own-login-first"]')).toBeNull();
      expect(t.el.textContent).toContain(role.detail);
    });
  });

  it('PostgreSQL: the confirmation names the slot another address would share', async () => {
    const t = await open([absent('postgres')]);
    await t.click('Turn on DBTrail');
    expect(t.el.textContent).toContain('already saved in DBTrail under another address, start it there instead: both would use the same slot');
    console.log(`postgres confirm: ${t.el.textContent}`);
    expect(turnOnResultText(started)).toContain('checks passed');
  });

  it.each<[number, string]>([
    [504, '<html>'],
    [502, '{"message":"x"}'],
    [500, '{"error":""}'],
    [404, 'null'],
  ])('an answer that is not the plugin\'s keeps its status: %s', async (status, body) => {
    const t = await open([absent()], () => new Response(body, { status }));
    await press(t);
    expect(t.el.querySelector('.MuiAlert-standardError')?.textContent).toBe(`${turnOnLostText} (HTTP ${status})`);
  });

  it.each([401, 403])('a refusal in front of the plugin is not "may have added": %s', async (status) => {
    const t = await open([absent()], () => new Response('<html>', { status }));
    await press(t);
    expect(t.el.querySelector('.MuiAlert-standardError')?.textContent).toBe(turnOnDeniedText(status));
    expect(turnOnDeniedText(status)).toContain(`was refused (HTTP ${status})`);
    expect(turnOnDeniedText(status)).not.toContain('may have added');
  });

  it("the plugin's own 403 keeps its words", async () => {
    const t = await open([absent()], () => new Response('{"error":"you need update"}', { status: 403 }));
    await press(t);
    expect(t.el.querySelector('.MuiAlert-standardError')?.textContent).toBe('you need update');
  });

  it('once it records, a result that says it does not is gone, and warnings of a start stay', async () => {
    const failed = await open([absent(), present('running')], { started: false, added: true, server: 'db.ns', checks: [{ name: 'Grants' }] });
    await press(failed);
    expect(failed.el.textContent).toContain('Capturing');
    expect(failed.el.textContent).not.toContain('not being recorded');
    expect(failed.el.textContent).not.toContain('Grants');
    await act(async () => root?.unmount());
    const error = await open([absent(), present('running')], new Error('it is not being recorded'));
    await press(error);
    expect(error.el.textContent).not.toContain('not being recorded');
    await act(async () => root?.unmount());
    const warned = await open([absent(), present('running')], { ...started, warnings: [noKey] });
    await press(warned);
    expect(warned.el.textContent).toContain('Capturing');
    expect(warned.el.textContent).toContain(noKey.detail);
  });

  it('offline, the click fails at once and is not sent later', async () => {
    const t = await open([absent()], () => {
      throw new TypeError('Failed to fetch');
    });
    await t.click('Turn on DBTrail');
    await act(async () => onlineManager.setOnline(false));
    try {
      await t.click('Confirm and turn on');
      expect(t.el.querySelector('.MuiAlert-standardError')?.textContent).toBe(turnOnLostText);
      expect(t.posts().length).toBe(1);
    } finally {
      await act(async () => onlineManager.setOnline(true));
    }
    await settle();
    expect(t.posts().length).toBe(1);
  });

  // The second time it is there: started with what is saved, no list.
  it('a saved server is started with no list and no choice', async () => {
    const t = await open([{ ...present('stopped'), turn_on: { configured: true, databases: [{ name: 'shop' }] } }], started);
    await t.click('Turn on DBTrail');
    expect(t.el.querySelector('fieldset')).toBeNull();
    await t.click('Confirm and turn on');
    expect(t.posts()[0].body).toBe('{"databases":[]}');
  });
});

describe('Turn on DBTrail: the databases it records', () => {
  const started: TurnOnResponse = { started: true, added: true, server: 'db.ns', state: 'pending', snapshot_command: 'kubectl -n dbtrail exec dbtrail-0 -- dbtrail snapshot run db.ns' };
  const box = (el: HTMLElement, name: string) =>
    [...el.querySelectorAll('label')].find((l) => l.textContent === name)?.querySelector('input') as HTMLInputElement | undefined;
  const toggle = async (el: HTMLElement, name: string) => {
    const input = box(el, name);
    expect(input, `${name} in: ${el.textContent}`).toBeTruthy();
    await act(async () => input?.click());
  };
  const mysql = (names: string[], leftOut?: LeftOutDatabase[]): StatusResponse => {
    const s = absent();
    return { ...s, turn_on: { ...s.turn_on, configured: true, databases: names.map((name) => ({ name })), databases_left_out: leftOut } };
  };
  const pg = (dbs: { name: string; slot: string }[]): StatusResponse => {
    const s = absent('postgres');
    return { ...s, provider: 'provider-percona-postgresql', turn_on: { configured: true, account: 'postgres', address: 'db-primary.ns.svc:5432', publication: 'bintrail_pub', databases: dbs } };
  };

  it('MySQL: every database is chosen at first, the click sends what stays chosen', async () => {
    const t = await open([mysql(['app', 'Shop', 'we`ird_%'], [{ name: 'a,b', reason: 'comma' }, { name: ' lead', reason: 'edge_space' }]), present('pending')], started);
    await t.click('Turn on DBTrail');
    const text = t.el.textContent ?? '';
    console.log(`mysql choose: ${text}`);
    expect(text).toContain('The databases DBTrail records');
    expect(text).toContain('DBTrail records only the databases chosen below. A database created later is not recorded.');
    expect(text).not.toContain('until it is added');
    expect(text).toContain('Not offered, because DBTrail\'s list of databases cannot hold the name as it is: "a,b" (a comma), " lead" (a space at the start or the end). Rename one to record it.');
    for (const name of ['app', 'Shop', 'we`ird_%']) expect(box(t.el, name)?.checked).toBe(true);
    await toggle(t.el, 'Shop');
    expect(box(t.el, 'Shop')?.checked).toBe(false);
    await toggle(t.el, 'Shop');
    await toggle(t.el, 'app');
    await t.click('Confirm and turn on');
    expect(t.posts()[0].body).toBe('{"databases":["Shop","we`ird_%"]}');
  });

  it('MySQL: with none chosen there is nothing to confirm', async () => {
    const t = await open([mysql(['app', 'shop'])]);
    await t.click('Turn on DBTrail');
    await toggle(t.el, 'app');
    await toggle(t.el, 'shop');
    expect(t.button('Confirm and turn on')?.disabled).toBe(true);
    await toggle(t.el, 'shop');
    expect(t.button('Confirm and turn on')?.disabled).toBe(false);
    // Cancel and press again: the list starts over, all chosen.
    await t.click('Cancel');
    await t.click('Turn on DBTrail');
    expect(box(t.el, 'app')?.checked).toBe(true);
  });

  it('MySQL: a database dropped before the click is the plugin\'s refusal, shown as it came', async () => {
    const t = await open([mysql(['app', 'shop'])], new Error('the database "shop" is not one this instance has now that the plugin can offer, so nothing was added. The tab reads the list again: choose again from it.'));
    await t.click('Turn on DBTrail');
    await t.click('Confirm and turn on');
    expect(t.el.querySelector('.MuiAlert-standardError')?.textContent).toContain('"shop" is not one this instance has now');
  });

  it('PostgreSQL with no published name: one database to choose, its slot named', async () => {
    const t = await open(
      [pg([{ name: 'app', slot: 'bintrail_app' }, { name: 'My-Shop', slot: 'bintrail_my_shop' }, { name: 'postgres', slot: 'bintrail_postgres' }])],
      started
    );
    await t.click('Turn on DBTrail');
    const before = t.el.textContent ?? '';
    console.log(`postgres choose, before: ${before}`);
    expect(before).toContain('The database DBTrail records. DBTrail records one database per server.');
    expect(before).toContain('Choose the database DBTrail records below: DBTrail creates a replication slot named after it.');
    expect(before).toContain('The publication bintrail_pub must already exist in that database: DBTrail does not create it.');
    expect(t.button('Confirm and turn on')?.disabled).toBe(true);
    await toggle(t.el, 'My-Shop');
    const after = t.el.textContent ?? '';
    console.log(`postgres choose, after: ${after}`);
    expect(after).toContain('DBTrail records the database My-Shop, and creates the replication slot bintrail_my_shop on it.');
    await t.click('Confirm and turn on');
    expect(t.posts()[0].body).toBe('{"databases":["My-Shop"]}');
    expect(before + after + (t.el.textContent ?? '')).not.toMatch(/mysql/i);
  });

  it('PostgreSQL with one database: it is chosen already', async () => {
    const t = await open([pg([{ name: 'postgres', slot: 'bintrail_postgres' }])]);
    await t.click('Turn on DBTrail');
    expect(box(t.el, 'postgres')?.checked).toBe(true);
    expect(t.el.textContent).toContain('DBTrail records the database postgres, and creates the replication slot bintrail_postgres on it.');
    expect(t.button('Confirm and turn on')?.disabled).toBe(false);
  });

  it('PostgreSQL with a published name: no list, the slot as before', async () => {
    const t = await open([absent('postgres')]);
    await t.click('Turn on DBTrail');
    expect(t.el.querySelector('fieldset')).toBeNull();
    expect(t.el.textContent).toContain('DBTrail creates the replication slot bintrail_shop on the database. The publication bintrail_pub must already exist: DBTrail does not create it.');
  });

  // The dialog drawn on its own, so the status can change under it as the
  // 30 s refresh does.
  const dialog = async (first: StatusResponse) => {
    const mutate = vi.fn();
    const click = { isPending: false, isIdle: true, isError: false, isSuccess: false, mutate, reset: vi.fn() } as unknown as UseMutationResult<
      TurnOnResponse,
      Error,
      string[]
    >;
    host = document.createElement('div');
    document.body.appendChild(host);
    root = createRoot(host);
    const el = host;
    const draw = (s: StatusResponse) => act(async () => root?.render(<TurnOn status={s} click={click} reading={false} />));
    await draw(first);
    const button = (text: string) => [...el.querySelectorAll('button')].find((b) => b.textContent === text);
    const press = async (text: string) => act(async () => button(text)?.click());
    return { el, draw, button, press, mutate };
  };

  it('MySQL: a database gone from the list while the dialog is open is not sent', async () => {
    const d = await dialog(mysql(['app', 'shop']));
    await d.press('Turn on DBTrail');
    await d.draw(mysql(['app']));
    expect(box(d.el, 'shop')).toBeUndefined();
    await d.press('Confirm and turn on');
    expect(d.mutate).toHaveBeenCalledWith(['app']);
  });

  it('MySQL: when every chosen database is gone, there is nothing to confirm', async () => {
    const d = await dialog(mysql(['shop']));
    await d.press('Turn on DBTrail');
    await d.draw(mysql(['other']));
    expect(box(d.el, 'other')?.checked).toBe(false);
    expect(d.button('Confirm and turn on')?.disabled).toBe(true);
  });

  it('PostgreSQL: the database chosen is gone, so none is chosen and the text says to choose', async () => {
    const d = await dialog(pg([{ name: 'app', slot: 'bintrail_app' }, { name: 'shop', slot: 'bintrail_shop' }]));
    await d.press('Turn on DBTrail');
    await act(async () => box(d.el, 'shop')?.click());
    expect(d.el.textContent).toContain('DBTrail records the database shop');
    await d.draw(pg([{ name: 'app', slot: 'bintrail_app' }]));
    const text = d.el.textContent ?? '';
    console.log(`postgres, chosen gone: ${text}`);
    expect(text).toContain('Choose the database DBTrail records below');
    expect(text).not.toContain('DBTrail records the database shop');
    expect(d.button('Confirm and turn on')?.disabled).toBe(true);
  });

  it('every database left out: the refusal, and which ones and why', async () => {
    const s = absent();
    const t = await open([
      {
        ...s,
        turn_on: {
          configured: true,
          refusal: 'none of the databases of this instance has a name DBTrail\'s list of databases can hold as it is, so none is offered. Rename one, or add it in the DBTrail pod with dbtrail server add',
          databases_left_out: [{ name: 'a\tb', reason: 'control' }, { name: 'x'.repeat(70), reason: 'too_long' }, { name: 'caf\uFFFD', reason: 'not_utf8' }],
        },
      },
    ]);
    const text = t.el.textContent ?? '';
    console.log(`all left out: ${text}`);
    expect(text).toContain('This database cannot be added from here: none of the databases of this instance has a name');
    expect(text).toContain('"a\\tb" (a control character such as a tab)');
    expect(text).toContain('(longer than 64 characters)');
    expect(text).toContain('"caf\uFFFD" (not valid UTF-8, shown here with \uFFFD in place of the bytes that are not)');
    expect(t.button('Turn on DBTrail')).toBeUndefined();
  });

  it('the server was saved already: the result says the choice was not used', async () => {
    const t = await open([mysql(['app']), present('running')], { started: false, already_on: true, added: false, server: 'db.ns', state: 'running', choice_unused: true });
    await t.click('Turn on DBTrail');
    await t.click('Confirm and turn on');
    const text = t.el.textContent ?? '';
    console.log(`choice unused: ${text}`);
    expect(text).toContain('DBTrail had this database already, added by another click or by hand, so the databases chosen here were not used: it records the ones saved in it.');
  });
});

describe('DBTrail card: the databases a MySQL server records', () => {
  const card = async (s: StatusResponse) => {
    host = document.createElement('div');
    document.body.appendChild(host);
    root = createRoot(host);
    await act(async () => root?.render(<DBTrailCard status={s} />));
    return host.textContent ?? '';
  };
  const with_ = (server: Partial<NonNullable<StatusResponse['dbtrail']['server']>>, family: 'mysql' | 'postgres' = 'mysql'): StatusResponse => {
    const s = absent(family);
    return { ...s, dbtrail: { configured: true, registered: true, server: { id: '1', name: 'db.ns', state: 'running', ...server } } };
  };

  it('a list: which ones, that the list is fixed, and no command that adds one', async () => {
    // An older backend still sends the command: the card must not draw it.
    const text = await card(
      with_({ schemas: ['app', 'my shop'], schemas_command: "dbtrail server edit --schemas='app,my shop,<database>' db.ns" } as never),
    );
    console.log(`card, list: ${text}`);
    expect(text).toContain(
      'DBTrail records the databases app, my shop, and no other. A database created later is not recorded. Adding a database to this list is not done from this tab yet.',
    );
    expect(text).not.toContain('dbtrail server edit');
    expect(text).not.toContain('<database>');
    expect(text).not.toContain('Command that adds');
  });

  it('one database: named in the singular', async () => {
    const text = await card(with_({ schemas: ['app'] }));
    console.log(`card, one: ${text}`);
    expect(text).toContain('DBTrail records the database app, and no other. A database created later is not recorded.');
    expect(text).not.toContain('dbtrail server edit');
  });

  // #3782: nothing is recorded while the server does not run.
  it.each(['stopped', 'failed', 'pending', 'stalled'])('a server that is %s: the list is not said as something recorded now', async (state) => {
    const text = await card(with_({ state, schemas: ['mshop'] }));
    expect(text).toContain('Once its capture runs, DBTrail records the database mshop, and no other. A database created later is not recorded.');
    const every = await card(with_({ state, records_every: true }));
    expect(every).toContain('Once its capture runs, DBTrail records every database of this server, those created later too.');
  });

  it('a saved name the plugin cannot read: named, and where to look', async () => {
    const text = await card(with_({ schemas_unread: '"a\\x01b"' }));
    console.log(`card, unread name: ${text}`);
    expect(text).toContain(
      'DBTrail\'s saved list of databases for this server holds a name the plugin cannot read as a database: "a\\x01b". So this tab does not say which databases DBTrail records: look at the server in DBTrail.',
    );
    expect(text).not.toContain('dbtrail server edit');
  });

  it('no list: every database, those created later too', async () => {
    expect(await card(with_({ records_every: true }))).toContain('DBTrail records every database of this server, those created later too.');
  });

  it('PostgreSQL: nothing about a list', async () => {
    const text = await card(with_({ schemas: ['x'] }, 'postgres'));
    expect(text).not.toContain('DBTrail records the database');
    expect(text).not.toContain('dbtrail server edit');
  });
});
