import { act } from 'react';
import { createRoot, Root } from 'react-dom/client';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { ForwardResult, StatusResponse } from './api';
import {
  allowForwarding,
  allowForwardingDeniedText,
  allowForwardingLostText,
  clickTimeText,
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
  vi.restoreAllMocks();
  vi.useRealTimers();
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

// DBTrail's fixed warning to the registration token when it saved the yes
// without checking the login (registrationCaptureWarning in internal/console).
const captureWarning =
  'DBTrail could not confirm that the account it captures with is limited to what the copy needs; a person with full access sees why when saving this setting in the web interface';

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
// last one from then on; an Error is a read that fails with a 500) and the
// clicks with answers in order (the last one from then on), each after
// onAnswer.
const open = async (statuses: (StatusResponse | Error)[], answer?: Answer | Answer[], onAnswer?: () => void | Promise<void>) => {
  const calls: { path: string; method: string; body: unknown }[] = [];
  const answers = Array.isArray(answer) ? answer : [answer];
  let asked = 0;
  let clicked = 0;
  const json = (status: number, body: unknown) =>
    new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } });
  const pluginFetch = async (path: string, init?: RequestInit): Promise<Response> => {
    calls.push({ path, method: init?.method ?? 'GET', body: init?.body });
    if (path.startsWith('/api/status')) {
      const s = statuses[Math.min(asked++, statuses.length - 1)];
      return s instanceof Error ? json(500, { error: s.message }) : json(200, s);
    }
    if (path.startsWith('/api/own-login')) return json(503, { error: 'not part of this test' });
    const a = answers[Math.min(clicked++, answers.length - 1)];
    await onAnswer?.();
    if (a instanceof Error) return json(409, { error: a.message });
    return json(200, a);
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
  const result = () => el.querySelector('[data-testid="forward-result"]');
  const time = () => el.querySelector('[data-testid="forward-time"]')?.textContent;
  // The next status read, 30 seconds later (fake timers only).
  const later = async () => {
    await act(async () => {
      await vi.advanceTimersByTimeAsync(30_000);
    });
    await settle();
  };
  return { el, button, click, calls, posts, result, time, later };
};

const waiting = recorded('postgres', {
  copy: { state: 'ready' },
  port_refused: portRefused,
  source_user: 'dbtrail_db',
  reports: { button: true, forward: true },
});

// served: the port answers for the database now.
const served = recorded('postgres', { copy: { state: 'ready' }, port_line: 'kubectl run psql', source_user: 'dbtrail_db' });

// With a way of the tab's own the notice ends its first sentence there, and
// DBTrail's words follow, folded; without one they follow a colon.
const BLUE = "Reports cannot read the copy through DBTrail's port yet";

describe('forwardResultText', () => {
  // Every text says what happened at the click, never what the port does
  // now: it stays on screen while the card above is read again.
  const cases: [string, ForwardResult, string, boolean][] = [
    [
      'allowed',
      { server: 'db.ns', forward: 'on' },
      "DBTrail saved that its PostgreSQL port may send to the database, as DBTrail's own login, what the copy does not answer: reads only, and only of tables of the copy.",
      true,
    ],
    [
      'allowed, with a warning',
      { server: 'db.ns', forward: 'on', forward_warning: 'the role is a superuser' },
      "DBTrail saved that its PostgreSQL port may send to the database, as DBTrail's own login, what the copy does not answer: reads only, and only of tables of the copy. DBTrail warned about that login: the role is a superuser.",
      false,
    ],
    [
      "allowed, with DBTrail's warning that it could not check the login",
      { server: 'db.ns', forward: 'on', forward_warning: captureWarning },
      "DBTrail saved that its PostgreSQL port may send to the database, as DBTrail's own login, what the copy does not answer: reads only, and only of tables of the copy. " +
        `DBTrail warned about that login: ${captureWarning}.`,
      false,
    ],
    [
      'allowed, with an empty warning',
      { server: 'db.ns', forward: 'on', forward_warning: '  ' },
      "DBTrail saved that its PostgreSQL port may send to the database, as DBTrail's own login, what the copy does not answer: reads only, and only of tables of the copy.",
      true,
    ],
    [
      'nothing to allow',
      { server: 'db.ns', forward: 'nothing' },
      "There was nothing to allow: DBTrail's port answered for this database already, or forwarded with an account of the server's own.",
      true,
    ],
    [
      'the published account',
      { server: 'db.ns', forward: 'needs_own_login', published_account: true },
      "DBTrail connected with the account OpenEverest publishes, which can do everything, so the plugin did not let the port use it. Create DBTrail's own login below: the plugin then lets the port send to the database, as that login, what the copy does not answer.",
      false,
    ],
    [
      // #3906: an account made by hand is not called the published one.
      'an account made by hand',
      { server: 'db.ns', forward: 'needs_own_login' },
      "DBTrail connected with an account that is not the login the plugin created, so the plugin did not let the port use it: from this tab it allows that only for the login it created. Create DBTrail's own login below: the plugin then lets the port send to the database, as that login, what the copy does not answer.",
      false,
    ],
    [
      'an older DBTrail',
      { server: 'db.ns', forward: 'old_dbtrail' },
      'DBTrail did not let the plugin allow its PostgreSQL port to forward for this database, so this DBTrail is older than this plugin. Upgrade DBTrail and its chart.',
      false,
    ],
    [
      'no answer',
      { server: 'db.ns', forward: 'maybe', forward_note: 'DBTrail did not answer (HTTP 502)' },
      "DBTrail's answer about its PostgreSQL port did not arrive, so DBTrail may or may not have saved the permission. DBTrail did not answer (HTTP 502). The card above shows whether the port answers for this database.",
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
    // #3906: the published account is named only when DBTrail connects with it.
    expect(forwardPortText({ needs_own_login: true, published_account: true })).toBe(
      "From this tab: create DBTrail's own login below first. The plugin then lets the port send to the database, as that login, what the copy does not answer. It does not allow that for the account OpenEverest publishes, which can do everything."
    );
    expect(forwardPortText({ needs_own_login: true })).toBe(
      "From this tab: create DBTrail's own login below first. The plugin then lets the port send to the database, as that login, what the copy does not answer. From this tab it allows that only for the login the plugin created, not for the account DBTrail connects with now."
    );
    expect(forwardPortText({ needs_own_login: true })).not.toContain('OpenEverest publishes');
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
      "DBTrail saved that its PostgreSQL port may send to the database"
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
    t = await open([recorded('mysql', { copy: { state: 'none', command: 'kubectl -n dbtrail exec dbtrail-0 -- dbtrail snapshot run db.ns' } })]);
    expect(t.button('Allow forwarding')).toBeUndefined();
    // The first full read stays a command.
    expect(t.el.querySelector('pre[aria-label="Command to run"]')?.textContent).toBe('kubectl -n dbtrail exec dbtrail-0 -- dbtrail snapshot run db.ns');
    await act(async () => root?.unmount());
    host?.remove();
    t = await open([
      recorded('postgres', { copy: { state: 'ready' }, port_refused: portRefused, source_user: 'postgres', reports: { needs_own_login: true } }),
    ]);
    expect(t.button('Allow forwarding')).toBeUndefined();
    expect(t.el.querySelector('[data-testid="forward-port-text"]')?.textContent).toContain("create DBTrail's own login below first");
  });

  it('names the published account only when DBTrail connects with it (#3906)', async () => {
    const withAccount = (user: string, published?: boolean) =>
      recorded('postgres', {
        copy: { state: 'ready' },
        port_refused: portRefused,
        source_user: user,
        reports: { needs_own_login: true, ...(published ? { published_account: true } : {}) },
      });
    let t = await open([withAccount('dbtrail_p3')]);
    const hand = t.el.querySelector('[data-testid="forward-port-text"]')?.textContent ?? '';
    expect(hand).toContain('only for the login the plugin created');
    expect(hand).not.toContain('OpenEverest publishes');
    console.log(`made by hand: ${hand}`);
    await act(async () => root?.unmount());
    host?.remove();
    t = await open([withAccount('postgres', true)]);
    const published = t.el.querySelector('[data-testid="forward-port-text"]')?.textContent ?? '';
    expect(published).toContain('the account OpenEverest publishes, which can do everything');
    console.log(`published: ${published}`);
  });

  it("puts the tab's own way first and folds DBTrail's words, with their commands, under it (#3907)", async () => {
    const t = await open([
      recorded('postgres', { copy: { state: 'ready' }, port_refused: portRefused, source_user: 'postgres', reports: { needs_own_login: true, published_account: true } }),
    ]);
    const notice = [...t.el.querySelectorAll('.MuiAlert-root')].find((a) => a.textContent?.startsWith(BLUE));
    const text = notice?.textContent ?? '';
    expect(text.startsWith("Reports cannot read the copy through DBTrail's port yet.From this tab: create DBTrail's own login below first.")).toBe(true);
    const details = notice?.querySelector('details[data-testid="port-refused-detail"]') as HTMLDetailsElement | null;
    expect(details?.open).toBe(false);
    expect(details?.querySelector('summary')?.textContent).toBe('What DBTrail says about it, with the commands that do the same by hand');
    expect(details?.textContent).toContain(portRefused);
    // DBTrail's words are only inside the folded part.
    expect(text.indexOf(portRefused)).toBeGreaterThan(text.indexOf('From this tab'));
    expect(text.split(portRefused).length).toBe(2);
    console.log(`own way first: ${text}`);
  });

  it("keeps DBTrail's words in the open when the tab has no way of its own, or the port is off", async () => {
    let t = await open([recorded('postgres', { copy: { state: 'ready' }, port_refused: portRefused, reports: { forward: true } })]);
    expect(t.el.querySelector('[data-testid="port-refused-detail"]')).toBeNull();
    expect(t.el.textContent).toContain(`Reports cannot read the copy through DBTrail's port yet: ${portRefused}`);
    await act(async () => root?.unmount());
    host?.remove();
    const off = `DBTrail's PostgreSQL port is turned off. ${portRefused}`;
    t = await open([
      recorded('postgres', { copy: { state: 'ready' }, port_off: true, port_refused: off, source_user: 'postgres', reports: { needs_own_login: true, published_account: true } }),
    ]);
    expect(t.el.querySelector('[data-testid="port-refused-detail"]')).toBeNull();
    expect(t.el.textContent).toContain(`Reports cannot read the copy through DBTrail's port yet: ${off}`);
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

describe("a click's result does not outlive the state it reported", () => {
  // Two presses with different minutes, in the browser's own time zone, and
  // the other minutes the clock moves to: when an answer arrives, and when
  // the status is read again later.
  const pressed = new Date(2026, 11, 22, 14, 5, 40).getTime();
  const pressedAgain = new Date(2026, 11, 22, 14, 9, 10).getTime();
  const answered = new Date(2026, 11, 22, 14, 7, 20).getTime();
  const readLater = new Date(2026, 11, 22, 14, 12, 0).getTime();
  const PREFIX = 'Result of the click at ';

  // start opens the tab with the status read again every 30 seconds by fake
  // timers, and a clock the test sets when it presses. Each answer moves the
  // clock to answered, after hold if one is given; each later read to
  // readLater. The time on screen must stay the press's.
  const start = async (statuses: (StatusResponse | Error)[], answer: Answer | Answer[], hold?: Promise<void>) => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    const now = vi.spyOn(Date, 'now');
    const t = await open(statuses, answer, async () => {
      now.mockReturnValue(answered);
      await hold;
    });
    const press = async (at: number) => {
      now.mockReturnValue(at);
      await t.click('Allow forwarding');
      await t.click('Confirm and allow');
    };
    const later = async () => {
      now.mockReturnValue(readLater);
      await t.later();
    };
    const section = () => t.el.querySelector('[data-testid="allow-forwarding"]')?.textContent ?? '';
    const blue = () => [...t.el.querySelectorAll('.MuiAlert-root')].map((a) => a.textContent ?? '').find((s) => s.startsWith(BLUE));
    return { ...t, now, press, later, section, blue };
  };

  it('the time is the press, not the answer nor a later read', () => {
    for (const other of [answered, readLater, pressedAgain]) expect(clickTimeText(other)).not.toBe(clickTimeText(pressed));
  });

  it('a yes, then the forwarding turned off on DBTrail: the result stays as what happened at the click, and only the card says the port waits', async () => {
    const t = await start([waiting, served, waiting], { server: 'db.ns', forward: 'on' });
    await t.press(pressed);
    const said = forwardResultText({ server: 'db.ns', forward: 'on' });
    expect(t.result()?.textContent).toBe(said);
    expect(t.result()?.className).toContain('Success');
    expect(t.time()).toBe(clickTimeText(pressed));
    expect(t.blue()).toBeUndefined();
    expect(t.button('Allow forwarding')).toBeUndefined();
    console.log(`yes, read after it: ${t.section()}`);

    await t.later();
    // The card says the port waits again and offers the button: the result
    // says what happened at 14:05, under that time.
    expect(t.blue()).toContain(portRefused);
    expect(t.button('Allow forwarding')).toBeTruthy();
    expect(t.result()?.textContent).toBe(said);
    expect(t.time()).toBe(clickTimeText(pressed));
    expect(t.el.textContent?.split(PREFIX).length).toBe(2);
    console.log(`yes, then turned off: ${t.blue()} | ${t.section()}`);
  });

  it("a yes DBTrail saved with its warning is a warning that says it was saved", async () => {
    const t = await start([waiting, served], { server: 'db.ns', forward: 'on', forward_warning: captureWarning });
    await t.press(pressed);
    const r = t.result();
    expect(r?.className).toContain('Warning');
    expect(r?.className).not.toContain('Success');
    expect(r?.textContent).toBe(forwardResultText({ server: 'db.ns', forward: 'on', forward_warning: captureWarning }));
    expect(r?.textContent).toContain('DBTrail saved that');
    expect(r?.textContent).toContain(captureWarning);
    expect(t.time()).toBe(clickTimeText(pressed));
    console.log(`yes with a warning: ${t.section()}`);
  });

  it('an answered click stays on screen, with its time, when the next status read fails', async () => {
    const t = await start([waiting, new Error('the plugin could not reach DBTrail')], { server: 'db.ns', forward: 'on' });
    await t.press(pressed);
    expect(t.el.textContent).toContain('The state could not be read again, so what is below may be old: the plugin could not reach DBTrail');
    expect(t.result()?.textContent).toBe(forwardResultText({ server: 'db.ns', forward: 'on' }));
    expect(t.time()).toBe(clickTimeText(pressed));
    await t.later();
    expect(t.result()?.textContent).toBe(forwardResultText({ server: 'db.ns', forward: 'on' }));
    expect(t.time()).toBe(clickTimeText(pressed));
    console.log(`yes, read after it failed: ${t.section()}`);
  });

  it("the plugin's refusal is drawn as it came, under the time of its click", async () => {
    const refusal = "DBTrail's port is being allowed to forward for this database. Wait for that to end: the tab then shows whether the port answers for it";
    const t = await start([waiting], new Error(refusal));
    await t.press(pressed);
    expect(t.result()).toBeNull();
    const alerts = [...t.el.querySelectorAll('[data-testid="allow-forwarding"] .MuiAlert-root')];
    expect(alerts.map((a) => a.textContent)).toEqual([refusal]);
    expect(alerts[0].className).toContain('Error');
    expect(t.time()).toBe(clickTimeText(pressed));
    expect(t.button('Allow forwarding')).toBeTruthy();
    console.log(`refused by the plugin: ${t.section()}`);
  });

  it('two clicks in a row: only the last one is on screen, with its own time', async () => {
    const refused: ForwardResult = { server: 'db.ns', forward: 'refused', forward_note: 'the source is not a service name inside the cluster' };
    const t = await start([waiting, waiting, served], [refused, { server: 'db.ns', forward: 'on' }]);
    await t.press(pressed);
    expect(t.result()?.textContent).toBe(forwardResultText(refused));
    expect(t.result()?.className).toContain('Warning');
    expect(t.time()).toBe(clickTimeText(pressed));
    console.log(`first click refused: ${t.section()}`);
    t.now.mockReturnValue(pressedAgain);
    // Pressing the button again puts the last result away before the
    // confirmation.
    await t.click('Allow forwarding');
    expect(t.result()).toBeNull();
    expect(t.time()).toBeUndefined();
    await t.click('Confirm and allow');
    expect(t.posts('/api/allow-forwarding').length).toBe(2);
    expect(t.el.querySelectorAll('[data-testid="forward-result"]').length).toBe(1);
    expect(t.result()?.textContent).toBe(forwardResultText({ server: 'db.ns', forward: 'on' }));
    expect(t.time()).toBe(clickTimeText(pressedAgain));
    expect(t.el.textContent).not.toContain(clickTimeText(pressed));
    console.log(`second click: ${t.section()}`);
  });

  it('no time line while DBTrail is being asked: it comes with the answer', async () => {
    let release = () => {};
    const hold = new Promise<void>((r) => (release = r));
    const t = await start([waiting, served], { server: 'db.ns', forward: 'on' }, hold);
    await t.press(pressed);
    expect(t.el.textContent).toContain('DBTrail is being asked. This takes a few seconds.');
    expect(t.el.textContent).not.toContain(PREFIX);
    expect(t.time()).toBeUndefined();
    expect(t.result()).toBeNull();
    await act(async () => release());
    await settle();
    expect(t.time()).toBe(clickTimeText(pressed));
    expect(t.result()?.textContent).toBe(forwardResultText({ server: 'db.ns', forward: 'on' }));
  });

  it('the result stays when the next status finds DBTrail not answering, and once when it answers again', async () => {
    const dbtrailDown: StatusResponse = {
      ...served,
      dbtrail: { configured: true, registered: false, error: 'DBTrail did not answer: dial tcp 10.0.0.7:8080: connect: connection refused' },
    };
    const t = await start([waiting, dbtrailDown, served], { server: 'db.ns', forward: 'on' });
    await t.press(pressed);
    const said = forwardResultText({ server: 'db.ns', forward: 'on' });
    expect(t.el.textContent).toContain('DBTrail did not answer: dial tcp 10.0.0.7:8080: connect: connection refused');
    expect(t.result()?.textContent).toBe(said);
    expect(t.time()).toBe(clickTimeText(pressed));
    expect(t.button('Allow forwarding')).toBeUndefined();
    const card = () => [...t.el.querySelectorAll('.MuiCard-root')].find((c) => c.textContent?.startsWith('DBTrail'))?.textContent;
    console.log(`yes, then DBTrail not answering: ${card()}`);
    await t.later();
    expect(t.el.textContent).not.toContain('DBTrail did not answer');
    expect(t.el.querySelectorAll('[data-testid="forward-result"]').length).toBe(1);
    expect(t.result()?.textContent).toBe(said);
    expect(t.time()).toBe(clickTimeText(pressed));
    console.log(`yes, then DBTrail answering again: ${card()}`);
  });

  it('the status turns off and then on again: the result stays the same, once', async () => {
    const t = await start([waiting, served, waiting, served], { server: 'db.ns', forward: 'on' });
    await t.press(pressed);
    const said = t.section();
    await t.later();
    expect(t.blue()).toContain(portRefused);
    expect(t.section()).toContain(t.result()?.textContent ?? 'no result');
    await t.later();
    expect(t.blue()).toBeUndefined();
    expect(t.button('Allow forwarding')).toBeUndefined();
    expect(t.section()).toBe(said);
    expect(t.el.querySelectorAll('[data-testid="forward-result"]').length).toBe(1);
    expect(t.time()).toBe(clickTimeText(pressed));
    expect(t.posts('/api/allow-forwarding').length).toBe(1);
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
