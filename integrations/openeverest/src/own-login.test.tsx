import { act } from 'react';
import { createRoot, Root } from 'react-dom/client';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { OwnLoginPlan, OwnLoginResult, StatusResponse } from './api';
import {
  applyOwnLogin,
  getOwnLoginPlan,
  OWN_LOGIN_APPLY_TIMEOUT_MS,
  OWN_LOGIN_PLAN_TIMEOUT_MS,
  ownLoginAccountText,
  clickTimeText,
  ownLoginDeniedText,
  ownLoginDismissLabel,
  OwnLoginError,
  ownLoginIntroText,
  ownLoginLostText,
  ownLoginOffered,
  ownLoginPlanErrorText,
  ownLoginPlanNoAnswerText,
  ownLoginPlanText,
  ownLoginReadingText,
  ownLoginRereadText,
  ownLoginRunningText,
  ownLoginSeverity,
  textBlocks,
} from './api';
import { DBTrailTab } from './dbtrail-tab';
import { OwnLoginHandle, useOwnLogin } from './own-login';
import * as fx from './own-login.fixtures';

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

const recorded = (family: 'mysql' | 'postgres' = 'mysql', state = 'running', user?: string): StatusResponse => ({
  provider: family === 'mysql' ? 'percona-xtradb-cluster' : 'provider-cloudnative-pg',
  family,
  supported: true,
  capture: { checked: true, ready: true, checks: [] },
  history: { configured: false },
  dbtrail: {
    configured: true,
    registered: true,
    server: { id: '1', name: 'db.ns', state },
    source_user: user ?? (family === 'mysql' ? 'root' : 'postgres'),
  },
  turn_on: { configured: true },
});

const absent = (): StatusResponse => ({
  ...recorded(),
  dbtrail: { configured: true, registered: false, address: 'db-haproxy.ns.svc:3306' },
  turn_on: { configured: true, account: 'root', address: 'db-haproxy.ns.svc:3306' },
});

const AS = 'DBTrail connects to this database as';

const settle = async () => {
  for (let i = 0; i < 8; i++) {
    await act(async () => {
      await new Promise((r) => setTimeout(r, 0));
    });
  }
};

// What the plugin answers: a status and a body, or a function that answers
// as it likes, or throws.
type Reply = { status: number; body: unknown } | (() => Response | Promise<Response>);
const ok = (body: unknown): Reply => ({ status: 200, body });
// refuse answers a refusal as the plugin wrote it: its words, and its mark
// when it has one.
const refuse = ({ status, ...body }: { status: number; error: string; outcome_unknown?: boolean }): Reply => ({ status, body });
const json = (status: number, body: unknown) =>
  new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } });
const answer = (r: Reply): Response | Promise<Response> => (typeof r === 'function' ? r() : json(r.status, r.body));

// One database as the plugin answers for it: the statuses in order (the last
// one from then on), the plans in order and the clicks in order.
interface Scripted {
  status?: StatusResponse;
  // 'fail' is a read of the status the plugin answers with an error.
  statuses?: (StatusResponse | 'fail')[];
  plans?: Reply[];
  applies?: Reply[];
}

// open renders the tab of the database db on a plugin that answers as o
// says, and as o.db2 says for the database db2 (not added to DBTrail when
// left out).
const open = async (o: Scripted & { db2?: Scripted }) => {
  const calls: { path: string; method: string; body: unknown }[] = [];
  const scripts: Record<string, Scripted> = { db: o, db2: o.db2 ?? { status: absent() } };
  const used: Record<string, { statuses: number; plans: number; applies: number }> = {
    db: { statuses: 0, plans: 0, applies: 0 },
    db2: { statuses: 0, plans: 0, applies: 0 },
  };
  const pluginFetch = async (path: string, init?: RequestInit): Promise<Response> => {
    const method = init?.method ?? 'GET';
    calls.push({ path, method, body: init?.body });
    const name = new URLSearchParams(path.split('?')[1] ?? '').get('instance') ?? '';
    const s = scripts[name];
    const n = used[name];
    if (!s) return json(404, { error: `not in this test: ${path}` });
    if (path.startsWith('/api/status')) {
      const statuses = s.statuses ?? [s.status ?? recorded()];
      const status = statuses[Math.min(n.statuses++, statuses.length - 1)];
      return status === 'fail' ? json(500, { error: 'the status broke' }) : json(200, status);
    }
    const plans = s.plans ?? [];
    const applies = s.applies ?? [];
    if (path.startsWith('/api/own-login') && method === 'GET') {
      if (plans.length === 0) throw new Error('no plan was expected');
      return answer(plans[Math.min(n.plans++, plans.length - 1)]);
    }
    if (path.startsWith('/api/own-login') && method === 'POST') {
      if (applies.length === 0) throw new Error('no click was expected');
      return answer(applies[Math.min(n.applies++, applies.length - 1)]);
    }
    return json(404, { error: `not in this test: ${path}` });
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
  const text = () => el.textContent ?? '';
  const button = (name: string) => [...el.querySelectorAll('button')].find((b) => b.textContent === name);
  const click = async (name: string) => {
    const b = button(name);
    expect(b, `button ${name} in: ${text()}`).toBeTruthy();
    await act(async () => b?.click());
    await settle();
  };
  const tab = async (name: string) => {
    const t = [...el.querySelectorAll('[role="tab"]')].find((x) => x.textContent === name) as HTMLElement;
    await act(async () => t.click());
    await settle();
  };
  const gets = () => calls.filter((c) => c.path.startsWith('/api/own-login') && c.method === 'GET');
  const posts = () => calls.filter((c) => c.path.startsWith('/api/own-login') && c.method === 'POST');
  const alert = (severity: 'Success' | 'Info' | 'Warning' | 'Error') =>
    [...el.querySelectorAll(`.MuiAlert-standard${severity}`)].map((a) => a.textContent ?? '');
  const sql = () => el.querySelector('pre[aria-label="SQL of the plan"]')?.textContent ?? null;
  const confirmButtons = () => [...el.querySelectorAll('button')].filter((b) => (b.textContent ?? '').startsWith('Confirm'));
  // The two places a screen reader listens to: the progress of a read or a
  // click, and a plan that was not read.
  const progress = () => el.querySelector('[role="status"][aria-live="polite"]:not([aria-label])');
  const planNotice = () => el.querySelector('[role="status"][aria-live="polite"][aria-label="Reading of the plan"]');
  return { el, text, button, click, tab, calls, gets, posts, alert, sql, confirmButtons, show, progress, planNotice };
};

// drawn is the text of the tab where it draws s (#3774): as it is when it
// holds no command, else its paragraphs with each command in a box of its
// own, which has a Copy button after it.
const drawn = (s = ''): string => {
  const blocks = textBlocks(s);
  if (!blocks.some((b) => b.kind === 'code')) return s;
  return blocks.map((b) => (b.kind === 'code' ? `${b.text}Copy` : b.text)).join('');
};

const SHOW = 'Show what it would do';
const CREATE = 'Confirm and create the login';
const REPLACE = 'Confirm and replace the login';
const path = '/api/own-login?k8sCluster=main&namespace=ns&instance=db';

// held is a reply that stays unanswered until release is called.
const held = (body: unknown, status = 200) => {
  let release: () => void = () => undefined;
  const gate = new Promise<void>((r) => (release = r));
  const reply: Reply = async () => {
    await gate;
    return json(status, body);
  };
  return { reply, release: () => release() };
};

describe('ownLoginOffered', () => {
  const change = (d: Partial<StatusResponse['dbtrail']>): StatusResponse => {
    const s = recorded();
    return { ...s, dbtrail: { ...s.dbtrail, ...d } };
  };
  it.each<[string, StatusResponse, boolean]>([
    ['recorded and running', recorded(), true],
    ['recorded and stopped', recorded('mysql', 'stopped'), true],
    ['not added to DBTrail', absent(), false],
    ['no DBTrail', change({ configured: false }), false],
    ['registered, but no server to name', change({ server: undefined }), false],
    ['more than one server may record it', change({ ambiguous: true, candidates: ['a', 'b'] }), false],
    ['another kind of database', change({ other_family: true }), false],
    ['another cluster', change({ other_cluster: true }), false],
    ['a database DBTrail does not record', { ...recorded(), supported: false }, false],
  ])('%s', (_, status, want) => {
    expect(ownLoginOffered(status)).toBe(want);
  });
});

describe("DBTrail's own login", () => {
  it('a database DBTrail does not record has no section, and nothing is asked', async () => {
    const t = await open({ status: absent() });
    expect(t.text()).not.toContain("DBTrail's own login");
    expect(t.button(SHOW)).toBeUndefined();
    expect(t.gets()).toEqual([]);
  });

  it('says which account DBTrail connects with from the status, and asks for no plan until the button is pressed', async () => {
    // No plan is scripted: asking for one fails the test.
    const t = await open({ status: fx.mysqlStatus });
    expect(fx.mysqlStatus.dbtrail.source_user).toBe('root');
    expect(t.text()).toContain("DBTrail's own login");
    expect(t.text()).toContain(`${AS} root.`);
    expect(t.text()).toContain(ownLoginIntroText);
    expect(t.gets()).toEqual([]);
    expect(t.posts()).toEqual([]);
    expect(t.alert('Warning')).toEqual([]);
    expect(t.alert('Info')).toEqual([]);
    expect(t.sql()).toBeNull();
    expect(t.confirmButtons()).toEqual([]);
    // Nor on a visit to the History view and back.
    await t.tab('History');
    await t.tab('Status');
    expect(t.gets()).toEqual([]);
  });

  it('a status without the account (an older plugin) shows no line about it, and no guess', async () => {
    const old = recorded();
    delete old.dbtrail.source_user;
    const t = await open({ status: old, plans: [ok(fx.mysqlCreate)] });
    expect(t.text()).toContain("DBTrail's own login");
    expect(t.text()).not.toContain(AS);
    // The plan names an account: it is not taken for the one in use.
    await t.click(SHOW);
    expect(fx.mysqlCreate.current_user).toBe('root');
    expect(t.text()).not.toContain(AS);
    for (const user of ['', '  ', 7, null]) {
      expect(ownLoginAccountText({ ...old, dbtrail: { ...old.dbtrail, source_user: user as string } })).toBe('');
    }
    expect(ownLoginAccountText(undefined)).toBe('');
  });

  it('the account line follows the status as it is read again every 30 seconds', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    try {
      const t = await open({ statuses: [recorded(), recorded('mysql', 'running', 'dbtrail_db')] });
      expect(t.text()).toContain(`${AS} root.`);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(29_000);
      });
      expect(t.text()).toContain(`${AS} root.`);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(1_000);
      });
      await settle();
      expect(t.text()).toContain(`${AS} dbtrail_db.`);
      expect(t.text()).not.toContain(`${AS} root.`);
      expect(t.gets()).toEqual([]);
    } finally {
      vi.useRealTimers();
    }
  });

  it('shows the plan before anything is done: the account, every statement, every note', async () => {
    const t = await open({ plans: [ok(fx.mysqlCreate)] });
    await t.click(SHOW);
    const text = t.text();
    expect(text).toContain(ownLoginPlanText(fx.mysqlCreate));
    expect(text).toContain(`This would create the login ${fx.mysqlCreate.account} on the database`);
    expect(t.sql()).toBe(fx.mysqlCreate.statements?.join('\n'));
    for (const note of fx.mysqlCreate.notes ?? []) expect(text).toContain(note);
    expect(text).toContain('with the password left out. None of it was run yet.');
    expect(t.gets()).toEqual([{ path, method: 'GET', body: undefined }]);
    expect(t.posts()).toEqual([]);
    expect(t.button(CREATE)?.disabled).toBe(false);
    console.log(`mysql plan: ${text}`);
  });

  it('the Copy button copies the whole SQL', async () => {
    const writeText = vi.fn(async () => undefined);
    Object.defineProperty(navigator, 'clipboard', { value: { writeText }, configurable: true });
    try {
      const t = await open({ plans: [ok(fx.mysqlCreate)] });
      await t.click(SHOW);
      await t.click('Copy');
      expect(writeText).toHaveBeenCalledWith(fx.mysqlCreate.statements?.join('\n'));
      expect(t.button('Copied')).toBeTruthy();
    } finally {
      Reflect.deleteProperty(navigator, 'clipboard');
    }
  });

  it('Cancel sends nothing and closes the plan', async () => {
    const t = await open({ plans: [ok(fx.mysqlCreate)] });
    await t.click(SHOW);
    await t.click('Cancel');
    expect(t.posts()).toEqual([]);
    expect(t.sql()).toBeNull();
    expect(t.button(SHOW)).toBeTruthy();
  });

  it('confirming sends the hash of the plan on screen, once, and shows what the plugin answered', async () => {
    const confirm = vi.spyOn(window, 'confirm');
    const t = await open({ statuses: [fx.mysqlStatus, fx.mysqlStatusOwn], plans: [ok(fx.mysqlCreate)], applies: [ok(fx.mysqlApplied)] });
    await t.click(SHOW);
    await t.click(CREATE);
    expect(confirm).not.toHaveBeenCalled();
    expect(t.posts()).toEqual([{ path, method: 'POST', body: JSON.stringify({ plan: fx.mysqlCreate.hash }) }]);
    expect(t.alert('Success')).toEqual([fx.mysqlApplied.message]);
    expect(t.alert('Error')).toEqual([]);
    expect(t.alert('Warning')).toEqual([]);
    // The status was read again, and the account line is the status's: the
    // account from before the click is not said next to the result.
    expect(t.calls.filter((c) => c.path.startsWith('/api/status')).length).toBe(2);
    expect(fx.mysqlStatusOwn.dbtrail.source_user).toBe(fx.mysqlApplied.account);
    expect(t.text()).toContain(`${AS} ${fx.mysqlApplied.account}.`);
    expect(t.text()).not.toContain(`${AS} root.`);
    // The plan is closed, and was not read again.
    expect(t.gets().length).toBe(1);
    expect(t.sql()).toBeNull();
    expect(t.confirmButtons()).toEqual([]);
    console.log(`mysql result: ${t.text()}`);
  });

  it('after a click that went well, the plan from before it is gone: asking again reads a new one', async () => {
    const t = await open({ plans: [ok(fx.mysqlCreate), ok(fx.mysqlAlready)], applies: [ok(fx.mysqlApplied)] });
    await t.click(SHOW);
    await t.click(CREATE);
    expect(t.gets().length).toBe(1);
    await t.click(SHOW);
    expect(t.gets().length).toBe(2);
    expect(t.text()).toContain(drawn(fx.mysqlAlready.reason));
    expect(t.text()).not.toContain(ownLoginPlanText(fx.mysqlCreate));
    expect(t.confirmButtons()).toEqual([]);
    // How the click ended stays above the new plan.
    expect(t.alert('Success')).toEqual([fx.mysqlApplied.message]);
  });

  it('a plan that replaces a login says so, and its button too', async () => {
    const t = await open({ plans: [ok(fx.mysqlRotate)], applies: [ok(fx.mysqlRotated)] });
    await t.click(SHOW);
    expect(t.text()).toContain(`This would replace the login ${fx.mysqlRotate.account}, which exists already`);
    for (const note of fx.mysqlRotate.notes ?? []) expect(t.text()).toContain(note);
    expect(t.button(CREATE)).toBeUndefined();
    await t.click(REPLACE);
    expect(t.posts().map((p) => p.body)).toEqual([JSON.stringify({ plan: fx.mysqlRotate.hash })]);
    expect(t.text()).toContain(fx.mysqlRotated.message);
  });

  it('a manual plan shows the SQL to run by hand and what to do next, with nothing to confirm', async () => {
    const t = await open({ plans: [ok(fx.mariadbManual)] });
    await t.click(SHOW);
    const text = t.text();
    expect(text).toContain(`The plugin does not create the login ${fx.mariadbManual.account} here: ${fx.mariadbManual.reason}`);
    expect(t.sql()).toBe(fx.mariadbManual.statements?.join('\n'));
    expect(t.sql()).toContain('<choose a password>');
    expect(text).toContain('The SQL to run by hand. The plugin ran none of it.');
    expect(text).toContain(drawn(fx.mariadbManual.next_step));
    expect(t.confirmButtons()).toEqual([]);
    await t.click('Close');
    expect(t.posts()).toEqual([]);
    expect(t.sql()).toBeNull();
    console.log(`manual plan: ${text}`);
  });

  // #3774: the command is a box of its own to copy, not words in a sentence.
  it('a command inside a plan and inside a refusal is drawn in a box of its own', async () => {
    const commands = (t: { el: HTMLElement }) => [...t.el.querySelectorAll('pre[aria-label="Command to run"]')].map((p) => p.textContent);
    const manual = await open({ plans: [ok(fx.mariadbManual)] });
    await manual.click(SHOW);
    expect(commands(manual)).toEqual(['dbtrail server edit --user=dbtrail_db -p db.ns']);
    const refused = await open({ plans: [ok(fx.mysqlCreate)], applies: [refuse(fx.busyTimedOut)] });
    await refused.click(SHOW);
    expect(commands(refused)).toEqual([]);
    await refused.click(CREATE);
    expect(commands(refused)).toEqual(['dbtrail server edit --user=root -p db.ns']);
    // The words around it stay, in the alert.
    expect(refused.alert('Warning')[0]).toContain('then press the button again:');
    expect(refused.alert('Warning')[0]).toContain('stays in the database');
  });

  it('a plan that is already done says so, with nothing to confirm', async () => {
    const t = await open({ plans: [ok(fx.mysqlAlready)] });
    await t.click(SHOW);
    expect(t.text()).toContain(drawn(fx.mysqlAlready.reason));
    expect(t.sql()).toBeNull();
    expect(t.confirmButtons()).toEqual([]);
    expect(t.button('Close')).toBeTruthy();
    console.log(`already: ${t.text()}`);
  });

  it('a refused plan shows the reason, with nothing to confirm', async () => {
    const t = await open({ plans: [ok(fx.mysqlRefused)] });
    await t.click(SHOW);
    expect(t.text()).toContain(drawn(`Nothing would be created: ${fx.mysqlRefused.reason}`));
    expect(t.confirmButtons()).toEqual([]);
    expect(t.posts()).toEqual([]);
    console.log(`refused: ${t.text()}`);
  });

  it('a plan this tab does not know offers nothing to confirm', async () => {
    const newer: OwnLoginPlan = { ...fx.mysqlCreate, action: 'migrate', reason: 'a newer plugin wrote this' };
    const t = await open({ plans: [ok(newer)] });
    await t.click(SHOW);
    expect(t.text()).toContain('This tab does not know the plan the plugin answered (migrate)');
    expect(t.text()).toContain('a newer plugin wrote this');
    expect(t.sql()).toBe(newer.statements?.join('\n'));
    expect(t.confirmButtons()).toEqual([]);
  });

  it('a plan that changed since it was shown is read again and shown again, and never run unseen', async () => {
    const t = await open({
      plans: [ok(fx.mysqlCreate), ok(fx.mysqlRotate)],
      applies: [refuse(fx.planChanged), ok(fx.mysqlRotated)],
    });
    await t.click(SHOW);
    await t.click(CREATE);
    // The plugin's words, and the new plan, which waits for a new confirmation.
    expect(t.alert('Warning')).toEqual([fx.planChanged.error]);
    expect(t.alert('Info')).toEqual([ownLoginRereadText]);
    expect(t.posts().length).toBe(1);
    expect(t.gets().length).toBe(2);
    expect(t.sql()).toBe(fx.mysqlRotate.statements?.join('\n'));
    expect(t.button(CREATE)).toBeUndefined();
    expect(t.alert('Success')).toEqual([]);
    await t.click(REPLACE);
    expect(t.posts().map((p) => p.body)).toEqual([
      JSON.stringify({ plan: fx.mysqlCreate.hash }),
      JSON.stringify({ plan: fx.mysqlRotate.hash }),
    ]);
    expect(fx.mysqlRotate.hash).not.toBe(fx.mysqlCreate.hash);
  });

  it('while the plan is read again, the old one cannot be confirmed', async () => {
    const again = held(fx.mysqlRotate);
    const t = await open({
      plans: [ok(fx.mysqlCreate), again.reply],
      applies: [refuse(fx.planChanged)],
    });
    await t.click(SHOW);
    await t.click(CREATE);
    expect(t.confirmButtons()).toEqual([]);
    expect(t.sql()).toBeNull();
    expect(t.button('Reading the plan')?.disabled).toBe(true);
    expect(t.text()).toContain(ownLoginReadingText);
    await act(async () => again.release());
    await settle();
    expect(t.button(REPLACE)?.disabled).toBe(false);
    expect(t.posts().length).toBe(1);
  });

  it('a plan that cannot be read again after a refusal shows both, and nothing to confirm', async () => {
    const t = await open({
      plans: [ok(fx.mysqlCreate), refuse(fx.cannotLogIn)],
      applies: [refuse(fx.planChanged)],
    });
    await t.click(SHOW);
    await t.click(CREATE);
    expect(t.alert('Warning')).toEqual([fx.planChanged.error, ownLoginPlanErrorText(fx.cannotLogIn.error)]);
    expect(t.confirmButtons()).toEqual([]);
    expect(t.button(SHOW)).toBeTruthy();
  });

  it('is disabled while it runs, says it can take two minutes, and two clicks send one request', async () => {
    const click = held(fx.mysqlApplied);
    const t = await open({ plans: [ok(fx.mysqlCreate)], applies: [click.reply] });
    await t.click(SHOW);
    const b = t.button(CREATE);
    // Two clicks before the tab drew the first one.
    await act(async () => {
      b?.click();
      b?.click();
    });
    await settle();
    expect(t.posts().length).toBe(1);
    const working = t.button('Working on it');
    expect(working?.disabled).toBe(true);
    expect(t.button('Cancel')?.disabled).toBe(true);
    await act(async () => working?.click());
    expect(t.posts().length).toBe(1);
    expect(t.progress()?.textContent).toBe(ownLoginRunningText);
    expect(ownLoginRunningText).toContain('up to two minutes');
    // What a visit to another database costs is said before it is made.
    expect(ownLoginRunningText).toContain('If you open another database before it ends, its result is not shown');
    expect(ownLoginRunningText).toContain('when you come back, this section says which account DBTrail connects with');
    // The plan it runs stays on screen.
    expect(t.sql()).toBe(fx.mysqlCreate.statements?.join('\n'));
    expect(t.alert('Success')).toEqual([]);
    await act(async () => click.release());
    await settle();
    expect(t.button('Working on it')).toBeUndefined();
    expect(t.alert('Success')).toEqual([fx.mysqlApplied.message]);
    expect(t.posts().length).toBe(1);
  });

  it('a running click and its result outlive a visit to the History view', async () => {
    const click = held(fx.mysqlApplied);
    const t = await open({ plans: [ok(fx.mysqlCreate)], applies: [click.reply] });
    await t.click(SHOW);
    await t.click(CREATE);
    await t.tab('History');
    expect(t.text()).not.toContain("DBTrail's own login");
    await t.tab('Status');
    expect(t.button('Working on it')?.disabled).toBe(true);
    await t.tab('History');
    await act(async () => click.release());
    await settle();
    await t.tab('Status');
    expect(t.alert('Success')).toEqual([fx.mysqlApplied.message]);
    expect(t.posts().length).toBe(1);
  });

  it("another instance does not show this one's click", async () => {
    const click = held(fx.mysqlApplied);
    const t = await open({ plans: [ok(fx.mysqlCreate)], applies: [click.reply] });
    await t.click(SHOW);
    await t.click(CREATE);
    await t.show('db2');
    await settle();
    expect(t.text()).not.toContain("DBTrail's own login");
    await act(async () => click.release());
    await settle();
    expect(t.text()).not.toContain(fx.mysqlApplied.message);
  });

  it('with a click of one database still running, another database has its own plan, path and hash, and nothing of the first to confirm', async () => {
    const first = { ...fx.mysqlApplied, message: "The first database: its click ended well." };
    const click = held(first);
    const t = await open({
      plans: [ok(fx.mysqlCreate)],
      applies: [click.reply],
      db2: { status: recorded('mysql', 'running', 'admin2'), plans: [ok(fx.mysqlRotate)], applies: [ok(fx.mysqlRotated)] },
    });
    const path2 = '/api/own-login?k8sCluster=main&namespace=ns&instance=db2';
    await t.click(SHOW);
    await t.click(CREATE);
    expect(t.posts()).toEqual([{ path, method: 'POST', body: JSON.stringify({ plan: fx.mysqlCreate.hash }) }]);

    // The other database, while that click runs.
    await t.show('db2');
    await settle();
    expect(t.text()).toContain("DBTrail's own login");
    expect(t.text()).toContain(`${AS} admin2.`);
    // Nothing of the first one: no plan, no button to confirm, no click
    // said to run, and its plan was not asked for here.
    expect(t.sql()).toBeNull();
    expect(t.confirmButtons()).toEqual([]);
    expect(t.button('Working on it')).toBeUndefined();
    expect(t.progress()?.textContent).toBe('');
    expect(t.button(SHOW)?.disabled).toBe(false);
    expect(t.gets().map((c) => c.path)).toEqual([path]);

    await t.click(SHOW);
    expect(t.gets().map((c) => c.path)).toEqual([path, path2]);
    expect(t.sql()).toBe(fx.mysqlRotate.statements?.join('\n'));
    expect(t.button(CREATE)).toBeUndefined();
    await t.click(REPLACE);
    expect(fx.mysqlRotate.hash).not.toBe(fx.mysqlCreate.hash);
    expect(t.posts()).toEqual([
      { path, method: 'POST', body: JSON.stringify({ plan: fx.mysqlCreate.hash }) },
      { path: path2, method: 'POST', body: JSON.stringify({ plan: fx.mysqlRotate.hash }) },
    ]);
    expect(t.alert('Success')).toEqual([fx.mysqlRotated.message]);

    // The first click ends: its result is not this database's.
    await act(async () => click.release());
    await settle();
    expect(t.alert('Success')).toEqual([fx.mysqlRotated.message]);
    expect(t.text()).not.toContain(first.message);
    expect(t.posts().length).toBe(2);
  });

  it.each<[string, () => Response]>([
    ['the request fails', () => { throw new TypeError('Failed to fetch'); }],
    ['a 200 cut short', () => new Response('{"login":"ne', { status: 200 })],
    ['a 200 that does not decode', () => new Response('<html>', { status: 200 })],
    ['a 200 of something else', () => new Response('null', { status: 200 })],
    ['a 200 without the result', () => new Response('{}', { status: 200 })],
    ['a 200 without the message', () => new Response('{"login":"new","capturing":true}', { status: 200 })],
  ])('an answer that did not arrive says the result is not known, and is not asked for again: %s', async (_, reply) => {
    const t = await open({ plans: [ok(fx.mysqlCreate)], applies: [reply] });
    await t.click(SHOW);
    await t.click(CREATE);
    expect(t.alert('Warning')).toEqual([ownLoginLostText]);
    expect(t.alert('Success')).toEqual([]);
    for (const want of ['is not known', 'Wait a minute', 'this section then says which account', 'Do not confirm again']) {
      expect(ownLoginLostText).toContain(want);
    }
    // Sent once; the plan is neither read again nor left to confirm.
    expect(t.posts().length).toBe(1);
    expect(t.gets().length).toBe(1);
    expect(t.confirmButtons()).toEqual([]);
    expect(t.sql()).toBeNull();
    expect(t.alert('Info')).toEqual([]);
    expect(t.calls.filter((c) => c.path.startsWith('/api/status')).length).toBe(2);
  });

  it.each<[string, { status: number; error: string; outcome_unknown?: boolean }]>([
    ['409, an answer was lost a moment ago', fx.held],
    ['502, DBTrail did not say how it ended', fx.maybeDone],
    ['409, DBTrail was busy until the click ran out of time', fx.busyTimedOut],
  ])('an answer the plugin marks as not known is kept like one that did not arrive: %s', async (_, refusal) => {
    expect(refusal.outcome_unknown).toBe(true);
    const t = await open({ plans: [ok(fx.mysqlCreate)], applies: [refuse(refusal)] });
    await t.click(SHOW);
    await t.click(CREATE);
    // The plugin's words, as a warning.
    expect(t.alert('Warning')).toEqual([drawn(refusal.error)]);
    expect(t.alert('Error')).toEqual([]);
    // No plan read again, none on screen, nothing to confirm next to words
    // that say to wait.
    expect(t.posts().length).toBe(1);
    expect(t.gets().length).toBe(1);
    expect(t.alert('Info')).toEqual([]);
    expect(t.sql()).toBeNull();
    expect(t.confirmButtons()).toEqual([]);
    // Until the plan is asked for again: the warning stays above it.
    await t.click(SHOW);
    expect(t.gets().length).toBe(2);
    expect(t.alert('Warning')).toEqual([drawn(refusal.error)]);
    expect(t.button(CREATE)?.disabled).toBe(false);
    expect(t.posts().length).toBe(1);
    console.log(`not known: ${t.text()}`);
  });

  it('the mark decides, not the words', async () => {
    // The words of an answer that is not known, without the mark: a refusal
    // like any other.
    const words = { status: fx.maybeDone.status, error: fx.maybeDone.error };
    let t = await open({ plans: [ok(fx.mysqlCreate)], applies: [refuse(words)] });
    await t.click(SHOW);
    await t.click(CREATE);
    expect(t.alert('Error')).toEqual([words.error]);
    expect(t.gets().length).toBe(2);
    expect(t.button(CREATE)?.disabled).toBe(false);
    await act(async () => root?.unmount());
    host?.remove();

    // Plain words with the mark: not known.
    t = await open({ plans: [ok(fx.mysqlCreate)], applies: [refuse({ status: 502, error: 'something went wrong', outcome_unknown: true })] });
    await t.click(SHOW);
    await t.click(CREATE);
    expect(t.alert('Warning')).toEqual(['something went wrong']);
    expect(t.gets().length).toBe(1);
    expect(t.confirmButtons()).toEqual([]);
    await act(async () => root?.unmount());
    host?.remove();

    // Only true is the mark.
    for (const mark of ['true', 1, false, null]) {
      t = await open({ plans: [ok(fx.mysqlCreate)], applies: [{ status: 502, body: { error: 'no', outcome_unknown: mark } }] });
      await t.click(SHOW);
      await t.click(CREATE);
      expect(t.alert('Error'), String(mark)).toEqual(['no']);
      expect(t.button(CREATE)?.disabled).toBe(false);
      await act(async () => root?.unmount());
      host?.remove();
    }
  });

  it.each<[string, { status: number; error: string; outcome_unknown?: boolean }, 'Warning' | 'Error']>([
    ['403, no permission', fx.notAllowed, 'Error'],
    ['409, another click runs', fx.busy, 'Warning'],
    ['502, the new login cannot log in', fx.cannotLogIn, 'Error'],
    ['504, no time left for DBTrail', fx.noTimeLeft, 'Error'],
    ['409, the plan creates nothing', fx.noAccountToCreate, 'Warning'],
  ])("the plugin's own refusal keeps its words: %s", async (_, refusal, severity) => {
    expect(refusal.outcome_unknown).toBeUndefined();
    const t = await open({ plans: [ok(fx.mysqlCreate)], applies: [refuse(refusal)] });
    await t.click(SHOW);
    await t.click(CREATE);
    expect(t.alert(severity)).toEqual([drawn(refusal.error)]);
    expect(t.alert('Success')).toEqual([]);
    expect(t.posts().length).toBe(1);
    // The plan was read again, and waits for a new confirmation.
    expect(t.gets().length).toBe(2);
    expect(t.alert('Info')).toEqual([ownLoginRereadText]);
    expect(t.button(CREATE)?.disabled).toBe(false);
  });

  it.each<[number, string]>([
    [504, '<html>'],
    [502, '{"message":"x"}'],
    [500, '{"error":""}'],
    [404, 'null'],
  ])("an answer that is not the plugin's keeps its status and is not known either: %s", async (status, body) => {
    const t = await open({ plans: [ok(fx.mysqlCreate)], applies: [() => new Response(body, { status })] });
    await t.click(SHOW);
    await t.click(CREATE);
    expect(t.alert('Warning')).toEqual([`${ownLoginLostText} (HTTP ${status})`]);
    expect(t.posts().length).toBe(1);
    expect(t.gets().length).toBe(1);
    expect(t.confirmButtons()).toEqual([]);
  });

  it.each([401, 403])('a refusal in front of the plugin is not "may have been created": %s', async (status) => {
    const t = await open({ plans: [ok(fx.mysqlCreate)], applies: [() => new Response('<html>', { status })] });
    await t.click(SHOW);
    await t.click(CREATE);
    expect(t.alert('Error')).toEqual([ownLoginDeniedText(status)]);
    expect(ownLoginDeniedText(status)).toContain(`was refused (HTTP ${status})`);
    expect(ownLoginDeniedText(status)).not.toContain('may have been created');
    expect(t.posts().length).toBe(1);
  });

  it.each<[string, 'mysql' | 'postgres', OwnLoginPlan, OwnLoginResult, 'Warning' | 'Error', string]>([
    ["DBTrail's checks failed with the new login", 'mysql', fx.mysqlCreate, fx.mysqlChecksFailed, 'Error', 'checks_failed'],
    ['the database refused the new login to the capture', 'postgres', fx.pgCreate, fx.pgRolledBack, 'Error', 'rolled_back'],
  ])('a click DBTrail did not take is not success: %s', async (_, family, plan, result, severity, code) => {
    expect(result.error_code).toBe(code);
    expect(result.login).toBe('old');
    const t = await open({ status: recorded(family), plans: [ok(plan)], applies: [ok(result)] });
    await t.click(SHOW);
    await t.click(CREATE);
    expect(t.alert(severity)).toEqual([result.message]);
    expect(t.alert('Success')).toEqual([]);
    for (const c of result.checks ?? []) {
      expect(t.text()).toContain(c.name);
      if (c.detail) expect(t.text()).toContain(c.detail);
      // A fix's statements are drawn in a box of their own (#3774).
      if (c.remediation) expect(t.text()).toContain(drawn(c.remediation));
    }
    if (result.checks?.length) expect(t.text()).toContain("DBTrail's checks that failed with the new login:");
    console.log(`${code}: ${t.text()}`);
  });

  it.each<[string, Partial<OwnLoginResult>, string]>([
    ['the new login, capturing, nothing else', {}, 'success'],
    // #3773: the click did what it was asked; the warnings are listed under it.
    ['the new login with warnings', { warnings: [{ name: 'Primary keys', detail: 'shop.log has no primary key' }] }, 'success'],
    ['the new login with a failed check', { checks: [{ name: 'Primary keys', detail: 'shop.log has no primary key' }] }, 'warning'],
    ['the new login, capture not confirmed', { capturing: false, state: 'pending' }, 'warning'],
    ['the new login, capture stopped', { capturing: false, state: 'stopped' }, 'warning'],
    ['the new login with an error code', { error_code: 'not_reached_yet', capturing: false }, 'warning'],
    ['the new login, forwarding turned off', { forwarding_off: true }, 'warning'],
    // DBTrail saved the yes for its port without checking what the login may do.
    ['the new login, its port allowed with a warning', { forward_warning: 'DBTrail could not confirm that the account it captures with is limited to what the copy needs' }, 'warning'],
    ['the new login, an empty port warning', { forward_warning: '  ' }, 'success'],
    // How letting the port forward as the new login went (PostgreSQL): only a
    // yes, or no question (left out), is not a warning.
    ['the new login, its port allowed', { forward: 'on' }, 'success'],
    ['the new login, its port refused', { forward: 'refused', forward_note: 'DBTrail refused it (HTTP 403)' }, 'warning'],
    ['the new login, its port refused by an older DBTrail', { forward: 'old_dbtrail' }, 'warning'],
    ['the new login, no answer about its port', { forward: 'maybe' }, 'warning'],
    ['the old login', { login: 'old', error_code: 'checks_failed', capturing: false }, 'error'],
    ['the old login, still capturing', { login: 'old', error_code: 'rolled_back', capturing: true }, 'error'],
    ["somebody else's login", { login: 'other', capturing: true }, 'warning'],
    ['a login this tab does not know', { login: 'later', capturing: true }, 'warning'],
  ])('severity from what DBTrail answered: %s', (_, change, want) => {
    expect(ownLoginSeverity({ ...fx.mysqlApplied, ...change })).toBe(want);
  });

  // The forwarding sentences are ownForwardText's (backend/ownlogin.go),
  // after the real PostgreSQL result's message.
  it.each<[string, Partial<OwnLoginResult>, 'Success' | 'Warning']>([
    [
      'refused',
      {
        forward: 'refused',
        forward_note: 'DBTrail refused it (HTTP 403)',
        message:
          fx.pgApplied.message +
          " DBTrail refused to let its PostgreSQL port forward as dbtrail_db, which reports through the port need: DBTrail refused it (HTTP 403). Press Allow forwarding on this tab to try again.",
      },
      'Warning',
    ],
    [
      'allowed with a warning',
      {
        forward: 'on',
        forward_warning: 'the role can bypass row-level security',
        message:
          fx.pgApplied.message +
          " The plugin also let DBTrail's PostgreSQL port send to the database, as dbtrail_db, what the copy does not answer: reads only, and only of tables of the copy. DBTrail warned about that role: the role can bypass row-level security.",
      },
      'Warning',
    ],
    [
      'allowed',
      {
        forward: 'on',
        message:
          fx.pgApplied.message +
          " The plugin also let DBTrail's PostgreSQL port send to the database, as dbtrail_db, what the copy does not answer: reads only, and only of tables of the copy.",
      },
      'Success',
    ],
  ])('a PostgreSQL result whose port forwarding was %s is drawn as it went, whole', async (name, change, severity) => {
    const result: OwnLoginResult = { ...fx.pgApplied, ...change };
    const t = await open({ statuses: [fx.pgStatus, fx.pgStatusOwn], plans: [ok(fx.pgCreate)], applies: [ok(result)] });
    await t.click(SHOW);
    await t.click(CREATE);
    expect(t.alert(severity)).toEqual([result.message]);
    expect(t.alert(severity === 'Success' ? 'Warning' : 'Success')).toEqual([]);
    console.log(`own login, port ${name} (${severity}): ${result.message}`);
  });

  it('a result with warnings is a success, with the warnings listed under it (#3773)', async () => {
    const warned: OwnLoginResult = {
      ...fx.mysqlApplied,
      warnings: [{ name: 'Primary keys', detail: 'shop.log has no primary key', remediation: 'ALTER TABLE shop.log ADD PRIMARY KEY (id)' }],
    };
    const t = await open({ plans: [ok(fx.mysqlCreate)], applies: [ok(warned)] });
    await t.click(SHOW);
    await t.click(CREATE);
    expect(t.alert('Success')).toEqual([warned.message]);
    expect(t.alert('Warning')).toEqual([]);
    for (const want of ["DBTrail's checks gave these warnings with the new login:", 'Primary keys', 'shop.log has no primary key', 'ALTER TABLE shop.log ADD PRIMARY KEY (id)']) {
      expect(t.text()).toContain(want);
    }
  });

  it.each<[string, { status: number; error: string }, 'Info' | 'Warning']>([
    ['no permission to update the database', fx.notAllowed, 'Info'],
    ['an address behind a proxy', fx.proxy, 'Info'],
    ['the database does not let the plugin in', fx.cannotLogIn, 'Warning'],
  ])('when the plugin answers no plan, its reason shows once the plan is asked for, with nothing to confirm: %s', async (_, refusal, severity) => {
    const t = await open({ plans: [refuse(refusal)] });
    // Not before: the tab asked for nothing.
    expect(t.alert(severity)).toEqual([]);
    expect(t.gets()).toEqual([]);
    await t.click(SHOW);
    expect(t.alert(severity)).toEqual([ownLoginPlanErrorText(refusal.error)]);
    expect(ownLoginPlanErrorText(refusal.error)).toContain(refusal.error);
    expect(t.confirmButtons()).toEqual([]);
    // Asking again shows it again, and sends no click.
    await t.click(SHOW);
    expect(t.gets().length).toBe(2);
    expect(t.alert(severity)).toEqual([ownLoginPlanErrorText(refusal.error)]);
    expect(t.sql()).toBeNull();
    expect(t.posts()).toEqual([]);
    console.log(`no plan: ${t.text()}`);
  });

  it.each<[string, () => Response, string]>([
    ['the request fails', () => { throw new TypeError('Failed to fetch'); }, ownLoginPlanErrorText(ownLoginPlanNoAnswerText)],
    ['a 200 that is no plan', () => new Response('{"action":"create"}', { status: 200 }), "The plan was not read: the answer was not the plugin's (HTTP 200). Nothing was changed."],
    ['a 502 of something else', () => new Response('<html>', { status: 502 }), "The plan was not read: the answer was not the plugin's (HTTP 502). Nothing was changed."],
    ['a 403 of something else', () => new Response('<html>', { status: 403 }), ownLoginPlanErrorText(ownLoginDeniedText(403))],
  ])('a plan that did not arrive is said, and nothing is offered to confirm: %s', async (_, reply, want) => {
    const t = await open({ plans: [reply] });
    await t.click(SHOW);
    expect([...t.alert('Warning'), ...t.alert('Info')]).toEqual([want]);
    expect(t.sql()).toBeNull();
    expect(t.confirmButtons()).toEqual([]);
    expect(t.posts()).toEqual([]);
  });

  it('a plan that was not read is announced: its place is there before its words', async () => {
    const t = await open({ plans: [refuse(fx.cannotLogIn), ok(fx.mysqlCreate)] });
    const before = t.planNotice();
    expect(before, 'the region is on screen before there is anything to say').toBeTruthy();
    expect(before?.getAttribute('aria-live')).toBe('polite');
    expect(before?.textContent).toBe('');
    await t.click(SHOW);
    // The same element, now with the words: a change a screen reader hears.
    expect(t.planNotice()).toBe(before);
    expect(before?.textContent).toBe(ownLoginPlanErrorText(fx.cannotLogIn.error));
    // The words are in that region only, not in one that came with them.
    const notice = before?.querySelector('.MuiAlert-root');
    expect(notice?.getAttribute('role')).toBe('presentation');
    expect(t.el.querySelectorAll('.MuiAlert-root[role="status"]').length).toBe(0);
    // A plan that is read empties it.
    await t.click(SHOW);
    expect(t.planNotice()).toBe(before);
    expect(before?.textContent).toBe('');
  });

  it('a click whose result is not known stays said when the plan is asked for again', async () => {
    const t = await open({ plans: [ok(fx.mysqlCreate)], applies: [() => { throw new TypeError('Failed to fetch'); }, ok(fx.mysqlApplied)] });
    await t.click(SHOW);
    await t.click(CREATE);
    await t.click(SHOW);
    // The plugin may still be running that click: the warning stays above the plan.
    expect(t.alert('Warning')).toEqual([ownLoginLostText]);
    expect(t.sql()).toBe(fx.mysqlCreate.statements?.join('\n'));
    expect(t.posts().length).toBe(1);
    // A click that ends takes its place.
    await t.click(CREATE);
    expect(t.alert('Warning')).toEqual([]);
    expect(t.alert('Success')).toEqual([fx.mysqlApplied.message]);
  });

  it.each<[string, Reply, 'Success' | 'Error' | 'Warning', string]>([
    ['a result', ok(fx.mysqlApplied), 'Success', fx.mysqlApplied.message],
    ['a result DBTrail did not take', ok(fx.mysqlChecksFailed), 'Error', fx.mysqlChecksFailed.message],
    ['a refusal', refuse(fx.cannotLogIn), 'Error', fx.cannotLogIn.error],
    ['an answer that is not known', refuse(fx.maybeDone), 'Warning', fx.maybeDone.error],
  ])('how a click ended stays on screen until another click ends: %s', async (_, first, severity, words) => {
    const ended = { ...fx.mysqlRotated, message: 'The second click ended well.' };
    const second = held(ended);
    const t = await open({ plans: [ok(fx.mysqlCreate), ok(fx.mysqlRotate)], applies: [first, second.reply] });
    await t.click(SHOW);
    await t.click(CREATE);
    expect(t.alert(severity)).toEqual([words]);
    // Closing the plan and asking for it again does not take it away.
    if (t.button('Cancel')) await t.click('Cancel');
    expect(t.alert(severity)).toEqual([words]);
    if (t.button(SHOW)) await t.click(SHOW);
    expect(t.alert(severity)).toEqual([words]);
    expect(t.sql()).toBe(fx.mysqlRotate.statements?.join('\n'));
    // Nor does the start of another click: it is there while that one runs.
    await t.click(REPLACE);
    expect(t.button('Working on it')?.disabled).toBe(true);
    expect(t.alert(severity)).toEqual([words]);
    // The end of that click replaces it.
    await act(async () => second.release());
    await settle();
    expect(t.alert("Success")).toEqual([ended.message]);
    if (severity !== 'Success') expect(t.alert(severity)).toEqual([]);
    expect(t.text()).not.toContain(words);
    expect(t.posts().length).toBe(2);
  });

  it.each<[string, { status: number; error: string; outcome_unknown?: boolean }, 'Warning' | 'Error']>([
    ['one that says how it ended', fx.cannotLogIn, 'Error'],
    ['one that cannot say', fx.maybeDone, 'Warning'],
  ])('a refusal replaces the result of the click before it: %s', async (_, refusal, severity) => {
    const t = await open({ plans: [ok(fx.mysqlCreate), ok(fx.mysqlRotate)], applies: [ok(fx.mysqlApplied), refuse(refusal)] });
    await t.click(SHOW);
    await t.click(CREATE);
    expect(t.alert('Success')).toEqual([fx.mysqlApplied.message]);
    await t.click(SHOW);
    await t.click(REPLACE);
    expect(t.alert('Success')).toEqual([]);
    expect(t.alert(severity)).toEqual([refusal.error]);
    expect(t.text()).not.toContain(fx.mysqlApplied.message);
  });

  it.each([403, 404, 503])("a refusal to plan that is not the plugin's is a warning, not information: %s", async (status) => {
    const t = await open({ plans: [() => new Response('<html>', { status })] });
    await t.click(SHOW);
    expect(t.alert('Info')).toEqual([]);
    expect(t.alert('Warning').length).toBe(1);
  });

  it('lists of another shape do not break the tab', async () => {
    const plan = { ...fx.mysqlCreate, statements: 'CREATE USER x', notes: { a: 1 } };
    const result = { ...fx.mysqlApplied, checks: 'none', warnings: [null, 7, { name: 'Primary keys' }] };
    const t = await open({ plans: [ok(plan)], applies: [ok(result)] });
    await t.click(SHOW);
    expect(t.text()).toContain(`This would create the login ${fx.mysqlCreate.account}`);
    expect(t.sql()).toBeNull();
    await t.click(CREATE);
    expect(t.alert('Success')).toEqual([fx.mysqlApplied.message]);
    expect(t.text()).toContain('Primary keys');
  });

  it('PostgreSQL: the whole way, in the words of PostgreSQL only', async () => {
    const t = await open({ statuses: [fx.pgStatus, fx.pgStatusOwn], plans: [ok(fx.pgCreate), ok(fx.pgAlready)], applies: [ok(fx.pgApplied)] });
    let seen = t.text();
    expect(t.text()).toContain(`${AS} postgres.`);
    await t.click(SHOW);
    seen += t.text();
    expect(t.sql()).toBe(fx.pgCreate.statements?.join('\n'));
    for (const note of fx.pgCreate.notes ?? []) expect(t.text()).toContain(note);
    console.log(`postgres plan: ${t.text()}`);
    await t.click(CREATE);
    seen += t.text();
    expect(t.alert('Success')).toEqual([fx.pgApplied.message]);
    expect(t.text()).toContain(`${AS} ${fx.pgApplied.account}.`);
    await t.click(SHOW);
    seen += t.text();
    expect(t.text()).toContain(drawn(fx.pgAlready.reason));
    console.log(`postgres result: ${t.text()}`);
    // Someone looking at a PostgreSQL database never reads the other name.
    expect(seen).not.toMatch(/mysql|mariadb/i);
    expect(JSON.stringify([fx.pgCreate, fx.pgApplied, fx.pgAlready, fx.pgRolledBack])).not.toMatch(/mysql|mariadb/i);
  });

  it("this tab's own words name no kind of database", () => {
    const own = [
      ownLoginIntroText,
      ownLoginLostText,
      ownLoginRunningText,
      ownLoginReadingText,
      ownLoginRereadText,
      ownLoginDeniedText(403),
      ownLoginPlanErrorText(ownLoginPlanNoAnswerText),
      ownLoginAccountText(recorded('mysql', 'running', 'u')),
      ...['create', 'rotate', 'manual', 'already', 'refused', 'other'].map((action) =>
        ownLoginPlanText({ action, engine: '', server: 's', current_user: 'u', account: 'a', hash: 'h', reason: 'r.' })
      ),
    ].join(' ');
    expect(own).not.toMatch(/mysql|mariadb|postgres/i);
  });

  it('text with HTML in it is shown as text', async () => {
    const evil = '</pre><img src=x onerror="window.pwned=1"><script>window.pwned=1</script>&lt;b&gt;';
    const plan: OwnLoginPlan = {
      ...fx.mysqlCreate,
      account: `dbtrail_${evil}`,
      server: evil,
      current_user: evil,
      statements: [`CREATE USER ${evil};`],
      notes: [`note ${evil}`],
    };
    const result: OwnLoginResult = { ...fx.mysqlChecksFailed, message: `message ${evil}`, checks: [{ name: evil, detail: evil, remediation: evil }] };
    const t = await open({
      status: recorded('mysql', 'running', evil),
      plans: [ok(plan), refuse({ status: 502, error: `error ${evil}` })],
      applies: [ok(result)],
    });
    expect(t.text()).toContain(`${AS} ${evil}.`);
    await t.click(SHOW);
    expect(t.sql()).toBe(`CREATE USER ${evil};`);
    expect(t.text()).toContain(`note ${evil}`);
    await t.click(CREATE);
    expect(t.alert('Error')).toEqual([`message ${evil}`]);
    await t.click(SHOW);
    expect(t.text()).toContain(ownLoginPlanErrorText(`error ${evil}`));
    expect(t.el.querySelectorAll('img, script').length).toBe(0);
    expect((window as { pwned?: number }).pwned).toBeUndefined();
  });

  it('a very long SQL is all there, in one box that scrolls, and all of it is copied', async () => {
    const statements = Array.from({ length: 3000 }, (_, i) => `GRANT SELECT, SHOW VIEW ON \`db_${i}\`.* TO 'dbtrail_db'@'%';`);
    const plan: OwnLoginPlan = { ...fx.mysqlCreate, statements };
    const writeText = vi.fn(async () => undefined);
    Object.defineProperty(navigator, 'clipboard', { value: { writeText }, configurable: true });
    try {
      const t = await open({ plans: [ok(plan)] });
      await t.click(SHOW);
      const box = t.el.querySelector('pre[aria-label="SQL of the plan"]') as HTMLElement;
      expect(box.textContent).toBe(statements.join('\n'));
      expect(box.textContent?.split('\n').length).toBe(3000);
      const style = getComputedStyle(box);
      expect(style.maxHeight).toBe('400px');
      expect(style.overflow).toBe('auto');
      await t.click('Copy');
      expect(writeText).toHaveBeenCalledWith(statements.join('\n'));
      // The button that runs it stays within reach, after the box.
      expect(t.button(CREATE)).toBeTruthy();
    } finally {
      Reflect.deleteProperty(navigator, 'clipboard');
    }
  });

  it('is usable without sight: named buttons, a named plan, announced progress and results, and focus that follows', async () => {
    const click = held(fx.mysqlApplied);
    const t = await open({ plans: [ok(fx.mysqlCreate)], applies: [click.reply] });
    for (const b of t.el.querySelectorAll('button')) expect((b.textContent ?? '').trim(), b.outerHTML).not.toBe('');
    const live = t.progress();
    expect(live).toBeTruthy();
    expect(live?.textContent).toBe('');
    await t.click(SHOW);
    const plan = t.el.querySelector('[role="group"][aria-label="Plan for DBTrail\'s own login"]') as HTMLElement;
    expect(plan).toBeTruthy();
    expect(document.activeElement).toBe(plan);
    expect(plan.querySelector('ul[aria-label="What the plan does"]')?.querySelectorAll('li').length).toBe(fx.mysqlCreate.notes?.length);
    await t.click(CREATE);
    expect(t.progress()).toBe(live);
    expect(live?.textContent).toBe(ownLoginRunningText);
    await act(async () => click.release());
    await settle();
    expect(live?.textContent).toBe('');
    const result = t.el.querySelector('.MuiAlert-standardSuccess') as HTMLElement;
    expect(result.getAttribute('role')).toBe('alert');
    // Not by colour alone: the alert carries an icon and the plugin's words.
    expect(result.querySelector('svg')).toBeTruthy();
    expect(result.textContent).toBe(fx.mysqlApplied.message);
    expect(document.activeElement?.contains(result)).toBe(true);
    expect(document.activeElement).not.toBe(document.body);
  });

  it('a refusal takes the focus, not the plan read again under it', async () => {
    const t = await open({ plans: [ok(fx.mysqlCreate)], applies: [refuse(fx.busy)] });
    await t.click(SHOW);
    await t.click(CREATE);
    const refusal = t.el.querySelector('.MuiAlert-standardWarning') as HTMLElement;
    expect(refusal.textContent).toBe(fx.busy.error);
    expect(document.activeElement?.contains(refusal)).toBe(true);
  });
});

describe('the section, apart from its buttons', () => {
  // probe runs the section's state without its card, and gives its latest
  // draw.
  const probe = async (pluginFetch: (path: string, init?: RequestInit) => Promise<Response>, onClick: () => void = () => undefined) => {
    const drawn: { handle?: OwnLoginHandle } = {};
    const Probe = () => {
      drawn.handle = useOwnLogin(pluginFetch, { k8sCluster: 'main', namespace: 'ns', instance: 'db' }, true, onClick);
      return null;
    };
    host = document.createElement('div');
    document.body.appendChild(host);
    root = createRoot(host);
    await act(async () => root?.render(<Probe />));
    await settle();
    return drawn;
  };

  // The button is disabled while a click runs, so a press cannot reach
  // confirm through it. This one calls confirm as a press would that landed
  // after the plugin's refusal and before the tab drew it.
  it('a press that lands between a refusal and the next draw sends nothing', async () => {
    const posts: unknown[] = [];
    const first = held({ error: fx.planChanged.error }, fx.planChanged.status);
    let ended = false;
    const pluginFetch = async (_: string, init?: RequestInit): Promise<Response> => {
      if (init?.method !== 'POST') return json(200, fx.mysqlCreate);
      posts.push(init.body);
      return posts.length === 1 ? answer(first.reply) : json(200, fx.mysqlApplied);
    };
    const drawn = await probe(pluginFetch, () => (ended = true));
    await act(async () => drawn.handle?.show());
    await settle();
    expect(drawn.handle?.plan?.hash).toBe(fx.mysqlCreate.hash);
    await act(async () => drawn.handle?.confirm());
    await settle();
    expect(posts.length).toBe(1);
    expect(drawn.handle?.running).toBe(true);
    const before = drawn.handle;
    await act(async () => {
      first.release();
      for (let i = 0; i < 50 && !ended; i++) await new Promise((r) => setTimeout(r, 0));
      // The refusal arrived and the click is over; the tab has not drawn it.
      expect(ended).toBe(true);
      expect(drawn.handle).toBe(before);
      drawn.handle?.confirm();
      await new Promise((r) => setTimeout(r, 0));
    });
    await settle();
    expect(posts.length).toBe(1);
    expect(drawn.handle?.failure?.text).toBe(fx.planChanged.error);
  });

  it('a plan that is not on screen is not run: closed, or being read', async () => {
    const posts: unknown[] = [];
    const second = held(fx.mysqlRotate);
    let reads = 0;
    const pluginFetch = async (_: string, init?: RequestInit): Promise<Response> => {
      if (init?.method === 'POST') {
        posts.push(init.body);
        return json(200, fx.mysqlApplied);
      }
      return ++reads === 1 ? json(200, fx.mysqlCreate) : answer(second.reply);
    };
    const drawn = await probe(pluginFetch);
    await act(async () => drawn.handle?.show());
    await settle();
    // Read, then closed: the plan is still held, and is not on screen.
    await act(async () => drawn.handle?.close());
    await settle();
    expect(drawn.handle?.plan?.hash).toBe(fx.mysqlCreate.hash);
    expect(drawn.handle?.open).toBe(false);
    await act(async () => drawn.handle?.confirm());
    await settle();
    expect(posts).toEqual([]);
    // Asked for again, and not answered yet: the one from before is not run.
    await act(async () => drawn.handle?.show());
    await settle();
    expect(drawn.handle?.reading).toBe(true);
    await act(async () => drawn.handle?.confirm());
    await settle();
    expect(posts).toEqual([]);
    // Once it is on screen, it is the one that runs.
    await act(async () => second.release());
    await settle();
    await act(async () => drawn.handle?.confirm());
    await settle();
    expect(posts).toEqual([JSON.stringify({ plan: fx.mysqlRotate.hash })]);
  });

  it('after a click that went well, the plan from before it is not kept', async () => {
    const pluginFetch = async (_: string, init?: RequestInit): Promise<Response> =>
      init?.method === 'POST' ? json(200, fx.mysqlApplied) : json(200, fx.mysqlCreate);
    const drawn = await probe(pluginFetch);
    // Nothing was read to begin with.
    expect(drawn.handle?.plan).toBeUndefined();
    expect(drawn.handle?.reading).toBe(false);
    await act(async () => drawn.handle?.show());
    await settle();
    expect(drawn.handle?.plan?.current_user).toBe('root');
    await act(async () => drawn.handle?.confirm());
    await settle();
    expect(drawn.handle?.result?.message).toBe(fx.mysqlApplied.message);
    expect(drawn.handle?.plan).toBeUndefined();
    expect(drawn.handle?.open).toBe(false);
  });
});

describe('the requests', () => {
  const ref = { k8sCluster: 'main', namespace: 'ns', instance: 'db' };

  // hangs is a plugin that never answers; it says whether it was told to stop.
  const hangs = () => {
    const state = { aborted: false };
    const pluginFetch = (_: string, init?: RequestInit) =>
      new Promise<Response>(() => {
        init?.signal?.addEventListener('abort', () => (state.aborted = true));
      });
    return { state, pluginFetch };
  };

  it('a click is given up on at 120 seconds, not before the plugin can have answered it', async () => {
    vi.useFakeTimers();
    try {
      const { state, pluginFetch } = hangs();
      let ended: unknown = 'pending';
      applyOwnLogin(pluginFetch, ref, 'h').then(
        (r) => (ended = r),
        (e) => (ended = e)
      );
      // The plugin's click ends within 100 seconds, its answer within 105.
      await vi.advanceTimersByTimeAsync(105_000);
      expect(ended).toBe('pending');
      expect(state.aborted).toBe(false);
      expect(OWN_LOGIN_APPLY_TIMEOUT_MS).toBe(120_000);
      await vi.advanceTimersByTimeAsync(14_999);
      expect(ended).toBe('pending');
      expect(state.aborted).toBe(false);
      await vi.advanceTimersByTimeAsync(1);
      expect(ended).toBeInstanceOf(OwnLoginError);
      expect((ended as OwnLoginError).message).toBe(ownLoginLostText);
      expect((ended as OwnLoginError).lost).toBe(true);
      expect((ended as OwnLoginError).uncertain).toBe(true);
      expect(state.aborted).toBe(true);
    } finally {
      vi.useRealTimers();
    }
  });

  it('an answer that comes just before that is taken', async () => {
    vi.useFakeTimers();
    try {
      const pluginFetch = () =>
        new Promise<Response>((resolve) => setTimeout(() => resolve(json(200, fx.mysqlApplied)), 104_000));
      const got = applyOwnLogin(pluginFetch, ref, 'h');
      await vi.advanceTimersByTimeAsync(104_000);
      expect(await got).toEqual(fx.mysqlApplied);
    } finally {
      vi.useRealTimers();
    }
  });

  it('the read of a plan is given up on at 40 seconds: nothing was changed, and nothing is said to be unknown', async () => {
    vi.useFakeTimers();
    try {
      const { state, pluginFetch } = hangs();
      let ended: unknown = 'pending';
      getOwnLoginPlan(pluginFetch, ref).then(
        (r) => (ended = r),
        (e) => (ended = e)
      );
      expect(OWN_LOGIN_PLAN_TIMEOUT_MS).toBe(40_000);
      // The plugin reads a plan within 20 seconds.
      await vi.advanceTimersByTimeAsync(39_999);
      expect(ended).toBe('pending');
      expect(state.aborted).toBe(false);
      await vi.advanceTimersByTimeAsync(1);
      expect(ended).toBeInstanceOf(OwnLoginError);
      expect((ended as OwnLoginError).message).toBe(ownLoginPlanNoAnswerText);
      expect((ended as OwnLoginError).uncertain).toBe(false);
      expect(state.aborted).toBe(true);
    } finally {
      vi.useRealTimers();
    }
  });

  it('a plan that comes just before that is taken, and its timer is put away', async () => {
    vi.useFakeTimers();
    try {
      const pluginFetch = () =>
        new Promise<Response>((resolve) => setTimeout(() => resolve(json(200, fx.mysqlCreate)), 39_000));
      const got = getOwnLoginPlan(pluginFetch, ref);
      await vi.advanceTimersByTimeAsync(39_000);
      expect(await got).toEqual(fx.mysqlCreate);
      expect(vi.getTimerCount()).toBe(0);
    } finally {
      vi.useRealTimers();
    }
  });

  it('in the tab, a plan that never comes ends in words after 40 seconds, with the button back', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    try {
      const { pluginFetch } = hangs();
      const t = await open({ plans: [() => pluginFetch('')] });
      await t.click(SHOW);
      expect(t.button('Reading the plan')?.disabled).toBe(true);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(39_000);
      });
      expect(t.button('Reading the plan')?.disabled).toBe(true);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(1_000);
      });
      await settle();
      expect(t.alert('Warning')).toEqual([ownLoginPlanErrorText(ownLoginPlanNoAnswerText)]);
      expect(t.button(SHOW)?.disabled).toBe(false);
      expect(t.confirmButtons()).toEqual([]);
    } finally {
      vi.useRealTimers();
    }
  });

  it('the click sends the hash as the plugin reads it, and the plan read sends no body', async () => {
    const calls: { path: string; init?: RequestInit }[] = [];
    const pluginFetch = async (p: string, init?: RequestInit) => {
      calls.push({ path: p, init });
      return init?.method === 'POST' ? json(200, fx.mysqlApplied) : json(200, fx.mysqlCreate);
    };
    await getOwnLoginPlan(pluginFetch, { k8sCluster: 'a b', namespace: 'n&s', instance: 'd/b' });
    await applyOwnLogin(pluginFetch, { k8sCluster: 'a b', namespace: 'n&s', instance: 'd/b' }, 'abc');
    expect(calls[0].path).toBe('/api/own-login?k8sCluster=a+b&namespace=n%26s&instance=d%2Fb');
    expect(calls[0].init?.method).toBeUndefined();
    expect(calls[0].init?.body).toBeUndefined();
    expect(calls[1].path).toBe(calls[0].path);
    expect(calls[1].init?.method).toBe('POST');
    expect(calls[1].init?.body).toBe('{"plan":"abc"}');
    expect((calls[1].init?.headers as Record<string, string>)['Content-Type']).toBe('application/json');
  });

  it('the mark of an answer that is not known is read from its field', async () => {
    const answers = (body: unknown) => () => Promise.resolve(json(502, body));
    const failed = async (body: unknown) => applyOwnLogin(answers(body), ref, 'h').then(() => undefined, (e: OwnLoginError) => e);
    const marked = await failed({ error: fx.maybeDone.error, outcome_unknown: true });
    expect([marked?.message, marked?.unknown, marked?.lost, marked?.uncertain, marked?.own]).toEqual([fx.maybeDone.error, true, false, true, true]);
    const plain = await failed({ error: fx.maybeDone.error });
    expect([plain?.unknown, plain?.uncertain]).toEqual([false, false]);
    // A plan is no click: the mark means nothing on it.
    const plan = await getOwnLoginPlan(answers({ error: 'no', outcome_unknown: true }), ref).then(() => undefined, (e: OwnLoginError) => e);
    expect([plan?.message, plan?.uncertain]).toEqual(['no', false]);
  });
});

describe('a status that could not be read again', () => {
  const OLD = 'The state could not be read again, so what is below may be old';

  it('the account line is not shown from an older status, and comes back with the next one that is read', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    try {
      const t = await open({ statuses: [recorded(), 'fail', recorded('mysql', 'running', 'dbtrail_db')] });
      expect(t.text()).toContain(`${AS} root.`);
      expect(t.text()).not.toContain(OLD);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(30_000);
      });
      await settle();
      // The rest of the tab keeps the older status, with its warning. The
      // account is not said from it.
      expect(t.text()).toContain(OLD);
      expect(t.text()).toContain("DBTrail's own login");
      expect(t.button(SHOW)).toBeTruthy();
      expect(t.text()).not.toContain(AS);
      await act(async () => {
        await vi.advanceTimersByTimeAsync(30_000);
      });
      await settle();
      expect(t.text()).not.toContain(OLD);
      expect(t.text()).toContain(`${AS} dbtrail_db.`);
      expect(t.text()).not.toContain(`${AS} root.`);
      expect(t.calls.filter((c) => c.path.startsWith('/api/status')).length).toBe(3);
    } finally {
      vi.useRealTimers();
    }
  });

  it('the text of the line: nothing when the status is stale, whatever it says', () => {
    expect(ownLoginAccountText(recorded())).toBe(`${AS} root.`);
    expect(ownLoginAccountText(recorded(), false)).toBe(`${AS} root.`);
    expect(ownLoginAccountText(recorded(), true)).toBe('');
    expect(ownLoginAccountText(undefined, true)).toBe('');
  });
});

describe('which click the kept answer is about', () => {
  const PREFIX = 'Result of the click at ';
  // Two times with different minutes, in the browser's own time zone.
  const pressed = new Date(2026, 11, 22, 14, 5, 40).getTime();
  const answered = new Date(2026, 11, 22, 14, 7, 10).getTime();

  it('the time is the local hour and minute, with nothing else', () => {
    const text = clickTimeText(pressed);
    expect(text.startsWith(PREFIX)).toBe(true);
    const time = text.slice(PREFIX.length);
    expect(time).toBe(new Date(pressed).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' }));
    expect(time).toMatch(/^(02|14)[:.]05/);
    expect(time).not.toContain('40');
    expect(clickTimeText(answered)).not.toBe(text);
    console.log(`click time: ${text}`);
  });

  it('nothing says a time, and nothing is there to dismiss, before a click ends', async () => {
    const pending = held(fx.mysqlApplied);
    const t = await open({ plans: [ok(fx.mysqlCreate)], applies: [pending.reply] });
    expect(t.text()).not.toContain(PREFIX);
    expect(t.button(ownLoginDismissLabel)).toBeUndefined();
    await t.click(SHOW);
    await t.click(CREATE);
    expect(t.text()).not.toContain(PREFIX);
    expect(t.button(ownLoginDismissLabel)).toBeUndefined();
    await act(async () => pending.release());
    await settle();
    expect(t.text()).toContain(PREFIX);
    expect(t.button(ownLoginDismissLabel)).toBeTruthy();
  });

  it.each([
    ['an answer that is not known', () => refuse(fx.maybeDone), 'Warning', fx.maybeDone.error],
    ['an answer that did not arrive', () => (): Response => { throw new Error('the network broke'); }, 'Warning', ownLoginLostText],
    ['a refusal', () => refuse(fx.busy), 'Warning', fx.busy.error],
    ['a result', () => ok(fx.mysqlApplied), 'Success', fx.mysqlApplied.message],
  ] as const)('%s says when its click was pressed, not when it ended', async (_name, reply, severity, words) => {
    vi.spyOn(console, 'error').mockImplementation(() => undefined);
    const now = vi.spyOn(Date, 'now');
    const answerIt = reply();
    const t = await open({
      plans: [ok(fx.mysqlCreate)],
      applies: [
        async () => {
          now.mockReturnValue(answered);
          return answer(answerIt);
        },
      ],
    });
    await t.click(SHOW);
    now.mockReturnValue(pressed);
    await t.click(CREATE);
    expect(t.alert(severity)).toEqual([words]);
    expect(t.text()).toContain(clickTimeText(pressed));
    expect(t.text()).not.toContain(clickTimeText(answered));
    expect(t.text().split(PREFIX).length).toBe(2);
  });

  it('the answer that is not known stays, with its time, while the status moves on and a plan is read: only the person puts it away', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true });
    try {
      vi.spyOn(Date, 'now').mockReturnValue(pressed);
      const t = await open({
        statuses: [fx.mysqlStatus, fx.mysqlStatus, fx.mysqlStatusOwn],
        plans: [ok(fx.mysqlCreate), ok(fx.mysqlAlready)],
        applies: [refuse(fx.maybeDone)],
      });
      await t.click(SHOW);
      await t.click(CREATE);
      expect(t.alert('Warning')).toEqual([fx.maybeDone.error]);
      // The status moves on to the new account, and the plan now says it is
      // already done: the kept answer is still there, and says of when it is.
      await act(async () => {
        await vi.advanceTimersByTimeAsync(60_000);
      });
      await settle();
      expect(t.text()).toContain(`${AS} ${fx.mysqlApplied.account}.`);
      await t.click(SHOW);
      expect(t.text()).toContain(drawn(ownLoginPlanText(fx.mysqlAlready)));
      expect(t.confirmButtons()).toEqual([]);
      expect(t.alert('Warning')).toEqual([fx.maybeDone.error]);
      expect(t.text()).toContain(clickTimeText(pressed));

      const before = t.calls.length;
      await t.click(ownLoginDismissLabel);
      expect(t.alert('Warning')).toEqual([]);
      expect(t.text()).not.toContain(PREFIX);
      expect(t.button(ownLoginDismissLabel)).toBeUndefined();
      // Putting it away asks the plugin nothing and leaves the rest as it was.
      expect(t.calls.length).toBe(before);
      expect(t.text()).toContain(drawn(ownLoginPlanText(fx.mysqlAlready)));
      expect(t.text()).toContain(`${AS} ${fx.mysqlApplied.account}.`);
      expect(t.posts().length).toBe(1);
    } finally {
      vi.useRealTimers();
    }
  });

  it('a result is put away the same way', async () => {
    const t = await open({ plans: [ok(fx.mysqlCreate)], applies: [ok(fx.mysqlApplied)] });
    await t.click(SHOW);
    await t.click(CREATE);
    expect(t.alert('Success')).toEqual([fx.mysqlApplied.message]);
    await t.click(ownLoginDismissLabel);
    expect(t.alert('Success')).toEqual([]);
    expect(t.text()).not.toContain(PREFIX);
    expect(t.button(ownLoginDismissLabel)).toBeUndefined();
    expect(t.button(SHOW)).toBeTruthy();
  });
});

describe('why a request got no answer', () => {
  const ref = { k8sCluster: 'main', namespace: 'ns', instance: 'db' };

  it('goes to the console with its cause, and the words on screen stay the same', async () => {
    const logged = vi.spyOn(console, 'error').mockImplementation(() => undefined);
    const cause = new TypeError('Failed to fetch');
    const broken = async (): Promise<Response> => {
      throw cause;
    };
    const plan = await getOwnLoginPlan(broken, ref).then(() => undefined, (e: OwnLoginError) => e);
    expect(plan?.message).toBe(ownLoginPlanNoAnswerText);
    expect(logged.mock.calls).toEqual([["DBTrail's own login: the request for the plan got no answer.", cause]]);
    logged.mockClear();
    const click = await applyOwnLogin(broken, ref, 'the-hash-of-the-plan').then(() => undefined, (e: OwnLoginError) => e);
    expect([click?.message, click?.lost]).toEqual([ownLoginLostText, true]);
    expect(logged.mock.calls).toEqual([["DBTrail's own login: the click got no answer.", cause]]);
    // Neither line carries what was sent.
    expect(JSON.stringify(logged.mock.calls)).not.toContain('the-hash-of-the-plan');
  });

  it('an answer of the plugin, refusal or not, logs nothing', async () => {
    const logged = vi.spyOn(console, 'error').mockImplementation(() => undefined);
    const answers = (status: number, body: unknown) => async () => json(status, body);
    await getOwnLoginPlan(answers(200, fx.mysqlCreate), ref);
    await getOwnLoginPlan(answers(409, { error: 'no' }), ref).catch(() => undefined);
    await applyOwnLogin(answers(200, fx.mysqlApplied), ref, 'h');
    await applyOwnLogin(answers(502, { error: 'no', outcome_unknown: true }), ref, 'h').catch(() => undefined);
    expect(logged).not.toHaveBeenCalled();
  });

  it('on screen: the same words as before', async () => {
    vi.spyOn(console, 'error').mockImplementation(() => undefined);
    const t = await open({
      plans: [
        () => {
          throw new Error('the network broke');
        },
      ],
    });
    await t.click(SHOW);
    expect(t.planNotice()?.textContent).toBe(ownLoginPlanErrorText(ownLoginPlanNoAnswerText));
    expect(t.text()).not.toContain('the network broke');
  });
});
