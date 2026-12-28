import { act } from 'react';
import { createRoot, Root } from 'react-dom/client';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { copyText } from './api';
import type { CopyState, StatusResponse } from './api';
import { DBTrailCard, DBTrailTab } from './dbtrail-tab';
// The same file the backend's TestStatusCopyStates checks its answers
// against: each case's copy block, whether the connection line comes with
// it, and every paragraph the row shows for it.
import fixtures from './testdata/copy-states.json';

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

interface CopyCase {
  copy: CopyState;
  port_line: boolean;
  text: string[];
  // A cause DBTrail sends only for MySQL and MariaDB.
  mysql_only?: boolean;
  // A PostgreSQL server whose port DBTrail refuses.
  port_refused?: boolean;
}
const cases = fixtures.cases as unknown as Record<string, CopyCase>;
const fx = (name: string): CopyState => {
  const c = cases[name];
  if (!c) throw new Error(`no fixture ${name}`);
  return c.copy;
};

let root: Root | null = null;
let host: HTMLElement | null = null;

afterEach(async () => {
  await act(async () => root?.unmount());
  host?.remove();
  root = null;
  host = null;
  vi.useRealTimers();
});

const mysqlLine = 'kubectl -n dbtrail run client --rm -it --image=mysql:8.4.9 -- mysql -h dbtrail-mysql -P 3309 -u shop -p';
const pgLine =
  "kubectl -n dbtrail run psql --rm -it --image=postgres:17 -- psql 'host=dbtrail-postgres port=5433 dbname=shop user=dbtrail_connect sslmode=require'";

const card = (family: 'mysql' | 'postgres', copy: CopyState | undefined, portLine: string | undefined): StatusResponse => ({
  provider: family === 'postgres' ? 'provider-percona-postgresql' : 'percona-xtradb-cluster',
  family,
  supported: true,
  capture: { checked: true, ready: true, checks: [] },
  dbtrail: {
    configured: true,
    registered: true,
    server: { id: '1', name: 'shop', state: 'running' },
    copy,
    port_line: portLine,
  },
});

const show = async (status: StatusResponse): Promise<HTMLElement> => {
  host = document.createElement('div');
  document.body.appendChild(host);
  root = createRoot(host);
  await act(async () => root?.render(<DBTrailCard status={status} />));
  return host;
};

const unmount = async () => {
  await act(async () => root?.unmount());
  host?.remove();
  root = null;
  host = null;
};

const paragraphs = (el: HTMLElement): string[] =>
  Array.from(el.querySelectorAll('[data-testid="reports-text"]')).map((p) => p.textContent ?? '');

describe('Reports row', () => {
  it('shows every paragraph of every case whole, beside the line the backend sends', async () => {
    expect(Object.keys(cases).length).toBeGreaterThan(30);
    for (const family of ['mysql', 'postgres'] as const) {
      for (const [name, c] of Object.entries(cases)) {
        if (c.port_refused && family === 'mysql') continue;
        // The backend's rule, as TestStatusCopyStates checks it on its own
        // answers: the tab only shows what it is sent.
        const line = c.port_line ? (family === 'postgres' ? pgLine : mysqlLine) : undefined;
        const status = card(family, c.copy, line);
        if (c.port_refused) status.dbtrail.port_refused = 'the PostgreSQL port does not serve server "shop"';
        const el = await show(status);
        const got = paragraphs(el);
        console.log(`reports row (${family}, ${name}): ${got.join(' | ')}`);
        // The fixture holds the row's words; the backend's command is drawn
        // after the paragraph that leads to it ("run:"), whole, in a box of
        // its own with a Copy button, taken from copy.command as sent.
        expect(copyText(c.copy, !!c.port_refused), name).toEqual(c.text);
        const withCommand = c.text.map((p) => (p.endsWith(' run:') ? `${p}${c.copy.command}Copy` : p));
        expect(got, name).toEqual(withCommand);
        const boxes = [...el.querySelectorAll('[data-testid="reports-row"] pre[aria-label="Command to run"]')].map((b) => b.textContent);
        expect(boxes, name).toEqual(c.copy.command && !c.copy.reads_off ? [c.copy.command] : []);
        // The box sits in the paragraph that leads to it.
        for (const b of el.querySelectorAll('pre[aria-label="Command to run"]')) {
          expect(b.closest('[data-testid="reports-text"]')?.textContent?.split(c.copy.command ?? '')[0].endsWith(' run:'), name).toBe(true);
        }
        const whole = el.textContent ?? '';
        if (line) expect(whole, name).toContain(line);
        else expect(whole, name).not.toContain("Reports read the copy through DBTrail's port.");
        await unmount();
      }
    }
  });

  it('never says MySQL on a PostgreSQL database, except for the causes DBTrail sends only for MySQL', () => {
    for (const [name, c] of Object.entries(cases)) {
      if (c.mysql_only) continue;
      for (const p of c.text) {
        expect(p, name).not.toContain('MySQL');
        expect(p, name).not.toContain('mydumper');
      }
    }
  });

  it('chips', async () => {
    const labels: [CopyState, string][] = [
      [fx('a read succeeded'), 'Ready'],
      [fx('reading, first read'), 'Reading the database'],
      [fx('reading again over an earlier copy'), 'Reading the database'],
      [fx('no copy'), 'Not prepared'],
      [fx('failed, any cause'), 'Failed'],
      [fx('404 on both'), 'Not known'],
      [{ state: 'resting' }, 'Not known'],
    ];
    for (const [copy, want] of labels) {
      const el = await show(card('postgres', copy, undefined));
      const chips = Array.from(el.querySelectorAll('[data-testid="reports-row"] .MuiChip-label')).map((c) => c.textContent);
      expect(chips, copy.state).toEqual([want]);
      await unmount();
    }
  });

  it('a state this tab does not know reads as not known', () => {
    expect(copyText({ state: 'resting' })).toEqual(['The plugin could not tell whether reports are ready.']);
  });

  it('with no command from the backend, says the command in words and why', () => {
    expect(copyText({ state: 'none' })).toEqual([
      "Reports need a first full read of this database into DBTrail's copy. It reads every table DBTrail records once, and loads the database while it runs.",
      "In this version the tab does not start it. To start it, run dbtrail snapshot run with this server's name in the DBTrail pod. The server's name, DBTrail's namespace or its release holds a character the tab does not put in a command.",
    ]);
    expect(copyText({ state: 'failed' })).toEqual([
      "DBTrail's last full read of this database failed. To try again, run dbtrail snapshot run with this server's name in the DBTrail pod. The server's name, DBTrail's namespace or its release holds a character the tab does not put in a command.",
      'If reports worked before this read, they still read the earlier copy.',
    ]);
  });

  it('PostgreSQL port refused: no promise of a line, and the reason', async () => {
    expect(copyText(fx('reading, no progress yet'), true)).toEqual([
      'DBTrail is reading the whole database into the copy that reports read.',
    ]);
    const status = card('postgres', fx('a read succeeded'), undefined);
    status.dbtrail.port_refused = 'the PostgreSQL port does not serve server "shop"';
    const el = await show(status);
    expect(el.textContent).toContain('Reports cannot read the copy through DBTrail\'s port yet: the PostgreSQL port does not serve server "shop"');
    expect(el.textContent).not.toContain('port=5433');
    await unmount();
    const reading = card('postgres', fx('reading, no progress yet'), undefined);
    reading.dbtrail.port_refused = 'the PostgreSQL port does not serve server "shop"';
    expect(paragraphs(await show(reading))).toEqual(['DBTrail is reading the whole database into the copy that reports read.']);
  });

  it('a backend that sends no copy: no row, and the line as before', async () => {
    const el = await show(card('mysql', undefined, mysqlLine));
    expect(el.querySelector('[data-testid="reports-row"]')).toBeNull();
    expect(el.textContent).toContain(mysqlLine);
  });
});

describe('refetch', () => {
  // Each read of the status also checks the database's settings, so the tab
  // does not read it faster while a full read loads that database.
  it('the tab reads the status every 30 s, also while DBTrail reads the database', async () => {
    vi.useFakeTimers();
    let asked = 0;
    const pluginFetch = async (path: string): Promise<Response> => {
      if (path.startsWith('/api/status')) asked++;
      return new Response(JSON.stringify(card('mysql', fx('reading, first read'), undefined)), {
        status: 200,
        headers: { 'Content-Type': 'application/json' },
      });
    };
    host = document.createElement('div');
    document.body.appendChild(host);
    root = createRoot(host);
    const client = new QueryClient();
    const advance = async (ms: number) => {
      await act(async () => {
        await vi.advanceTimersByTimeAsync(ms);
      });
    };
    await act(async () =>
      root?.render(
        <QueryClientProvider client={client}>
          <DBTrailTab pluginFetch={pluginFetch} k8sCluster="main" namespace="ns" instanceName="db" />
        </QueryClientProvider>
      )
    );
    await advance(100);
    expect(asked).toBe(1);
    expect(host.textContent).toContain('Reading the database');
    await advance(20_000);
    expect(asked).toBe(1);
    await advance(10_500);
    expect(asked).toBe(2);
  });
});
