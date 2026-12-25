import { act } from 'react';
import { createRoot, Root } from 'react-dom/client';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { copyText, statusRefetchInterval } from './api';
import type { CopyState, StatusResponse } from './api';
import { DBTrailCard, DBTrailTab } from './dbtrail-tab';

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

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

// The copies the backend sends, as its Go tests print them (copy_test.go).
const copies: Record<string, CopyState> = {
  ready: { state: 'ready' },
  reading: {
    state: 'reading',
    line: 'reading the tables: 52.0 GiB of about 180.0 GiB read (about 1.2 GiB/min), about 1 hour 45 minutes left for this part; the copy is written from them next',
  },
  readingNoLine: { state: 'reading' },
  none: { state: 'none', command: 'dbtrail snapshot run shop' },
  failed: { state: 'failed', reason: 'To see why, run dbtrail snapshot status shop in the DBTrail pod.', command: 'dbtrail snapshot run shop' },
  failedPermission: {
    state: 'failed',
    reason:
      "The account DBTrail reads the database with lacks a permission the full read needs. Run this on the database: GRANT RELOAD, BACKUP_ADMIN ON *.* TO 'dbtrail'@'%';",
    command: 'dbtrail snapshot run shop',
  },
  unknown: { state: 'unknown', reason: 'DBTrail did not answer whether a copy exists.' },
  unknown404: { state: 'unknown', reason: 'This DBTrail does not answer whether a copy exists (HTTP 404): it may be older than this plugin.' },
  newer: { state: 'resting' },
};

// The backend's rule: the line comes with ready and unknown (a state this
// tab does not know is one), and with a failed scheduled read, tested apart.
const lineWith = (c: CopyState) => c.state === 'ready' || c.state === 'unknown' || c.state === 'resting';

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

describe('Reports row', () => {
  it('says every state in plain words, with the line only where the backend sends it', async () => {
    for (const family of ['mysql', 'postgres'] as const) {
      for (const [name, c] of Object.entries(copies)) {
        const line = lineWith(c) ? (family === 'postgres' ? pgLine : mysqlLine) : undefined;
        const el = await show(card(family, c, line));
        const row = el.querySelector('[data-testid="reports-row"]');
        expect(row, name).not.toBeNull();
        const text = row?.textContent ?? '';
        console.log(`reports row (${family}, ${name}): ${text}`);
        // Someone looking at a PostgreSQL database is not told about MySQL.
        if (family === 'postgres') expect(text, name).not.toContain('MySQL');
        expect(text, name).not.toContain('undefined');
        const whole = el.textContent ?? '';
        if (line) {
          expect(whole, name).toContain(line);
          expect(whole, name).toContain("Reports read the copy through DBTrail's port");
        } else {
          expect(whole, name).not.toContain('-P 3309');
          expect(whole, name).not.toContain('port=5433');
          expect(whole, name).not.toContain("through DBTrail's port");
        }
        await unmount();
      }
    }
  });

  it('chips', async () => {
    const labels: Record<string, string> = {
      ready: 'Ready',
      reading: 'Reading the database',
      none: 'Not prepared',
      failed: 'Failed',
      unknown: 'Not known',
      newer: 'Not known',
    };
    for (const [name, want] of Object.entries(labels)) {
      const el = await show(card('postgres', copies[name], undefined));
      const chips = Array.from(el.querySelectorAll('[data-testid="reports-row"] .MuiChip-label')).map((c) => c.textContent);
      expect(chips, name).toEqual([want]);
      await unmount();
    }
  });

  it('none: the first full read, its cost and the command', () => {
    expect(copyText(copies.none, false)).toEqual([
      "Reports need a first full read of this database into DBTrail's copy. It reads every table DBTrail records once, and loads the database while it runs.",
      'In this version the tab does not start it. Run dbtrail snapshot run shop in the DBTrail pod.',
    ]);
  });

  it('reading: the progress line when DBTrail sends one, nothing in its place when not', () => {
    expect(copyText(copies.reading, false)[1]).toBe(`Progress: ${copies.reading.line}`);
    expect(copyText(copies.readingNoLine, false)).toHaveLength(1);
  });

  it('failed: the reason and the command; an earlier copy only when the line is shown', () => {
    expect(copyText(copies.failed, false)).toEqual([
      "DBTrail's last full read of this database failed. To see why, run dbtrail snapshot status shop in the DBTrail pod. To try again, run dbtrail snapshot run shop in the DBTrail pod.",
    ]);
    expect(copyText(copies.failed, true)[1]).toBe('Reports still read the copy from an earlier read.');
  });

  it('a backend that sends no copy: no row, and the line as before', async () => {
    const el = await show(card('mysql', undefined, mysqlLine));
    expect(el.querySelector('[data-testid="reports-row"]')).toBeNull();
    expect(el.textContent).toContain(mysqlLine);
  });

  it('PostgreSQL port refused: the reason, no line, beside a ready copy', async () => {
    const status = card('postgres', copies.ready, undefined);
    status.dbtrail.port_refused = 'the PostgreSQL port does not serve server "shop"';
    const el = await show(status);
    expect(el.textContent).toContain('Reports cannot read the copy through DBTrail\'s port yet: the PostgreSQL port does not serve server "shop"');
    expect(el.textContent).not.toContain('port=5433');
  });
});

describe('statusRefetchInterval', () => {
  const q = (copy?: CopyState) => ({ state: { data: copy === undefined ? undefined : card('mysql', copy, undefined) } });
  it('10 s while reading, 30 s otherwise', () => {
    expect(statusRefetchInterval(q(copies.reading))).toBe(10_000);
    for (const name of ['ready', 'none', 'failed', 'unknown', 'newer']) {
      expect(statusRefetchInterval(q(copies[name])), name).toBe(30_000);
    }
    expect(statusRefetchInterval(q())).toBe(30_000);
    expect(statusRefetchInterval({ state: { data: { ...card('mysql', undefined, undefined) } } })).toBe(30_000);
  });

  it('the tab asks again after 10 s while reading, and waits 30 s once ready', async () => {
    vi.useFakeTimers();
    let asked = 0;
    let copy: CopyState = copies.reading;
    const pluginFetch = async (path: string): Promise<Response> => {
      if (path.startsWith('/api/status')) asked++;
      return new Response(JSON.stringify(card('mysql', copy, undefined)), { status: 200, headers: { 'Content-Type': 'application/json' } });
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
    await advance(10_000);
    expect(asked).toBe(2);
    copy = copies.ready;
    await advance(10_000);
    expect(asked).toBe(3);
    expect(host.textContent).toContain('Reports are ready');
    // Ready now: the next read is 30 s after the last one.
    await advance(15_000);
    expect(asked).toBe(3);
    await advance(15_500);
    expect(asked).toBe(4);
  });
});
