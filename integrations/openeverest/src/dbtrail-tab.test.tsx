import { act } from 'react';
import { createRoot, Root } from 'react-dom/client';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { afterEach, describe, expect, it } from 'vitest';
import type { HistoryState, StatusResponse } from './api';
import { CaptureCard, DBTrailCard, DBTrailTab, PortLine } from './dbtrail-tab';
import hints from './testdata/tab-hints.json';

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

let root: Root | null = null;
let host: HTMLElement | null = null;

const show = async (dbtrail: StatusResponse['dbtrail']): Promise<string> => {
  const status: StatusResponse = {
    provider: 'provider-percona-postgresql',
    family: 'postgres',
    supported: true,
    capture: { checked: true, ready: true, checks: [] },
    dbtrail,
  };
  host = document.createElement('div');
  document.body.appendChild(host);
  root = createRoot(host);
  await act(async () => root?.render(<DBTrailCard status={status} />));
  return host.textContent ?? '';
};

afterEach(async () => {
  await act(async () => root?.unmount());
  host?.remove();
  root = null;
  host = null;
});

const showCapture = async (capture: StatusResponse['capture']): Promise<HTMLElement> => {
  const status: StatusResponse = {
    provider: 'percona-xtradb-cluster',
    family: 'mysql',
    supported: true,
    capture,
    dbtrail: { configured: false, registered: false },
  };
  host = document.createElement('div');
  document.body.appendChild(host);
  root = createRoot(host);
  await act(async () => root?.render(<CaptureCard status={status} />));
  return host;
};

describe('CaptureCard, settings not checked', () => {
  it('leads with the plain sentence and folds the TLS error away', async () => {
    const el = await showCapture({
      checked: false,
      ready: false,
      checks: [],
      reason: "the plugin could not confirm this database's identity: the CA certificate it publishes does not verify the certificate its server presents.",
      detail: 'tls: failed to verify certificate: x509: certificate signed by unknown authority',
    });
    const text = el.textContent ?? '';
    expect(text.indexOf('could not confirm')).toBeGreaterThan(-1);
    expect(text.indexOf('could not confirm')).toBeLessThan(text.indexOf('x509'));
    const details = el.querySelector('details');
    expect(details).not.toBeNull();
    expect(details?.open).toBe(false);
    expect(details?.querySelector('summary')?.textContent).toBe('Technical detail');
    expect(details?.textContent).toContain('x509: certificate signed by unknown authority');
    console.log(`tab text: ${text}`);
  });

  it('shows no detail box when there is none', async () => {
    const el = await showCapture({
      checked: false,
      ready: false,
      checks: [],
      reason: 'the database did not answer within 5s, so its settings were not read',
    });
    expect(el.querySelector('details')).toBeNull();
    expect(el.textContent).not.toContain('Technical detail');
  });
});

describe('DBTrailCard, the monitoring token refused', () => {
  it('shows the advice the backend sends', async () => {
    const error =
      "DBTrail's web interface refused the plugin's monitoring token (HTTP 401). Either the token in the plugin's Secret (dbtrail.tokenSecret) is not DBTrail's, or this DBTrail does not support the monitoring token yet";
    const text = await show({ configured: true, family: 'postgres', registered: false, error });
    expect(text).toContain(error);
  });
});

describe('DBTrailCard, a database not recorded', () => {
  it('behind a pgBouncer pooler, names the primary DBTrail records from', async () => {
    const text = await show({
      configured: true,
      family: 'postgres',
      registered: false,
      address: 'shop-pg-pgbouncer.ns.svc:5432',
      primary_address: 'shop-pg-primary.ns.svc:5432',
    });
    expect(text).toContain("this database's primary, shop-pg-primary.ns.svc:5432");
    expect(text).toContain('not from the pgBouncer pooler');
    expect(text).toContain('shop-pg-pgbouncer.ns.svc:5432');
  });

  it('without a pooler, names only the published address', async () => {
    const text = await show({
      configured: true,
      family: 'postgres',
      registered: false,
      address: 'shop-pg-primary.ns.svc:5432',
    });
    expect(text).toContain('No DBTrail server records the address shop-pg-primary.ns.svc:5432');
    expect(text).not.toContain('pgBouncer');
  });
});

describe('DBTrailCard, recorded', () => {
  it('ambiguous: names the candidates and shows no state', async () => {
    // A server and a port line are sent too, so "no state shown" is tested,
    // not just absent from the input.
    const text = await show({
      configured: true,
      registered: true,
      ambiguous: true,
      candidates: ['shop', 'shop-2'],
      server: { id: '1', name: 'shop', state: 'running' },
      port_line: 'mysql -h dbtrail-mysql -P 3309 -u shop -p',
    });
    expect(text).toContain('More than one DBTrail server may record this database (shop, shop-2)');
    expect(text).not.toContain('Recorded as');
    expect(text).not.toContain('Capturing');
    expect(text).not.toContain('-P 3309');
  });

  it('recorded and running: the state and the port line', async () => {
    const text = await show({
      configured: true,
      registered: true,
      server: { id: '1', name: 'shop', state: 'running', since: '2026-12-16T10:00:00Z' },
      port_line: 'kubectl -n dbtrail run client --rm -it --image=mysql:8.4.9 -- mysql -h dbtrail-mysql -P 3309 -u shop -p',
    });
    expect(text).toContain('Recorded as shop');
    expect(text).toContain('Capturing');
    expect(text).toContain('-P 3309 -u shop -p');
    expect(text).not.toContain('could not be read');
  });

  it('recorded but its state unreadable: says so, with the error', async () => {
    const text = await show({
      configured: true,
      registered: true,
      server: { id: '1', name: 'shop', state: 'unknown' },
      error: "DBTrail's web interface answered 500 to GET /api/servers/1/monitor",
    });
    expect(text).toContain('Recorded as shop');
    expect(text).toContain("Its capture state could not be read: DBTrail's web interface answered 500");
    expect(text).not.toContain('Capturing');
  });

  it('failed and not retrying: needs a manual start', async () => {
    const text = await show({
      configured: true,
      registered: true,
      server: { id: '1', name: 'shop', state: 'failed', retrying: false, last_error: 'access denied' },
    });
    expect(text).toContain('Stopped after a failure: it needs a manual start in DBTrail');
  });

  it('another cluster: names both and the setting', async () => {
    const text = await show({ configured: true, registered: false, other_cluster: true, instance_cluster: 'east', dbtrail_cluster: 'main' });
    expect(text).toContain('OpenEverest cluster east');
    expect(text).toContain('dbtrail.k8sCluster');
  });

  it('pooler unknown: warns, and does not suggest the published address', async () => {
    const text = await show({ configured: true, registered: false, pooler_unknown: true, address: 'db-pgbouncer.ns.svc:5432' });
    expect(text).toContain("This instance's spec.components could not be read");
    expect(text).not.toContain('Add it with');
  });
});

describe('CaptureCard, severity and rows', () => {
  it('a failure to check is a warning; only "you may not read" is info', async () => {
    let el = await showCapture({ checked: false, ready: false, checks: [], reason: 'the connection details could not be read' });
    expect(el.querySelector('.MuiAlert-standardWarning')).not.toBeNull();
    expect(el.querySelector('.MuiAlert-standardInfo')).toBeNull();
    await act(async () => root?.unmount());
    host?.remove();
    el = await showCapture({ checked: false, ready: false, checks: [], reason: 'you may not read', not_allowed: true });
    expect(el.querySelector('.MuiAlert-standardInfo')).not.toBeNull();
    expect(el.querySelector('.MuiAlert-standardWarning')).toBeNull();
  });

  it('a setting this version lacks reads "Not available", with no fix', async () => {
    const el = await showCapture({
      checked: true,
      ready: true,
      checks: [{ name: 'gtid_mode', have: 'not available on this version', want: 'ON', level: 'recommended', ok: true, na: true }],
    });
    const chips = Array.from(el.querySelectorAll('.MuiChip-label')).map((c) => c.textContent);
    expect(chips).toEqual(['Ready', 'Not available']);
    expect(el.textContent).not.toContain('gtid_mode = ON');
  });

  it('says postgres was assumed', async () => {
    const el = await showCapture({ checked: true, ready: true, checks: [], database: 'postgres', database_assumed: true });
    expect(el.textContent).toContain('OpenEverest publishes no database name for this instance, so the checks used the database postgres');
  });
});

describe('PortLine, copy', () => {
  const render = async () => {
    host = document.createElement('div');
    document.body.appendChild(host);
    root = createRoot(host);
    await act(async () => root?.render(<PortLine line="mysql -h x -P 3309" />));
    const button = host.querySelector('button');
    await act(async () => button?.click());
    return host.textContent ?? '';
  };
  const original = Object.getOwnPropertyDescriptor(navigator, 'clipboard');
  afterEach(() => {
    if (original) Object.defineProperty(navigator, 'clipboard', original);
    else delete (navigator as { clipboard?: unknown }).clipboard;
  });

  it('a refused copy says so', async () => {
    Object.defineProperty(navigator, 'clipboard', {
      configurable: true,
      value: { writeText: () => Promise.reject(new Error('denied')) },
    });
    const text = await render();
    expect(text).toContain('select the line and copy it by hand');
    expect(text).not.toContain('Copied');
  });

  it('no clipboard (plain http) says so', async () => {
    Object.defineProperty(navigator, 'clipboard', { configurable: true, value: undefined });
    expect(await render()).toContain('select the line and copy it by hand');
  });

  it('a copy that works says Copied', async () => {
    let got = '';
    Object.defineProperty(navigator, 'clipboard', {
      configurable: true,
      value: { writeText: async (s: string) => { got = s; } },
    });
    const text = await render();
    expect(text).toContain('Copied');
    expect(got).toBe('mysql -h x -P 3309');
  });
});

describe('DBTrailTab, History', () => {
  // openHistory renders the whole tab on a backend that answers the status
  // with history, clicks History, and returns the tab and the paths asked.
  const openHistory = async (history: HistoryState | undefined) => {
    const asked: string[] = [];
    const status: StatusResponse = {
      provider: 'percona-xtradb-cluster',
      family: 'mysql',
      supported: true,
      capture: { checked: true, ready: true, checks: [] },
      dbtrail: { configured: true, registered: true },
      history,
    };
    const pluginFetch = async (path: string): Promise<Response> => {
      asked.push(path);
      const body = path.startsWith('/api/status')
        ? status
        : { server: 'shop', server_id: 'id1', family: 'mysql', events: [], has_more: false };
      return new Response(JSON.stringify(body), { status: 200, headers: { 'Content-Type': 'application/json' } });
    };
    host = document.createElement('div');
    document.body.appendChild(host);
    root = createRoot(host);
    const client = new QueryClient();
    const settle = async () => {
      for (let i = 0; i < 5; i++) {
        await act(async () => {
          await new Promise((r) => setTimeout(r, 0));
        });
      }
    };
    await act(async () =>
      root?.render(
        <QueryClientProvider client={client}>
          <DBTrailTab pluginFetch={pluginFetch} k8sCluster="main" namespace="ns" instanceName="db" />
        </QueryClientProvider>
      )
    );
    await settle();
    const tab = [...host.querySelectorAll('[role="tab"]')].find((t) => t.textContent === 'History') as HTMLElement;
    expect(tab).toBeTruthy();
    await act(async () => tab.click());
    await settle();
    return { el: host, asked };
  };

  it('passes the history state the status carries to the History view', async () => {
    const { el, asked } = await openHistory({ configured: true });
    expect(el.textContent).toContain('Recorded by DBTrail as shop');
    expect(asked.some((p) => p.startsWith('/api/history/events?k8sCluster=main&namespace=ns&instance=db'))).toBe(true);
  });

  it('shows the set-up steps, and the token problem, when the status says history is off', async () => {
    const { el, asked } = await openHistory({ configured: false, problem: 'the history token in the Secret is empty' });
    expect(el.textContent).toContain('The History view is not set up');
    expect(el.textContent).toContain('the history token in the Secret is empty');
    expect(asked.some((p) => p.startsWith('/api/history'))).toBe(false);
  });

  it('treats a status without history as not set up', async () => {
    const { el, asked } = await openHistory(undefined);
    expect(el.textContent).toContain('The History view is not set up');
    expect(asked.some((p) => p.startsWith('/api/history'))).toBe(false);
  });
});

// The same file the backend's tabhints_test.go checks its answers against.
describe('Tab hints from real answers', () => {
  type Family = 'postgres' | 'mysql';
  const fx = hints as unknown as {
    password_note: string;
    port: Record<
      string,
      { family: Family; dbtrail: { port_line: string; port_password_command: string; port_line_left_out?: boolean }; text: string[] }
    >;
    capture: Record<string, { capture: StatusResponse['capture']; chips?: string[]; text?: string; alert?: string }>;
    ui_only: Record<string, { capture: StatusResponse['capture'] }>;
  };

  const showCard = async (family: Family, dbtrail: Partial<StatusResponse['dbtrail']>) => {
    const status: StatusResponse = {
      provider: family === 'postgres' ? 'provider-percona-postgresql' : 'percona-xtradb-cluster',
      family,
      supported: true,
      capture: { checked: true, ready: true, checks: [] },
      dbtrail: {
        configured: true,
        registered: true,
        server: { id: '1', name: 'shop', state: 'running' },
        copy: { state: 'ready' },
        ...dbtrail,
      },
    };
    host = document.createElement('div');
    document.body.appendChild(host);
    root = createRoot(host);
    await act(async () => root?.render(<DBTrailCard status={status} />));
    return host;
  };

  const showCapture = async (capture: StatusResponse['capture']) => {
    const status: StatusResponse = {
      provider: 'provider-percona-postgresql',
      family: 'postgres',
      supported: true,
      capture,
      dbtrail: { configured: true, registered: false, error: 'DBTrail did not answer' },
    };
    host = document.createElement('div');
    document.body.appendChild(host);
    root = createRoot(host);
    await act(async () => root?.render(<CaptureCard status={status} />));
    return host;
  };

  for (const name of Object.keys(fx.port)) {
    it(`says where the password of the line comes from (${name})`, async () => {
      const c = fx.port[name];
      const el = await showCard(c.family, c.dbtrail);
      if (c.dbtrail.port_line_left_out) {
        // Neither command: the words say why, and nothing can be copied.
        const said = Array.from(el.querySelectorAll('[data-testid="port-line-left-out"]')).map((p) => p.textContent);
        expect(said).toEqual(c.text);
        expect(el.querySelectorAll('[data-testid="port-password-text"]').length).toBe(0);
        expect(el.querySelectorAll('pre').length).toBe(0);
        expect(Array.from(el.querySelectorAll('button')).filter((b) => b.textContent === 'Copy').length).toBe(0);
        console.log(`port line left out (${name}): ${said.join(' ')}`);
        return;
      }
      expect(el.querySelectorAll('[data-testid="port-line-left-out"]').length).toBe(0);
      const text = Array.from(el.querySelectorAll('[data-testid="port-password-text"]')).map((p) => p.textContent);
      expect(text).toEqual(c.text);
      // The note DBTrail prints too (the backend's TestTabTextsMatchDBTrail).
      expect(text[text.length - 1]).toBe(fx.password_note);
      // One sentence about placeholders when the line or the command has
      // them, none otherwise.
      const placeholders = /<namespace>|<release>/.test(c.dbtrail.port_line + c.dbtrail.port_password_command);
      expect(text.filter((s) => s?.startsWith('Replace ')).length).toBe(placeholders ? 1 : 0);
      // Both commands can be copied: the line, then the password's.
      const lines = Array.from(el.querySelectorAll('pre')).map((p) => p.textContent);
      expect(lines).toEqual([c.dbtrail.port_line, c.dbtrail.port_password_command]);
      expect(Array.from(el.querySelectorAll('button')).filter((b) => b.textContent === 'Copy').length).toBe(2);
    });
  }

  it('names only the placeholders the line and the command have', async () => {
    const line = fx.port.postgres.dbtrail.port_line;
    const said = async (command: string, portLine = line) => {
      const el = await showCard('postgres', { port_line: portLine, port_password_command: command });
      const text = Array.from(el.querySelectorAll('[data-testid="port-password-text"]')).map((p) => p.textContent);
      await act(async () => root?.unmount());
      root = null;
      host?.remove();
      return text.filter((s) => s?.startsWith('Replace '));
    };
    expect(await said("kubectl -n '<namespace>' get secret dbtrail -o jsonpath='{.data.port-password}' | base64 -d; echo")).toEqual([
      "Replace <namespace> with DBTrail's namespace.",
    ]);
    expect(await said("kubectl -n dbtrail get secret '<release>' -o jsonpath='{.data.port-password}' | base64 -d; echo")).toEqual([
      "Replace <release> with the name of DBTrail's Helm release.",
    ]);
    expect(await said(fx.port.postgres.dbtrail.port_password_command)).toEqual([]);

    // Only the line has a placeholder: it is named all the same. The backend
    // never leaves one in the line that the command resolved (the line's
    // release is the command's, and its namespace is known whenever the
    // command's is), so this is not one of the fixture's port cases.
    const resolved = fx.port.postgres_release_host.dbtrail;
    expect(resolved.port_password_command).not.toMatch(/<namespace>|<release>/);
    expect(await said(resolved.port_password_command, fx.port.line_release_unknown.dbtrail.port_line)).toEqual([
      "Replace <release> with the name of DBTrail's Helm release.",
    ]);
    expect(
      await said(resolved.port_password_command, resolved.port_line.replace('kubectl -n tools ', "kubectl -n '<namespace>' ")),
    ).toEqual(["Replace <namespace> with DBTrail's namespace."]);
    // Neither has one.
    expect(await said(resolved.port_password_command, resolved.port_line)).toEqual([]);
  });

  it('says nothing of a password when an older backend sends no command', async () => {
    const el = await showCard('postgres', { port_line: fx.port.postgres.dbtrail.port_line });
    expect(el.querySelectorAll('[data-testid="port-password-text"]').length).toBe(0);
    expect(el.querySelectorAll('pre').length).toBe(1);
  });

  it('the DBTrail card says why its list could not be read, as the capture card points to', async () => {
    const why = 'DBTrail did not answer: dial tcp 10.0.0.9:8090: connect: connection refused';
    const el = await showCard('postgres', { registered: false, server: undefined, copy: undefined, error: why });
    expect(el.querySelector('.MuiAlert-standardWarning')?.textContent).toBe(why);
  });

  for (const name of ['database_unknown', 'database_unknown_failing', 'database_unsaid']) {
    it(`draws the checks DBTrail's database is needed for as not checked (${name})`, async () => {
      const c = fx.capture[name];
      const el = await showCapture(c.capture);
      const chips = Array.from(el.querySelectorAll('.MuiChip-label')).map((x) => x.textContent);
      expect(chips).toEqual(c.chips);
      expect(el.querySelector('[data-testid="database-unknown"]')?.textContent).toBe(c.text);
      // Not checked is not a failure: no red chip for those rows.
      const red = el.querySelectorAll('.MuiChip-colorError').length;
      expect(red).toBe(name === 'database_unknown_failing' ? 2 : 0);
      // No CREATE advice for a database the plugin does not know (#3887).
      expect(el.textContent).not.toContain('CREATE PUBLICATION');
    });
  }

  it('draws why the settings were not read, and not the notice, when the probe failed', async () => {
    const c = fx.capture.database_unknown_probe_failed;
    const el = await showCapture(c.capture);
    expect(el.querySelector('[data-testid="database-unknown"]')).toBeNull();
    expect(el.querySelector('.MuiAlert-standardWarning')?.textContent).toBe(c.alert);
    expect(el.querySelectorAll('table').length).toBe(0);
  });

  it('never shows a fix on a row that was not checked', async () => {
    const c = fx.ui_only.unchecked_with_fix;
    expect(c.capture.checks[0].fix).toContain('CREATE PUBLICATION');
    const el = await showCapture(c.capture);
    expect(Array.from(el.querySelectorAll('.MuiChip-label')).map((x) => x.textContent)).toContain('Not checked');
    expect(el.textContent).not.toContain('CREATE PUBLICATION');
  });
});
