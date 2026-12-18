import { act } from 'react';
import { createRoot, Root } from 'react-dom/client';
import { afterEach, describe, expect, it } from 'vitest';
import type { StatusResponse } from './api';
import { CaptureCard, DBTrailCard } from './dbtrail-tab';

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
