import { act } from 'react';
import { createRoot, Root } from 'react-dom/client';
import { afterEach, describe, expect, it } from 'vitest';
import type { StatusResponse } from './api';
import { DBTrailCard } from './dbtrail-tab';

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
