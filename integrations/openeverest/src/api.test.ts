import { describe, expect, it } from 'vitest';
import {
  ambiguousText,
  clusterOf,
  getStatus,
  notRecordedText,
  otherFamilyText,
  stateWords,
  unsupportedText,
} from './api';

describe('stateWords', () => {
  it('calls only running and pending healthy', () => {
    expect(stateWords('running').good).toBe(true);
    expect(stateWords('pending').good).toBe(true);
    for (const s of ['stopped', 'stalled', 'lost_position', 'failed', '', 'something new']) {
      expect(stateWords(s).good).toBe(false);
    }
    expect(stateWords('').text).toBe('Unknown');
    expect(stateWords('something new').text).toBe('something new');
  });
});

describe('family texts', () => {
  it('names only the database kind in front of the user', () => {
    const pg = otherFamilyText('postgres');
    expect(pg).toContain('PostgreSQL chart');
    expect(pg).not.toMatch(/mysql/i);
    const my = otherFamilyText('mysql');
    expect(my).toContain('deploy/helm/dbtrail)');
    expect(my).not.toMatch(/postgres/i);
    for (const t of [unsupportedText('valkey'), unsupportedText('')]) {
      expect(t).not.toMatch(/mysql|postgres/i);
    }
    expect(unsupportedText('')).toContain('provider unknown');
  });
});

describe('getStatus', () => {
  it('sends the instance and throws the backend error', async () => {
    let asked = '';
    const fetch403 = async (path: string) => {
      asked = path;
      return new Response(JSON.stringify({ error: 'Forbidden' }), { status: 403 });
    };
    await expect(getStatus(fetch403, 'main', 'team a', 'db')).rejects.toThrow('Forbidden');
    expect(asked).toBe('/api/status?k8sCluster=main&namespace=team+a&instance=db');

    const fetch502 = async () => new Response('not json', { status: 502 });
    await expect(getStatus(fetch502, 'main', 'ns', 'db')).rejects.toThrow('HTTP 502');
  });
});

describe('clusterOf', () => {
  it('reads the Instance the way the host passes it', () => {
    expect(clusterOf({ clusterName: 'east' })).toBe('east');
    expect(clusterOf({ spec: { clusterName: ' west ' } })).toBe('west');
    expect(clusterOf({ clusterName: '', spec: { clusterName: 'west' } })).toBe('west');
    expect(clusterOf({ clusterName: 7 })).toBe('main');
    expect(clusterOf(undefined)).toBe('main');
    expect(clusterOf(null)).toBe('main');
  });
});

describe('notRecordedText', () => {
  it('names the address and other ways it may be recorded', () => {
    const t = notRecordedText('db-haproxy.ns.svc.cluster.local:3306');
    expect(t).toContain('db-haproxy.ns.svc.cluster.local:3306');
    expect(t).toContain('another host name');
    expect(t).toContain('server list');
    expect(notRecordedText(undefined)).toContain("this database's address");
    expect(t).not.toContain('primary');
    expect(t).not.toContain('pgBouncer');
  });

  it('behind a pooler, names the primary and says why the pooler does not record', () => {
    const t = notRecordedText('shop-pg-pgbouncer.ns.svc:5432', 'shop-pg-primary.ns.svc:5432');
    expect(t).toContain("this database's primary, shop-pg-primary.ns.svc:5432");
    expect(t).toContain('the address OpenEverest publishes, shop-pg-pgbouncer.ns.svc:5432');
    expect(t).toContain('not from the pgBouncer pooler');
    expect(t).toContain("Add it with the primary's address (shop-pg-primary.ns.svc:5432)");
    expect(t).toContain('server list');
    const noAddress = notRecordedText(undefined, 'shop-pg-primary.ns.svc:5432');
    expect(noAddress).toContain('primary, shop-pg-primary.ns.svc:5432.');
    expect(noAddress).not.toContain('or the address OpenEverest publishes');
  });
});

describe('ambiguousText', () => {
  it('says "more than one" only when there is more than one', () => {
    expect(ambiguousText(['a', 'b'])).toContain('More than one');
    expect(ambiguousText(['a', 'b'])).toContain('a, b');
    const one = ambiguousText(['shop']);
    expect(one).not.toContain('More than one');
    expect(one).toContain('shop');
    expect(one).toContain('dbtrail.namespace');
  });
});
