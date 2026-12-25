import { describe, expect, it } from 'vitest';
import {
  ambiguousText,
  clusterOf,
  getStatus,
  noProviderText,
  notRecordedText,
  otherClusterText,
  otherFamilyText,
  stateWords,
  textBlocks,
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

describe('stateWords, DBTrail fields', () => {
  it('reads retrying on a failed capture', () => {
    const retrying = stateWords('failed', true);
    expect(retrying.text).toBe('Failing, DBTrail retries by itself');
    const stopped = stateWords('failed', false);
    expect(stopped.text).toContain('needs a manual start');
    expect(stopped.text).not.toContain('retr');
    expect(stateWords('failed').text).toContain('needs a manual start');
  });

  it('reads the phase of a pending capture', () => {
    const waiting = stateWords('pending', false, 'resume_cleanup_waiting', 'connection 812, running for 14m0s');
    expect(waiting.text).toContain('waiting for an earlier cleanup');
    expect(waiting.text).toContain('(connection 812, running for 14m0s)');
    expect(waiting.good).toBe(false);
    expect(stateWords('pending', false, 'resume_cleanup').text).toContain('removing events');
    expect(stateWords('pending', false, 'something_new').text).toBe('Starting (something_new)');
    expect(stateWords('pending').text).toBe('Starting');
  });
});

describe('notRecordedText, the rest', () => {
  it('with spec.components unreadable, does not suggest the published address', () => {
    const t = notRecordedText('shop-pg-pgbouncer.ns.svc:5432', undefined, { poolerUnknown: true });
    expect(t).toContain('could not read whether this address is a pgBouncer pooler');
    expect(t).not.toContain('Add it with');
    expect(t).toContain("find the primary's address before adding it");
  });

  it('names the databases recorded on the same address', () => {
    const t = notRecordedText('db.ns.svc:5432', undefined, { database: 'app', otherDatabases: ['audit', 'billing'] });
    expect(t).toContain('DBTrail records the address db.ns.svc:5432 for databases audit, billing; not for app.');
    expect(t).not.toContain('No DBTrail server records');
    const one = notRecordedText('db.ns.svc:5432', undefined, { database: 'shop', otherDatabases: ['billing'] });
    expect(one).toContain('for database billing; not for shop.');
  });
});

describe('cluster and provider texts', () => {
  it('names both clusters and the setting', () => {
    const t = otherClusterText('east', 'main');
    expect(t).toContain('OpenEverest cluster east');
    expect(t).toContain('runs in main');
    expect(t).toContain('dbtrail.k8sCluster');
  });

  it('says an instance reports no provider, not that it is unsupported', () => {
    expect(noProviderText).toContain('reports no provider');
    expect(noProviderText).not.toContain('does not record this kind');
  });
});

describe('notRecordedText behind a pooler, other databases', () => {
  const pooler = 'shop-pgbouncer.ns.svc:5432';
  const primary = 'shop-primary.ns.svc:5432';

  it('found on the primary: names the primary, never the pooler, and keeps the hint', () => {
    const t = notRecordedText(pooler, primary, { database: 'shop', primaryOtherDatabases: ['orders'] });
    expect(t).toContain(`DBTrail records this database's primary, ${primary}, for database orders; not for shop.`);
    expect(t).not.toContain(`the address ${pooler} for`);
    expect(t).toContain(`Add it with the primary's address (${primary}).`);
  });

  it('a list given only for the published address is said on it, with the hint', () => {
    const t = notRecordedText(pooler, primary, { database: 'shop', otherDatabases: ['legacy'] });
    expect(t).toContain(`DBTrail records the address ${pooler} for database legacy; not for shop.`);
    expect(t).not.toContain("primary, shop-primary.ns.svc:5432, for");
    expect(t).toContain(`Add it with the primary's address (${primary}).`);
  });

  it('pooler unknown with a derived primary: no hint to add the published address', () => {
    const t = notRecordedText(pooler, primary, { poolerUnknown: true });
    expect(t).toContain('could not read whether this address is a pgBouncer pooler');
    expect(t).toContain(`(on the Percona operator, ${primary})`);
    expect(t).not.toContain('Add it with');
  });
});

describe('textBlocks (#3774)', () => {
  it('a text with no command is one block, as written', () => {
    expect(textBlocks('one line.\nanother, with  two spaces inside.')).toEqual([
      { kind: 'text', text: 'one line.\nanother, with  two spaces inside.' },
    ]);
    expect(textBlocks('')).toEqual([]);
  });

  it('a command on a line of its own, two spaces in, is code without the spaces', () => {
    expect(
      textBlocks("Point the server at the primary with this in the DBTrail pod:\n\n  dbtrail server edit --host='a b' db.ns\n\n The rest."),
    ).toEqual([
      { kind: 'text', text: 'Point the server at the primary with this in the DBTrail pod:' },
      { kind: 'code', text: "dbtrail server edit --host='a b' db.ns" },
      { kind: 'text', text: 'The rest.' },
    ]);
  });

  it("a fix of DBTrail's checks: its statements are one block, the prose around them is kept", () => {
    expect(textBlocks('Run on the source:\n\n  GRANT A ON *.* TO u;\n  FLUSH PRIVILEGES;\n\nA lets it read.\n\nB too.')).toEqual([
      { kind: 'text', text: 'Run on the source:' },
      { kind: 'code', text: 'GRANT A ON *.* TO u;\nFLUSH PRIVILEGES;' },
      { kind: 'text', text: 'A lets it read.\n\nB too.' },
    ]);
  });

  it('a paragraph with one line that is not indented is text', () => {
    expect(textBlocks('Do this:\n  step one\nthen that')).toEqual([{ kind: 'text', text: 'Do this:\n  step one\nthen that' }]);
  });
});
