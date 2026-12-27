import { act } from 'react';
import { createRoot, Root } from 'react-dom/client';
import { afterEach, describe, expect, it } from 'vitest';
import type { CopyState, StatusResponse } from './api';
import { DBTrailCard } from './dbtrail-tab';
// The same file the backend's TestStatusPortOff checks its answers against.
import portOff from './testdata/port-off.json';

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

let root: Root | null = null;
let host: HTMLElement | null = null;

afterEach(async () => {
  await act(async () => root?.unmount());
  host?.remove();
  root = null;
  host = null;
});

// card is the status answer of a recorded server whose copy is in state
// copy, as the backend sends it while DBTrail's port is off: port_off, the
// reason in port_refused, and no port_line.
const card = (family: 'mysql' | 'postgres', copy: CopyState): StatusResponse => ({
  provider: family === 'postgres' ? 'provider-percona-postgresql' : 'percona-xtradb-cluster',
  family,
  supported: true,
  capture: { checked: true, ready: true, checks: [] },
  dbtrail: {
    configured: true,
    registered: true,
    server: { id: '1', name: 'shop', state: 'running' },
    copy,
    port_off: true,
    port_refused: portOff[family],
  },
});

const show = async (status: StatusResponse): Promise<HTMLElement> => {
  host = document.createElement('div');
  document.body.appendChild(host);
  root = createRoot(host);
  await act(async () => root?.render(<DBTrailCard status={status} />));
  return host;
};

const paragraphs = (el: HTMLElement): string[] =>
  Array.from(el.querySelectorAll('[data-testid="reports-text"]')).map((p) => p.textContent ?? '');

describe("DBTrail's port is turned off (#3879)", () => {
  for (const family of ['mysql', 'postgres'] as const) {
    it(`${family}, copy ready: says the port is off and how to turn it on, in place of the line`, async () => {
      const el = await show(card(family, { state: 'ready' }));
      // The row does not say that reports are ready: they cannot connect.
      expect(paragraphs(el)).toEqual(["DBTrail's copy of this database is ready."]);
      expect(el.textContent).toContain(`Reports cannot read the copy through DBTrail's port yet: ${portOff[family]}`);
      expect(el.textContent).toContain('dbtrail port on');
      expect(el.textContent).not.toContain('Reports are ready');
      expect(el.textContent).not.toContain('From a pod of the cluster');
      expect(el.querySelector('pre')).toBeNull();
      // Nothing to press: the plugin does not turn the port on.
      expect(el.querySelector('button')).toBeNull();
    });

    it(`${family}, first read running: no promise of a line`, async () => {
      const el = await show(card(family, { state: 'reading' }));
      expect(paragraphs(el)).toEqual(['DBTrail is reading the whole database into the copy that reports read.']);
      expect(el.textContent).toContain(portOff[family]);
    });
  }
});
