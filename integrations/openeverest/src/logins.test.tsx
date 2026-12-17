import { act } from 'react';
import { createRoot, Root } from 'react-dom/client';
import { afterEach, describe, expect, it } from 'vitest';
import type { LoginPlan } from './api';
import { LoginButton } from './logins';

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

const unkeptLabel = 'Rotate even if the Secret holds no password for these logins';

const plan = (action: LoginPlan['action'], inSecret: boolean): LoginPlan => ({
  key: 'demo.db',
  secret: 'dbtrail/dbtrail-openeverest-logins',
  action,
  exists: true,
  in_secret: inSecret,
  rotate: action === 'rotate',
  sql: action === 'rotate' ? "ALTER ROLE dbtrail WITH PASSWORD '<generated>'" : '',
  digest: action,
  command: 'kubectl ...',
});

const json = (body: unknown, status = 200) => new Response(JSON.stringify(body), { status });

// The backend for a database whose logins exist, with or without their
// password in the Secret.
const backend = (inSecret: boolean, asked: string[], posted: string[] = []) => async (path: string, init?: RequestInit) => {
  if (init?.method === 'POST') {
    posted.push(String(init.body));
    return json({ ...plan('rotate', true), done: 'New passwords were set' });
  }
  asked.push(path);
  if (!path.includes('rotate=1')) return json(plan('nothing', inSecret));
  if (inSecret || path.includes('rotate_unkept=1')) return json(plan('rotate', inSecret));
  return json({ error: 'the Secret holds no password for this database\'s logins' }, 409);
};

let root: Root | null = null;
let host: HTMLElement | null = null;

const mount = async (pluginFetch: (path: string, init?: RequestInit) => Promise<Response>) => {
  host = document.createElement('div');
  document.body.appendChild(host);
  root = createRoot(host);
  await act(async () => {
    root?.render(
      <LoginButton pluginFetch={pluginFetch} k8sCluster="main" namespace="demo" instanceName="db" family="postgres" />
    );
  });
};

const settle = () => new Promise((resolve) => setTimeout(resolve, 0));

const click = async (text: string) => {
  const button = [...document.querySelectorAll('button')].find((b) => b.textContent === text);
  if (!button) throw new Error(`no button "${text}" in: ${document.body.textContent}`);
  await act(async () => {
    button.click();
    await settle();
  });
};

const boxShown = () => (document.body.textContent ?? '').includes(unkeptLabel);

afterEach(async () => {
  await act(async () => root?.unmount());
  host?.remove();
  document.body.replaceChildren();
  root = null;
  host = null;
});

describe('LoginButton, rotating logins the Secret does not hold', () => {
  it('shows no extra confirmation when the Secret holds the passwords', async () => {
    const asked: string[] = [];
    await mount(backend(true, asked));
    await click("Create DBTrail's user");
    await click('Show the SQL');
    expect(boxShown()).toBe(false);
    await click('Show the rotation SQL');
    expect(document.body.textContent).toContain('ALTER ROLE dbtrail');
    expect(boxShown()).toBe(false);
    expect(asked.some((p) => p.includes('rotate_unkept'))).toBe(false);
  });

  it('asks for it when the Secret holds none, and sends it with the click once ticked', async () => {
    const asked: string[] = [];
    const posted: string[] = [];
    await mount(backend(false, asked, posted));
    await click("Create DBTrail's user");
    await click('Show the SQL');
    expect(boxShown()).toBe(false);
    await click('Show the rotation SQL');
    expect(document.body.textContent).toContain('holds no password');
    expect(boxShown()).toBe(true);

    const box = document.querySelector<HTMLInputElement>('input[type="checkbox"]');
    expect(box).not.toBeNull();
    await act(async () => {
      box?.click();
      await settle();
    });
    await click('Show the SQL');
    expect(asked[asked.length - 1]).toContain('rotate=1&rotate_unkept=1');
    expect(document.body.textContent).toContain('ALTER ROLE dbtrail');
    expect(boxShown()).toBe(true);

    await click('Run it: set new passwords');
    expect(posted).toHaveLength(1);
    expect(JSON.parse(posted[0])).toMatchObject({ rotate: true, rotate_unkept: true, confirm: 'rotate' });
    expect(document.body.textContent).toContain('New passwords were set');
  });
});
