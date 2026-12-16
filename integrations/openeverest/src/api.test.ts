import { describe, expect, it } from 'vitest';
import { getStatus, stateWords } from './api';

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

describe('getStatus', () => {
  it('sends the instance and throws the backend error', async () => {
    let asked = '';
    const fetch403 = async (path: string) => {
      asked = path;
      return new Response(JSON.stringify({ error: 'Forbidden' }), { status: 403 });
    };
    await expect(getStatus(fetch403, 'team a', 'db')).rejects.toThrow('Forbidden');
    expect(asked).toBe('/api/status?namespace=team+a&instance=db');

    const fetch502 = async () => new Response('not json', { status: 502 });
    await expect(getStatus(fetch502, 'ns', 'db')).rejects.toThrow('HTTP 502');
  });
});
