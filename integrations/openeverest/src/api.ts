// The answer of the plugin backend's GET /api/status.

export interface Check {
  name: string;
  have: string;
  want: string;
  level: 'required' | 'recommended';
  ok: boolean;
  fix?: string;
}

export interface StatusResponse {
  provider: string;
  family: '' | 'mysql' | 'postgres';
  supported: boolean;
  capture: {
    checked: boolean;
    reason?: string;
    database?: string;
    ready: boolean;
    checks: Check[];
  };
  dbtrail: {
    configured: boolean;
    family?: string;
    other_family?: boolean;
    error?: string;
    registered: boolean;
    server?: {
      id: string;
      name: string;
      state: string;
      last_error?: string;
      since?: string;
    };
    others?: number;
    port_line?: string;
  };
}

type PluginFetch = (path: string, init?: RequestInit) => Promise<Response>;

export const getStatus = async (
  pluginFetch: PluginFetch,
  namespace: string,
  instance: string
): Promise<StatusResponse> => {
  const params = new URLSearchParams({ namespace, instance });
  const response = await pluginFetch(`/api/status?${params}`);
  if (!response.ok) {
    const body = await response.json().catch(() => null);
    throw new Error(body && typeof body.error === 'string' ? body.error : `HTTP ${response.status}`);
  }
  return response.json();
};

// stateWords says a capture state in words, and whether it is healthy.
export const stateWords = (state: string): { text: string; good: boolean } => {
  switch (state) {
    case 'running':
      return { text: 'Capturing', good: true };
    case 'pending':
      return { text: 'Starting', good: true };
    case 'stopped':
      return { text: 'Stopped', good: false };
    case 'stalled':
      return { text: 'Stalled: no progress for minutes', good: false };
    case 'lost_position':
      return { text: 'Lost its place in the log: part of the history is missing', good: false };
    case 'failed':
      return { text: 'Failing, retrying', good: false };
    default:
      return { text: state || 'Unknown', good: false };
  }
};
