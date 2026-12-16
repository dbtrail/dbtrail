import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import type { ClusterDetailTabProps, PluginRegisterFn } from '@openeverest/plugin-sdk';
import { PluginThemeProvider } from '@openeverest/plugin-theme';
import { clusterOf } from './api';
import { DBTrailTab } from './dbtrail-tab';

// Unique across plugins, so Emotion caches never collide.
const EMOTION_CACHE_KEY = 'plugin-dbtrail';

const register: PluginRegisterFn = (api) => {
  const queryClient = new QueryClient();

  const Tab = ({ cluster, namespace, instanceName }: ClusterDetailTabProps) => (
    <QueryClientProvider client={queryClient}>
      <PluginThemeProvider cacheKey={EMOTION_CACHE_KEY} nonce={api.cssNonce}>
        <DBTrailTab
          pluginFetch={api.fetch}
          k8sCluster={clusterOf(cluster)}
          namespace={namespace}
          instanceName={instanceName}
        />
      </PluginThemeProvider>
    </QueryClientProvider>
  );

  api.registerExtension({
    type: 'clusterDetailTab',
    label: 'DBTrail',
    path: 'dbtrail',
    component: Tab,
  });
};

export default register;
