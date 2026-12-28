/**
 * Dev-only stand-in for the Tauri IPC, so the popover can be designed in a plain browser with
 * `npm run dev`. `main.ts` imports this module only when `import.meta.env.DEV` is true and no
 * real `window.__TAURI__` exists, so production builds never contain it.
 *
 * Scenarios (query string `?scenario=`): `normal` (default), `onboarding`, `loading`, `error`,
 * `empty`, `alerts`. `?theme=dark|light` forces a colour scheme preview, `?material=none` shows
 * the opaque fallback.
 */
import type {
  EngineRowDto,
  HubSnapshotDto,
  QrPairDto,
  StorageStatsDto,
} from './types';

type Handler = (ev: { payload: unknown }) => void;

const params = new URLSearchParams(location.search);
const scenario = params.get('scenario') ?? 'normal';
const listeners = new Map<string, Set<Handler>>();

function emit(event: string, payload: unknown = null) {
  listeners.get(event)?.forEach((h) => h({ payload }));
}

const now = Date.now();
const DAY = 86_400_000;

function engine(
  id: string,
  displayName: string,
  installed: boolean,
  extra: Partial<EngineRowDto> = {},
): EngineRowDto {
  return {
    id,
    displayName,
    installed,
    apps: installed ? ['cli'] : [],
    source: 'both',
    enabled: installed,
    version: installed ? '1.4.2' : null,
    untested: false,
    state: installed ? 'ready' : 'missing',
    signedOut: false,
    supportsSignIn: false,
    signingIn: false,
    executable: installed ? `/opt/homebrew/bin/${id}` : null,
    manualPath: '',
    runningSessions: 0,
    quota: null,
    ...extra,
  };
}

const snapshot: HubSnapshotDto = {
  version: '0.1.1',
  protocol: 2,
  instanceId: '01JDEVMOCK0000000000000000',
  hostName: 'Studio-Mac',
  serverName: 'rd-agent-hub',
  caFingerprint: 'SHA256:4f:2a:91:0c',
  port: 9450,
  configuredPort: 9450,
  listening: scenario !== 'error-listen',
  serverError: null,
  paused: false,
  uptimeSecs: 7240,
  devEchoEnabled: false,
  addresses: [
    { t: 'lan', h: '192.168.1.23:9450' },
    { t: 'easytier', h: '10.126.0.4:9450' },
  ],
  activeConnections: 1,
  rejectedConnections: 0,
  globalCap: 'auto_edit',
  discoveryPairing: true,
  skydiveEnabled: false,
  queueMode: 'hub',
  worktreeDir: '~/.rd-agent-hub/worktrees',
  logLevel: 'info',
  language: 'auto',
  autostartEnabled: false,
  roots: scenario === 'onboarding' ? [] : ['/Users/dev/Projects/RemoteDesktop', '/Users/dev/Code'],
  suggestedRoots: ['/Users/dev/Projects', '/Users/dev/Developer'],
  engines: [
    engine('codex', 'Codex', true, {
      runningSessions: scenario === 'empty' ? 0 : 1,
      quota: {
        harness: 'codex',
        plan: 'Pro',
        updatedAt: now - 60_000,
        state: 'ok',
        windows: [
          { kind: '5h', usedPercent: 42, resetsAt: now + 2.5 * 3600_000 },
          { kind: 'week', usedPercent: 18, resetsAt: now + 4 * DAY },
        ],
        usage: {
          tokensToday: 1_284_000,
          daily: [320_000, 910_000, 540_000, 1_120_000, 760_000, 1_480_000, 1_284_000],
          tokens7d: 6_414_000,
          cacheHitPercent: 71,
          requests7d: 412,
          sessions7d: 23,
          models: [
            { model: 'gpt-5.5-codex', tokens: 4_900_000, requests: 300, sharePercent: 76 },
            { model: 'gpt-5.5-mini', tokens: 1_514_000, requests: 112, sharePercent: 24 },
          ],
        },
      },
    }),
    engine('claude', 'Claude Code', true, {
      apps: ['cli', 'desktop'],
      quota: {
        harness: 'claude',
        plan: 'Max',
        updatedAt: now - 120_000,
        state: 'ok',
        windows: [{ kind: '5h', usedPercent: 63, resetsAt: now + 1.2 * 3600_000 }],
      },
    }),
    engine('pi', 'pi', true, { version: '0.9.1' }),
    engine('dsh', 'DSH', scenario !== 'empty', {
      apps: ['cli', 'desktop'],
      version: '0.2.2-rc.5',
      cliVersion: '0.2.2-rc.5',
      desktopVersion: '0.2.2-rc.5',
    }),
    scenario === 'empty'
      ? engine('agy', 'Antigravity', false, { apps: ['desktop'] })
      : engine('agy', 'Antigravity', true, {
          apps: ['cli', 'desktop'],
          quota: {
            harness: 'agy',
            updatedAt: now - 30_000,
            state: 'ok',
            windows: [
              { kind: '5h', label: 'Gemini', usedPercent: 7, resetsAt: now + 3 * 3600_000 },
              { kind: 'week', label: 'Gemini', usedPercent: 48, resetsAt: now + 3 * DAY },
              { kind: '5h', label: 'Claude and GPT', usedPercent: 0 },
              { kind: 'week', label: 'Claude and GPT', usedPercent: 82, resetsAt: now + 5 * DAY },
            ],
          },
        }),
    engine('workbuddy', 'WorkBuddy', true, { state: 'error', signedOut: true, supportsSignIn: true }),
  ],
  activeSessionsCount: scenario === 'empty' ? 0 : 2,
  recentSessions:
    scenario === 'empty'
      ? []
      : [
          {
            sid: 's1',
            engineId: 'codex',
            engineName: 'Codex',
            title: 'Refactor the pairing flow',
            projectName: 'RemoteDesktop',
            status: 'running',
            pendingApprovals: 0,
            pendingQuestions: 0,
            updatedAt: now - 40_000,
            lastDeviceName: 'MatePad Pro',
          },
          {
            sid: 's2',
            engineId: 'claude',
            engineName: 'Claude Code',
            title: 'Fix flaky websocket test',
            projectName: 'rd-agent-hub',
            status: 'awaiting_approval',
            pendingApprovals: 1,
            pendingQuestions: 0,
            updatedAt: now - 300_000,
            lastDeviceName: 'Mate 70',
          },
        ],
  devices:
    scenario === 'onboarding' || scenario === 'empty'
      ? []
      : [
          {
            id: 'd1',
            name: 'MatePad Pro 13.2',
            kind: 'tablet',
            role: 'operator',
            cap: null,
            lastSeenAt: Math.floor((now - 5_000) / 1000),
            createdAt: Math.floor((now - 20 * DAY) / 1000),
            online: true,
          },
          {
            id: 'd2',
            name: 'Mate 70 Pro',
            kind: 'phone',
            role: 'viewer',
            cap: 'read_only',
            lastSeenAt: Math.floor((now - 3 * DAY) / 1000),
            createdAt: Math.floor((now - 40 * DAY) / 1000),
            online: false,
          },
        ],
  texthelper: {
    enabled: false,
    permission: 'denied',
    activeLeases: 0,
    desktopId: 'mac-main',
    approvedBindings: [],
  },
  pendingSas:
    scenario === 'alerts'
      ? {
          pairId: 'p1',
          deviceName: 'MatePad Air',
          deviceKind: 'tablet',
          sas: '482 913',
          expiresAtMs: now + 90_000,
        }
      : null,
  pendingTextBindings: [],
  updateInfo: null,
};

const storage: StorageStatsDto = {
  dbBytes: 3_400_000,
  walBytes: 220_000,
  blobsBytes: 48_200_000,
  blobsCount: 212,
  worktreesBytes: 720_000_000,
  worktrees: [{ path: '~/.rd-agent-hub/worktrees/remotedesktop-a1', bytes: 720_000_000 }],
};

/** A small but real-looking QR stand-in (finder patterns + noise), deterministic per call. */
function fakeQrSvg(seed: number): string {
  const n = 25;
  let s = seed;
  const rnd = () => {
    s = (s * 1103515245 + 12345) & 0x7fffffff;
    return s / 0x7fffffff;
  };
  const finder = (x: number, y: number) =>
    `<rect x="${x}" y="${y}" width="7" height="7" fill="#000"/>` +
    `<rect x="${x + 1}" y="${y + 1}" width="5" height="5" fill="#fff"/>` +
    `<rect x="${x + 2}" y="${y + 2}" width="3" height="3" fill="#000"/>`;
  let cells = '';
  for (let y = 0; y < n; y++) {
    for (let x = 0; x < n; x++) {
      const inFinder = (x < 8 && y < 8) || (x > n - 9 && y < 8) || (x < 8 && y > n - 9);
      if (!inFinder && rnd() > 0.52) cells += `<rect x="${x}" y="${y}" width="1" height="1"/>`;
    }
  }
  return (
    `<svg xmlns="http://www.w3.org/2000/svg" viewBox="-2 -2 ${n + 4} ${n + 4}" shape-rendering="crispEdges">` +
    `<rect x="-2" y="-2" width="${n + 4}" height="${n + 4}" fill="#fff"/>` +
    `<g fill="#000">${cells}</g>${finder(0, 0)}${finder(n - 7, 0)}${finder(0, n - 7)}</svg>`
  );
}

let qrSeed = 7;
function makeQr(): QrPairDto {
  qrSeed += 1;
  return {
    pairLink: `rdhub://pair?v=2&i=01JDEVMOCK&t=${qrSeed.toString(16)}`,
    svgQr: fakeQrSvg(qrSeed),
    expiresAtMs: Date.now() + 120_000,
    sasHint: '482 913',
  };
}

const delay = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function invoke(cmd: string, args: Record<string, unknown> = {}): Promise<unknown> {
  await delay(cmd === 'hub_snapshot' ? 60 : 380);
  switch (cmd) {
    case 'hub_snapshot':
      if (scenario === 'loading') return new Promise(() => {});
      if (scenario === 'error') throw new Error('IPC timeout: hub runtime not responding (E_IPC_TIMEOUT)');
      return structuredClone(snapshot);
    case 'popover_material':
      return params.get('material') ?? 'glass';
    case 'hub_storage_stats':
      return storage;
    case 'start_qr_pair':
      await delay(500);
      return makeQr();
    case 'set_autostart_enabled':
      snapshot.autostartEnabled = Boolean(args.enabled);
      return snapshot.autostartEnabled;
    case 'set_paused':
      snapshot.paused = Boolean(args.paused);
      return null;
    case 'set_texthelper_enabled':
      snapshot.texthelper.enabled = Boolean(args.enabled);
      return null;
    case 'set_global_cap':
      snapshot.globalCap = String(args.cap) as typeof snapshot.globalCap;
      return null;
    case 'set_skydive_enabled':
      snapshot.skydiveEnabled = Boolean(args.enabled);
      return;
    case 'set_discovery_pairing':
      snapshot.discoveryPairing = Boolean(args.enabled);
      return null;
    case 'set_harness_enabled': {
      const eng = snapshot.engines.find((e) => e.id === args.id);
      if (eng) eng.enabled = Boolean(args.enabled);
      return null;
    }
    case 'set_harness_source': {
      const eng = snapshot.engines.find((e) => e.id === args.id);
      if (eng) eng.source = args.source as typeof eng.source;
      return null;
    }
    case 'harness_sign_in': {
      const eng = snapshot.engines.find((e) => e.id === args.id);
      if (eng) eng.signingIn = !args.cancel;
      emit('hub-state-changed', null);
      return null;
    }
    case 'add_project_root':
      if (typeof args.path === 'string' && !snapshot.roots.includes(args.path)) {
        snapshot.roots = [...snapshot.roots, args.path];
      }
      return args.path;
    case 'remove_project_root':
      snapshot.roots = snapshot.roots.filter((r) => r !== args.path);
      return true;
    case 'pick_folder_dialog':
      return `/Users/dev/Projects/demo-${Math.floor(Math.random() * 90 + 10)}`;
    case 'revoke_device':
      snapshot.devices = snapshot.devices.filter((d) => d.id !== args.id);
      return true;
    case 'set_language':
      snapshot.language = String(args.language);
      return null;
    case 'approve_sas_pair':
    case 'deny_sas_pair':
      snapshot.pendingSas = null;
      return null;
    case 'check_firewall_status':
      return { listening: true, port: 9450, firewallState: 'open', detail: 'macOS Firewall disabled' };
    case 'check_for_updates':
      return {
        currentVersion: '0.1.1',
        updateAvailable: false,
        checkedAt: Date.now(),
        activeSessionsWarning: false,
      };
    case 'clear_hub_cache':
      return { removedBlobs: 12, removedCheckpoints: 0, storage };
    case 'export_diagnostics':
      return { path: '~/Desktop/rd-agent-hub-diagnostics.zip', logCount: 4 };
    case 'refresh_engines': {
      await new Promise((r) => setTimeout(r, 1800));
      if (params.get('rescan') === 'fail') throw new Error('mock');
      const dsh = snapshot.engines.find((e) => e.id === 'dsh');
      if (dsh) dsh.version = dsh.desktopVersion = '0.4.0-rc.1';
      return null;
    }
    case 'refresh_usage_stats': {
      const codex = snapshot.engines[0];
      if (codex.quota?.usage) codex.quota.usage.tokensToday += 18_000 + Math.floor(Math.random() * 40_000);
      return null;
    }
    default:
      return null;
  }
}

async function listen(event: string, handler: Handler): Promise<() => void> {
  let set = listeners.get(event);
  if (!set) {
    set = new Set();
    listeners.set(event, set);
  }
  set.add(handler);
  return () => set?.delete(handler);
}

export function installDevMock(): void {
  (window as unknown as { __TAURI__: unknown }).__TAURI__ = {
    core: { invoke },
    event: { listen },
  };
  document.documentElement.dataset.devPreview = '1';
  // Frame the popover at its native 388×600 over a busy "desktop" so translucency is visible.
  // The glass itself is native (NSGlassEffectView); a backdrop blur stands in for it here.
  const style = document.createElement('style');
  style.textContent = `
    html[data-dev-preview], html[data-dev-preview] body { overflow: auto; height: 100%; }
    html[data-dev-preview] body {
      display: grid; place-items: center; min-height: 100vh;
      background:
        radial-gradient(60% 50% at 20% 25%, #ff9a62 0%, transparent 60%),
        radial-gradient(50% 60% at 85% 30%, #5b8cff 0%, transparent 65%),
        radial-gradient(70% 60% at 60% 95%, #2bc5a0 0%, transparent 60%),
        linear-gradient(135deg, #f6e7d8, #c9d6ff);
    }
    html[data-dev-preview][data-theme="dark"] body, html[data-dev-preview].dark body {
      background:
        radial-gradient(60% 50% at 20% 25%, #8a3b1d 0%, transparent 60%),
        radial-gradient(50% 60% at 85% 30%, #1e3a8a 0%, transparent 65%),
        radial-gradient(70% 60% at 60% 95%, #0f5e4c 0%, transparent 60%),
        linear-gradient(135deg, #15161c, #232842);
    }
    html[data-dev-preview] #app {
      width: 388px; height: 600px; flex: none; border-radius: 18px;
      box-shadow: 0 24px 60px rgba(0,0,0,.28), 0 2px 8px rgba(0,0,0,.12);
    }
    html[data-dev-preview][data-material="glass"] #app,
    html[data-dev-preview][data-material="vibrancy"] #app {
      backdrop-filter: blur(28px) saturate(170%); -webkit-backdrop-filter: blur(28px) saturate(170%);
      background: rgba(250,250,252,.5);
    }
    @media (prefers-color-scheme: dark) {
      html[data-dev-preview][data-material="glass"] #app { background: rgba(26,26,32,.5); }
    }
    
  `;
  document.head.appendChild(style);
  const theme = params.get('theme');
  if (theme === 'dark' || theme === 'light') document.documentElement.dataset.theme = theme;

  // Dev affordances: `window.rdhubDev.toggle()` replays the popover close/open motion,
  // `window.rdhubDev.bump()` changes live numbers so value animations can be watched.
  (window as unknown as { rdhubDev: unknown }).rdhubDev = {
    toggle() {
      emit('hub-popover-hiding');
      setTimeout(() => emit('hub-popover-shown'), 420);
    },
    bump() {
      snapshot.activeSessionsCount += 1;
      snapshot.activeConnections += 1;
      const codex = snapshot.engines[0];
      if (codex.quota?.usage) codex.quota.usage.tokensToday += 250_000;
      emit('hub-state-changed');
    },
    pair() {
      snapshot.pendingSas = {
        pairId: 'p2',
        deviceName: 'MatePad Air',
        deviceKind: 'tablet',
        sas: '271 604',
        expiresAtMs: Date.now() + 90_000,
      };
      emit('hub-state-changed');
    },
  };
}
