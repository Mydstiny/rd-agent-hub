export type NormMode = 'read_only' | 'ask' | 'auto_edit' | 'plan' | 'full' | 'native' | 'other';
export type DeviceRole = 'operator' | 'viewer';
export type DeviceKind = 'phone' | 'tablet' | 'pc';
export type QueueMode = 'hub' | 'native';
export type PermissionState = 'granted' | 'denied' | 'unsupported';
export type EngineState = 'ready' | 'starting' | 'error' | 'missing';

export interface PairAddress {
  t: 'lan' | 'tailscale' | 'easytier' | 'wireguard' | 'other';
  h: string;
  d?: string;
}

export interface QuotaWindow {
  kind: '5h' | 'week' | 'month' | 'other';
  label?: string;
  usedPercent: number;
  resetsAt?: number;
}

export interface QuotaModelUsage {
  model: string;
  tokens: number;
  inputTokens?: number;
  outputTokens?: number;
  cacheReadTokens?: number;
  cacheWriteTokens?: number;
  requests: number;
  sharePercent?: number;
  costUsd?: number;
}

export interface QuotaUsage {
  tokensToday: number;
  costToday?: number;
  cost7d?: number;
  cost30d?: number;
  currency?: string;
  daily: number[];
  tokens7d?: number;
  tokens30d?: number;
  cacheHitPercent?: number;
  requests7d?: number;
  sessions7d?: number;
  models?: QuotaModelUsage[];
}

export interface QuotaDto {
  harness: string;
  plan?: string;
  updatedAt: number;
  windows: QuotaWindow[];
  usage?: QuotaUsage;
  state: 'ok' | 'unavailable' | 'needs_run';
  limited?: { resetsAt?: number };
}

export type EngineApp = 'cli' | 'desktop';
export type EngineSource = 'both' | 'cli' | 'desktop';

export interface EngineRowDto {
  id: string;
  displayName: string;
  installed: boolean;
  /** Which of its apps are on this computer. */
  apps: EngineApp[];
  /** Whose conversations devices see. */
  source: EngineSource;
  enabled: boolean;
  version?: string | null;
  /** Both set when the command line and a desktop app with its own engine are here. */
  cliVersion?: string | null;
  desktopVersion?: string | null;
  untested: boolean;
  state: EngineState;
  /** Installed, but its CLI has no sign-in. */
  signedOut: boolean;
  supportsSignIn: boolean;
  signingIn: boolean;
  executable?: string | null;
  manualPath: string;
  runningSessions: number;
  quota?: QuotaDto | null;
}

export interface ActiveSessionDto {
  sid: string;
  engineId: string;
  engineName: string;
  title: string;
  projectName: string;
  status: 'idle' | 'running' | 'awaiting_approval' | 'awaiting_input' | 'error';
  pendingApprovals: number;
  pendingQuestions: number;
  updatedAt: number;
  lastDeviceName?: string | null;
}

export interface PairedDeviceDto {
  id: string;
  name: string;
  kind: DeviceKind;
  role: DeviceRole;
  cap?: NormMode | null;
  lastSeenAt: number;
  createdAt: number;
  online: boolean;
}

export interface DisplayCandidateDto {
  captureKind: 'monitor' | 'desktop';
  displayId?: number | null;
  label: string;
  pixelsWidth: number;
  pixelsHeight: number;
}

export interface ApprovedBindingDto {
  id: string;
  deviceId: string;
  protocol: 'rdp' | 'rustdesk' | 'vnc' | 'moonlight';
  connectionKey: string;
  displayId: number;
  frameWidth: number;
  frameHeight: number;
  desktopBinding: string;
  label: string;
  createdAt: number;
}

export interface PendingTextBindingDto {
  bindingId: string;
  deviceId: string;
  deviceName: string;
  protocol: 'rdp' | 'rustdesk' | 'vnc' | 'moonlight';
  displayId: number;
  frameWidth: number;
  frameHeight: number;
  candidates: DisplayCandidateDto[];
  createdAt: number;
  expiresAt: number;
}

export interface TextHelperUiStateDto {
  enabled: boolean;
  permission: PermissionState;
  activeLeases: number;
  desktopId: string;
  approvedBindings: ApprovedBindingDto[];
}

export interface PendingSasDto {
  pairId: string;
  deviceName: string;
  deviceKind: DeviceKind;
  sas?: string | null;
  expiresAtMs: number;
}

export interface StorageStatsDto {
  dbBytes: number;
  walBytes: number;
  blobsBytes: number;
  blobsCount: number;
  worktreesBytes: number;
  worktrees: { path: string; bytes: number }[];
}

export interface UpdateInfoDto {
  currentVersion: string;
  latestVersion?: string | null;
  updateAvailable: boolean;
  downloadUrl?: string | null;
  notes?: string | null;
  checkedAt: number;
  activeSessionsWarning: boolean;
  error?: string | null;
}

export interface ClearCacheDto {
  removedBlobs: number;
  removedCheckpoints: number;
  storage: StorageStatsDto;
}

export interface FirewallStatusDto {
  listening: boolean;
  port: number;
  firewallState: string;
  detail: string;
}

export interface HubSnapshotDto {
  version: string;
  protocol: number;
  instanceId: string;
  hostName: string;
  serverName: string;
  caFingerprint: string;
  port: number;
  configuredPort: number;
  listening: boolean;
  serverError?: string | null;
  paused: boolean;
  uptimeSecs: number;
  devEchoEnabled: boolean;
  addresses: PairAddress[];
  activeConnections: number;
  rejectedConnections: number;
  globalCap: NormMode;
  discoveryPairing: boolean;
  skydiveEnabled: boolean | null;
  /** Whether macOS lets the Hub control Skydive; null elsewhere. */
  skydiveAllowed?: boolean | null;
  queueMode: QueueMode;
  worktreeDir: string;
  logLevel: string;
  language: string;
  autostartEnabled: boolean;
  roots: string[];
  suggestedRoots: string[];
  engines: EngineRowDto[];
  activeSessionsCount: number;
  recentSessions: ActiveSessionDto[];
  /** Running / awaiting sessions filtered over the whole table (same predicate as the count). */
  activeSessions?: ActiveSessionDto[];
  devices: PairedDeviceDto[];
  texthelper: TextHelperUiStateDto;
  pendingSas?: PendingSasDto | null;
  pendingTextBindings: PendingTextBindingDto[];
  updateInfo?: UpdateInfoDto | null;
}

export interface QrPairDto {
  pairLink: string;
  svgQr: string;
  expiresAtMs: number;
  sasHint: string;
}

export interface ExportDiagDto {
  path: string;
  logCount: number;
}
