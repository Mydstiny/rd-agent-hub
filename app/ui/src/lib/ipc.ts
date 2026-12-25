import type {
  ClearCacheDto,
  ExportDiagDto,
  FirewallStatusDto,
  HubSnapshotDto,
  QrPairDto,
  StorageStatsDto,
  UpdateInfoDto,
} from './types';

interface TauriGlobal {
  core: {
    invoke<T>(cmd: string, args?: Record<string, unknown>): Promise<T>;
  };
  event: {
    listen<T>(event: string, handler: (ev: { payload: T }) => void): Promise<() => void>;
  };
}

function getTauri(): TauriGlobal | null {
  const w = window as unknown as { __TAURI__?: TauriGlobal };
  return w.__TAURI__ ?? null;
}

export function isTauriEnv(): boolean {
  return getTauri() !== null;
}

async function call<T>(cmd: string, args?: Record<string, unknown>): Promise<T> {
  const tauri = getTauri();
  if (!tauri) {
    throw new Error(`Tauri IPC unavailable for ${cmd}`);
  }
  return tauri.core.invoke<T>(cmd, args);
}

export async function listenEvent<T>(
  event: string,
  handler: (payload: T) => void,
): Promise<() => void> {
  const tauri = getTauri();
  if (!tauri) {
    return () => {};
  }
  return tauri.event.listen<T>(event, (ev) => handler(ev.payload));
}

export const ipc = {
  /** `preferCached`: return the Hub's last snapshot instantly; a fresh one follows as `hub-snapshot`. */
  hubSnapshot: (preferCached = false) =>
    call<HubSnapshotDto>('hub_snapshot', preferCached ? { preferCached: true } : undefined),
  /** Tells the Hub the page is listening and painted, so it can reveal the popover window. */
  popoverUiReady: () => call<void>('popover_ui_ready'),
  hubStorageStats: () => call<StorageStatsDto>('hub_storage_stats'),
  clearHubCache: () => call<ClearCacheDto>('clear_hub_cache'),
  startQrPair: () => call<QrPairDto>('start_qr_pair'),
  approveSasPair: (pairId: string) => call<void>('approve_sas_pair', { pairId }),
  denySasPair: (pairId: string) => call<void>('deny_sas_pair', { pairId }),
  approveTextBinding: (bindingId: string, candidateIndex?: number) =>
    call<void>('approve_text_binding', { bindingId, candidateIndex: candidateIndex ?? 0 }),
  denyTextBinding: (bindingId: string) => call<boolean>('deny_text_binding', { bindingId }),
  revokeTextBinding: (bindingId: string) => call<boolean>('revoke_text_binding', { bindingId }),
  setGlobalCap: (cap: string) => call<void>('set_global_cap', { cap }),
  setSkydiveEnabled: (enabled: boolean) => call<void>('set_skydive_enabled', { enabled }),
  setDiscoveryPairing: (enabled: boolean) => call<void>('set_discovery_pairing', { enabled }),
  setQueueMode: (mode: string) => call<void>('set_queue_mode', { mode }),
  setHubPort: (port: number) => call<void>('set_hub_port', { port }),
  setWorktreeDir: (dir: string) => call<void>('set_worktree_dir', { dir }),
  setLogLevel: (level: string) => call<void>('set_log_level', { level }),
  setLanguage: (language: string) => call<void>('set_language', { language }),
  setAutostartEnabled: (enabled: boolean) => call<boolean>('set_autostart_enabled', { enabled }),
  checkForUpdates: () => call<UpdateInfoDto>('check_for_updates'),
  checkFirewallStatus: () => call<FirewallStatusDto>('check_firewall_status'),
  setEngineEnabled: (id: string, enabled: boolean) =>
    call<void>('set_harness_enabled', { id, enabled }),
  setEngineSource: (id: string, source: string) =>
    call<void>('set_harness_source', { id, source }),
  setEnginePath: (id: string, path: string) => call<void>('set_harness_path', { id, path }),
  /** Resolves when the sign-in finished or was cancelled; `cancel` stops the one in progress. */
  harnessSignIn: (id: string, cancel = false) => call<void>('harness_sign_in', { id, cancel }),
  refreshEngines: () => call<void>('refresh_engines'),
  refreshUsageStats: () => call<void>('refresh_usage_stats'),
  addProjectRoot: (path: string) => call<string>('add_project_root', { path }),
  removeProjectRoot: (path: string) => call<boolean>('remove_project_root', { path }),
  pickFolderDialog: () => call<string | null>('pick_folder_dialog'),
  updateDevice: (id: string, name: string | null, role: string, cap: string | null) =>
    call<void>('update_device', { id, name, role, cap }),
  revokeDevice: (id: string) => call<boolean>('revoke_device', { id }),
  setTexthelperEnabled: (enabled: boolean) => call<void>('set_texthelper_enabled', { enabled }),
  accessibilityGranted: () => call<boolean>('accessibility_granted'),
  renewAccessibilityRequest: () => call<void>('renew_accessibility_request'),
  accessGuideOpen: () => call<boolean>('access_guide_open'),
  setAccessGuideOpen: (open: boolean) => call<void>('set_access_guide_open', { open }),
  openAccessibilitySettings: () => call<void>('open_accessibility_settings'),
  setPaused: (paused: boolean) => call<void>('set_paused', { paused }),
  exportDiagnostics: () => call<ExportDiagDto>('export_diagnostics'),
  hidePopover: () => call<void>('hide_popover'),
  resizePopover: (height: number) => call<void>('resize_popover', { height }),
  quitApp: () => call<void>('quit_app'),
  popoverMaterial: () => call<string>('popover_material'),
};
