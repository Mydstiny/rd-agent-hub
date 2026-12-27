import type { Dict, Locale } from './i18n';

export interface UiError {
  /** Localised message with the code at the end, e.g. `路径不在…（PathOutsideRoot）`. */
  text: string;
  /** Full raw message, shown as a tooltip. */
  detail: string;
}

type DictKey = keyof Dict;

/** `hub_proto::ErrorCode` names (Debug form) that have a dedicated message. */
const PROTOCOL_CODES: Record<string, DictKey> = {
  BadRequest: 'errInvalid',
  Forbidden: 'errForbidden',
  CapExceeded: 'errForbidden',
  NotFound: 'errNotFound',
  PathOutsideRoot: 'errPathOutsideRoot',
  HarnessMissing: 'errHarnessMissing',
  HarnessNotLoggedIn: 'errSignIn',
  Expired: 'errExpired',
  AlreadyResolved: 'errAlreadyResolved',
  TooManyRequests: 'errBusy',
  OpConflict: 'errBusy',
};

/** Prefixes produced by `hub_core::HubError` / the Tauri commands, mapped to a code + message. */
const PREFIXES: { re: RegExp; code: string; key: DictKey }[] = [
  { re: /^config error:/i, code: 'CONFIG', key: 'errConfig' },
  { re: /^database error:/i, code: 'DB', key: 'errStorage' },
  { re: /^io error:/i, code: 'IO', key: 'errIo' },
  { re: /^json error:/i, code: 'JSON', key: 'errStorage' },
  { re: /^internal error:/i, code: 'INTERNAL', key: 'errInternal' },
  { re: /^(unknown coding AI id|invalid permission cap|invalid device role|invalid queue mode)/i, code: 'INVALID', key: 'errInvalid' },
  { re: /^worktree directory cannot be empty/i, code: 'WORKTREE', key: 'errWorktreeEmpty' },
  { re: /^Tauri IPC unavailable/i, code: 'IPC', key: 'errIpc' },
];

function withCode(locale: Locale, msg: string, code: string): string {
  return locale === 'zh-CN' ? `${msg}（${code}）` : `${msg} (${code})`;
}

function rawMessage(err: unknown): string {
  if (err instanceof Error) return err.message;
  if (typeof err === 'string') return err;
  try {
    return JSON.stringify(err);
  } catch {
    return String(err);
  }
}

/**
 * Maps a raw command error to user copy: what happened and what to do first, the code at the end
 * (COPY_STYLE_GUIDE rule 3/7). Unknown errors keep their raw text so nothing is lost.
 */
export function describeError(err: unknown, dict: Dict, locale: Locale): UiError {
  const raw = rawMessage(err).trim();
  const proto = /^protocol error (\w+):/.exec(raw);
  if (proto) {
    const code = proto[1];
    const key = PROTOCOL_CODES[code] ?? 'errGeneric';
    return { text: withCode(locale, dict[key], code), detail: raw };
  }
  for (const p of PREFIXES) {
    if (p.re.test(raw)) return { text: withCode(locale, dict[p.key], p.code), detail: raw };
  }
  return { text: raw || dict.errGeneric, detail: raw };
}
