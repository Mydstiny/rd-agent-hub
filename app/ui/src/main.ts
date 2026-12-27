import { mount } from 'svelte';
import App from './App.svelte';
import './app.css';

// Platform hint for CSS: macOS draws the native popover material behind the WebView, so the shell
// skips its own opaque base there (see `.shell` in app.css).
function detectPlatform(): 'mac' | 'windows' | 'linux' {
  const ua = typeof navigator !== 'undefined' ? navigator.userAgent : '';
  if (/Mac OS X|Macintosh/i.test(ua)) return 'mac';
  if (/Windows/i.test(ua)) return 'windows';
  return 'linux';
}
document.documentElement.dataset.platform = detectPlatform();

async function boot() {
  // Dev-only IPC mock for designing in a plain browser (`npm run dev`). The branch is removed
  // from production builds because `import.meta.env.DEV` is statically false there.
  if (import.meta.env.DEV && !(window as unknown as { __TAURI__?: unknown }).__TAURI__) {
    const { installDevMock } = await import('./lib/devMock');
    installDevMock();
  }
  const target = document.getElementById('app');
  if (target) {
    mount(App, { target });
  }
}

void boot();
