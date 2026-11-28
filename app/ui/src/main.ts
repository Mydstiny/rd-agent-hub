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

const target = document.getElementById('app');
if (target) {
  mount(App, { target });
}
