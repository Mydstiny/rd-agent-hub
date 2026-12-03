import { cubicIn, cubicInOut, cubicOut } from 'svelte/easing';
import type { TransitionConfig } from 'svelte/transition';

/**
 * Motion tokens mirrored from app.css (`--dur-*`, `--ease-*`) for Svelte transitions.
 * Keep the two in sync: 80 / 170 / 240 / 340 ms, ease-out in, ease-in out.
 */
export const DUR = {
  instant: 80,
  quick: 170,
  std: 240,
  slow: 340,
  /** Opacity-only replacement for every positional motion under reduced motion. */
  reduced: 120,
  /** Old tab pane fade-out before the new one slides in. */
  paneOut: 110,
  /** New tab pane spring-in. */
  paneIn: 380,
  /** Animated number count. */
  count: 520,
} as const;

/**
 * Critically damped spring as an easing (rd-ui-craft: damping ratio ≥ 0.8, no ringing): 1 − e^{−ωt}(1 + ωt),
 * within 0.2 % of the end at t = 1. Used for scale and position.
 */
export function springOut(t: number): number {
  if (t <= 0) return 0;
  if (t >= 1) return 1;
  const w = 9;
  return 1 - Math.exp(-w * t) * (1 + w * t);
}

/** Exponential ease-out for counters: fast start, long gentle settle. */
export function expoOut(t: number): number {
  return t >= 1 ? 1 : 1 - Math.pow(2, -10 * t);
}

export const EASE = { out: cubicOut, in: cubicIn, std: cubicInOut } as const;

/** CSS easing strings for the Web Animations API (same curves as app.css). */
export const EASE_CSS = {
  out: 'cubic-bezier(0.2, 0.8, 0.2, 1)',
  in: 'cubic-bezier(0.4, 0, 1, 1)',
  std: 'cubic-bezier(0.4, 0, 0.2, 1)',
} as const;

export function reducedMotion(): boolean {
  return (
    typeof window !== 'undefined' &&
    typeof window.matchMedia === 'function' &&
    window.matchMedia('(prefers-reduced-motion: reduce)').matches
  );
}

function fadeOnly(duration: number = DUR.reduced): TransitionConfig {
  return { duration, easing: EASE.std, css: (t) => `opacity: ${t}` };
}

export interface ExpandParams {
  /** Flex/grid `gap` of the parent, cancelled with a negative margin so it does not pop in. */
  gap?: number;
  duration?: number;
  delay?: number;
}

/**
 * Height + opacity expand/collapse (spec `expand`). The block pushes its neighbours smoothly in
 * both directions; collapsing is shorter and eases in. Reduced motion: opacity only.
 */
export function expand(
  node: Element,
  { gap = 0, duration = DUR.std, delay = 0 }: ExpandParams = {},
  options?: { direction?: 'in' | 'out' | 'both' },
): TransitionConfig {
  if (reducedMotion()) return fadeOnly();
  const style = getComputedStyle(node);
  const height = parseFloat(style.height);
  const pt = parseFloat(style.paddingTop);
  const pb = parseFloat(style.paddingBottom);
  const mt = parseFloat(style.marginTop);
  const mb = parseFloat(style.marginBottom);
  const bt = parseFloat(style.borderTopWidth);
  const bb = parseFloat(style.borderBottomWidth);
  const out = options?.direction === 'out';
  return {
    delay,
    duration: out ? DUR.quick : duration,
    easing: out ? EASE.in : EASE.out,
    css: (t) => {
      // Content fades in once the container is ~40% open (structure before content).
      const o = out ? t : Math.max(0, (t - 0.35) / 0.65);
      return (
        `overflow: hidden; opacity: ${o};` +
        `height: ${t * height}px;` +
        `padding-top: ${t * pt}px; padding-bottom: ${t * pb}px;` +
        `margin-top: ${t * mt + (t - 1) * gap}px; margin-bottom: ${t * mb}px;` +
        `border-top-width: ${t * bt}px; border-bottom-width: ${t * bb}px;`
      );
    },
  };
}

export interface RiseParams {
  y?: number;
  duration?: number;
  delay?: number;
}

/** Enter: rises `y` px with opacity (spec `rise`). */
export function rise(
  _node: Element,
  { y = 6, duration = DUR.std, delay = 0 }: RiseParams = {},
): TransitionConfig {
  if (reducedMotion()) return { ...fadeOnly(), delay };
  return {
    delay,
    duration,
    easing: EASE.out,
    css: (t, u) => `opacity: ${t}; transform: translateY(${u * y}px)`,
  };
}

/** Exit: fades and drifts `y` px (spec `fall`), shorter than the enter. */
export function fall(
  _node: Element,
  { y = 4, duration = DUR.quick, delay = 0 }: RiseParams = {},
): TransitionConfig {
  if (reducedMotion()) return { ...fadeOnly(), delay };
  return {
    delay,
    duration,
    easing: EASE.in,
    css: (t, u) => `opacity: ${t}; transform: translateY(${u * y}px)`,
  };
}

/** Plain opacity, used where position must not change. */
export function fadeQuick(
  _node: Element,
  { duration = DUR.quick, delay = 0 }: { duration?: number; delay?: number } = {},
): TransitionConfig {
  return { delay, duration: reducedMotion() ? DUR.reduced : duration, easing: EASE.std, css: (t) => `opacity: ${t}` };
}

/** Row removal: slides left 12 px and fades while the row collapses (spec 16.5 device row). */
export function slideAway(node: Element, { gap = 0 }: { gap?: number } = {}): TransitionConfig {
  if (reducedMotion()) return fadeOnly();
  const style = getComputedStyle(node);
  const height = parseFloat(style.height);
  const pt = parseFloat(style.paddingTop);
  const pb = parseFloat(style.paddingBottom);
  return {
    duration: 200,
    easing: EASE.in,
    css: (t, u) =>
      `overflow: hidden; opacity: ${t}; transform: translateX(${-12 * u}px);` +
      `height: ${t * height}px; padding-top: ${t * pt}px; padding-bottom: ${t * pb}px;` +
      `margin-top: ${-u * gap}px`,
  };
}

/**
 * QR code reveal: an iris opens from the centre while the code sharpens from a soft blur and
 * settles from 94% scale on a gentle spring. Reduced motion: opacity only.
 */
export function qrReveal(
  _node: Element,
  { delay = 0, duration = 560 }: { delay?: number; duration?: number } = {},
): TransitionConfig {
  if (reducedMotion()) return { ...fadeOnly(), delay };
  return {
    delay,
    duration,
    easing: (t) => t,
    css: (t) => {
      const e = EASE.out(t);
      const s = 0.94 + 0.06 * springOut(t);
      return (
        `opacity: ${Math.min(1, e * 1.8)};` +
        `transform: scale(${s});` +
        `filter: blur(${(1 - e) * 6}px);` +
        `clip-path: circle(${8 + e * 70}% at 50% 50%);`
      );
    },
  };
}

/** Pop for badges and chips that appear: scale from 0.6 on a spring with a quick fade. */
export function pop(
  _node: Element,
  { delay = 0, duration = 320 }: { delay?: number; duration?: number } = {},
): TransitionConfig {
  if (reducedMotion()) return { ...fadeOnly(), delay };
  return {
    delay,
    duration,
    easing: (t) => t,
    css: (t) => `opacity: ${Math.min(1, t * 2.5)}; transform: scale(${0.6 + 0.4 * springOut(t)})`,
  };
}
