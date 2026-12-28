<script lang="ts">
  import { onDestroy, untrack } from 'svelte';
  import { fadeQuick, reducedMotion } from '../lib/motion';

  /**
   * Refresh as one shape that never cuts: the arrow's ring draws in to a short arc and turns while the work runs,
   * closes when it is done, a tick is drawn in its place, and the arrow draws itself again. A light runs round the
   * capsule's rim with the arc, at the same pace, and closes with it. A failed run goes straight back to the arrow; the caller shows the error.
   */
  let {
    label,
    doneLabel,
    action,
    busy = false,
    className = 'capsule',
    size = 13.5,
    onbusychange,
  }: {
    label: string;
    doneLabel: string;
    /** Resolves to whether it worked. */
    action: () => Promise<boolean>;
    /** The same work started elsewhere. */
    busy?: boolean;
    className?: string;
    size?: number;
    onbusychange?: (busy: boolean) => void;
  } = $props();

  type Phase = 'idle' | 'busy' | 'done' | 'reset';
  /** Shorter work still shows as work instead of a flash. */
  const MIN_BUSY = 640;
  const DONE_HOLD = 1300;

  let phase = $state<Phase>('idle');
  let running = false;
  let alive = true;
  let timers: ReturnType<typeof setTimeout>[] = [];

  function later(fn: () => void, ms: number) {
    timers.push(setTimeout(fn, ms));
  }

  function clearTimers() {
    timers.forEach(clearTimeout);
    timers = [];
  }

  function start() {
    clearTimers();
    phase = 'busy';
    onbusychange?.(true);
  }

  /** The ring is put back unseen, then draws itself from nothing. */
  function redraw() {
    phase = 'reset';
    later(() => (phase = 'idle'), 40);
  }

  function finish(ok: boolean) {
    onbusychange?.(false);
    if (!ok) {
      redraw();
      return;
    }
    phase = 'done';
    later(redraw, DONE_HOLD);
  }

  async function run() {
    if (running || phase === 'busy') return;
    running = true;
    const began = performance.now();
    start();
    let ok = false;
    try {
      ok = await action();
    } catch {
      ok = false;
    }
    const left = MIN_BUSY - (performance.now() - began);
    if (left > 0 && !reducedMotion()) await new Promise((r) => setTimeout(r, left));
    running = false;
    if (alive) finish(ok);
  }

  $effect(() => {
    const outside = busy;
    untrack(() => {
      if (running) return;
      if (outside && phase !== 'busy') start();
      else if (!outside && phase === 'busy') {
        // Nobody pressed this button: back to the arrow without announcing a result.
        onbusychange?.(false);
        redraw();
      }
    });
  });

  onDestroy(() => {
    alive = false;
    clearTimers();
  });
</script>

<button
  type="button"
  class={`${className} refresh ${phase}`}
  aria-busy={phase === 'busy'}
  aria-label={label}
  onclick={run}
>
  <span class="rim" aria-hidden="true"><span class="light"></span></span>
  <svg
    width={size}
    height={size}
    viewBox="0 0 24 24"
    fill="none"
    stroke="currentColor"
    stroke-width="2"
    stroke-linecap="round"
    stroke-linejoin="round"
    aria-hidden="true"
  >
    <circle class="track" cx="12" cy="12" r="8" />
    <g class="rotor">
      <!-- Clockwise from 20° to the arrow head at 320°; the length is counted in hundredths of the ring. -->
      <circle class="arc" cx="12" cy="12" r="8" pathLength="100" transform="rotate(20 12 12)" />
      <path class="head" d="M13.8 6.2l4.4.7.2-4.4" />
    </g>
    <path class="tick" d="M6.5 12.6l3.8 3.8 7.4-8" pathLength="100" />
  </svg>
  <span class="labels" aria-live="polite">
    {#if phase === 'done'}
      <span class="label" in:fadeQuick={{ delay: 90 }} out:fadeQuick>{doneLabel}</span>
    {:else}
      <span class="label" in:fadeQuick={{ delay: 90 }} out:fadeQuick>{label}</span>
    {/if}
  </span>
</button>

<style>
  .refresh {
    position: relative;
    gap: 6px;
  }

  /* A small glass capsule: it reads as a button at rest, lit from above like the other controls. */
  .capsule {
    display: inline-flex;
    align-items: center;
    height: 28px;
    padding: 0 12px 0 9px;
    border-radius: var(--radius-full);
    font-size: var(--fs-footnote);
    font-weight: var(--fw-medium);
    white-space: nowrap;
    color: var(--text-1);
    background: var(--capsule-bg);
    box-shadow: var(--capsule-shadow);
    transition:
      background var(--dur-quick) var(--ease-std),
      box-shadow var(--dur-std) var(--ease-std),
      transform var(--dur-std) var(--ease-spring);
  }
  .capsule:hover:not(.busy) {
    background: var(--capsule-bg-hover);
    box-shadow: var(--capsule-shadow-hover);
  }

  /* 1.5px ring cut out of a turning light. */
  .rim {
    position: absolute;
    inset: 0;
    padding: 1.5px;
    border-radius: inherit;
    overflow: hidden;
    pointer-events: none;
    opacity: 0;
    transition: opacity var(--dur-slow) var(--ease-std);
    -webkit-mask:
      linear-gradient(#000 0 0) content-box,
      linear-gradient(#000 0 0);
    -webkit-mask-composite: xor;
    mask:
      linear-gradient(#000 0 0) content-box,
      linear-gradient(#000 0 0);
    mask-composite: exclude;
  }
  .light {
    position: absolute;
    left: 50%;
    top: 50%;
    width: 160%;
    aspect-ratio: 1;
    translate: -50% -50%;
    background: conic-gradient(
      transparent 0turn,
      transparent 0.5turn,
      color-mix(in srgb, var(--accent) 45%, transparent) 0.78turn,
      var(--accent) 0.98turn,
      transparent 1turn
    );
  }
  .busy .rim {
    opacity: 1;
  }
  .busy .light {
    animation: turn 1500ms linear infinite;
  }
  .done .rim {
    opacity: 0;
    transition: opacity 700ms var(--ease-std) 260ms;
  }
  .done .light {
    background: var(--accent);
  }

  /* The arrow leans into the turn it is about to make. */
  .refresh.idle:hover .rotor {
    transform: rotate(35deg);
  }
  .refresh:active:not(.busy) {
    transform: scale(0.96);
    transition-duration: var(--dur-instant);
  }
  .refresh.busy {
    cursor: default;
  }
  svg {
    flex: none;
    overflow: visible;
  }

  .track {
    opacity: 0;
    transition: opacity var(--dur-std) var(--ease-std);
  }
  .rotor {
    transform-origin: 12px 12px;
  }
  .idle .rotor {
    transition: transform 420ms var(--ease-spring);
  }
  .arc {
    stroke-dasharray: 83 100;
    stroke-dashoffset: 0;
    transition:
      stroke-dasharray 460ms var(--ease-spring),
      stroke-dashoffset 460ms var(--ease-spring),
      opacity var(--dur-quick) var(--ease-std);
  }
  .head {
    transform-origin: 18.2px 6.9px;
    transition:
      opacity var(--dur-quick) var(--ease-std) 200ms,
      transform 320ms var(--ease-spring) 200ms;
  }
  .tick {
    stroke-dasharray: 100 100;
    stroke-dashoffset: 100;
    opacity: 0;
    transition: opacity var(--dur-quick) var(--ease-std);
  }

  /* Working: the ring gathers behind the arrow head and turns on a faint track. */
  .busy .track {
    opacity: 0.16;
  }
  .busy .arc,
  .done .arc,
  .done .tick {
    stroke: var(--accent);
  }
  .busy .label {
    color: var(--text-2);
  }
  .busy .arc {
    stroke-dasharray: 28 100;
    stroke-dashoffset: -55;
  }
  .busy .head,
  .done .head,
  .reset .head {
    opacity: 0;
    transform: scale(0.4);
    transition-delay: 0ms;
  }
  .busy .rotor,
  .done .rotor {
    animation: turn 1000ms linear infinite;
  }

  /* Done: the ring closes and gives way to the tick. */
  .done .arc {
    stroke-dasharray: 100 100;
    stroke-dashoffset: -55;
    opacity: 0;
    transition:
      stroke-dasharray 300ms var(--ease-spring),
      opacity var(--dur-std) var(--ease-std) 180ms;
  }
  .done .tick {
    opacity: 1;
    stroke-dashoffset: 0;
    transition:
      stroke-dashoffset 380ms var(--ease-spring) 220ms,
      opacity 1ms linear 220ms;
  }
  .reset .arc {
    stroke-dasharray: 0 100;
    opacity: 0;
    transition: none;
  }

  @keyframes turn {
    to {
      transform: rotate(360deg);
    }
  }

  /* Both labels share one cell, so the button never changes width between them. */
  .labels {
    display: inline-grid;
    justify-items: start;
  }
  .label {
    grid-area: 1 / 1;
    transition: color var(--dur-std) var(--ease-std);
  }

  @media (prefers-reduced-motion: reduce) {
    .busy .rotor,
    .done .rotor,
    .busy .light {
      animation: none;
    }
    .busy .light {
      background: color-mix(in srgb, var(--accent) 50%, transparent);
    }
    .refresh.idle:hover .rotor {
      transform: none;
    }
    .arc,
    .done .arc,
    .done .tick,
    .head {
      transition: opacity var(--dur-quick) var(--ease-std);
    }
  }
</style>
