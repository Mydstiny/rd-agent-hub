<script lang="ts">
  let {
    checked = false,
    disabled = false,
    ariaLabel = '',
    onchange,
  }: {
    checked: boolean;
    disabled?: boolean;
    ariaLabel?: string;
    onchange: (next: boolean) => void;
  } = $props();

  /** Only animate the thumb stretch after a user toggle, never on mount or data refresh. */
  let touched = $state(false);

  /**
   * Optimistic state: the thumb moves the moment it is clicked instead of waiting for the IPC
   * round trip. It snaps back to the real value when the backend answers (or after 2.5 s when
   * the action failed and `checked` never changed).
   */
  let pending = $state<boolean | null>(null);
  let pendingTimer: ReturnType<typeof setTimeout> | null = null;
  let shown = $derived(pending ?? checked);

  $effect(() => {
    void checked;
    pending = null;
    if (pendingTimer) clearTimeout(pendingTimer);
  });
</script>

<button
  type="button"
  role="switch"
  aria-checked={shown}
  aria-label={ariaLabel}
  class="mac-switch"
  class:on={shown}
  class:touched
  {disabled}
  onclick={() => {
    touched = true;
    const next = !shown;
    pending = next;
    if (pendingTimer) clearTimeout(pendingTimer);
    pendingTimer = setTimeout(() => (pending = null), 2500);
    onchange(next);
  }}
>
  <span class="thumb"></span>
</button>

<style>
  .mac-switch {
    position: relative;
    width: 36px;
    height: 22px;
    border-radius: var(--radius-full);
    background: var(--surface-hover);
    border: 0.5px solid var(--border);
    padding: 0;
    flex-shrink: 0;
    transition:
      background-color var(--dur-std) var(--ease-std),
      border-color var(--dur-std) var(--ease-std);
  }
  /* 26px tall hit area around the 20px track. */
  .mac-switch::after {
    content: '';
    position: absolute;
    inset: -3px;
  }
  .mac-switch:hover:not(:disabled) {
    background: var(--surface-hover);
  }
  /* Neutral switch: ink track when on (black in light, near-white in dark). */
  .mac-switch.on {
    background: var(--ink);
    border-color: transparent;
  }
  .mac-switch.on:hover:not(:disabled) {
    background: color-mix(in srgb, var(--ink) 86%, transparent);
  }

  .thumb {
    position: absolute;
    top: 2px;
    left: 2px;
    width: 17px;
    height: 17px;
    border-radius: 999px;
    background: #ffffff;
    box-shadow: 0 1px 2px rgba(0, 0, 0, 0.2), 0 0 0 0.5px rgba(0, 0, 0, 0.04);
    transform: translateX(0);
    transition:
      width var(--dur-std) var(--ease-spring),
      height var(--dur-std) var(--ease-spring),
      transform var(--dur-std) var(--ease-spring),
      background-color var(--dur-std) var(--ease-std);
  }
  .mac-switch.on .thumb {
    transform: translateX(14px);
    background: var(--on-ink);
  }

  /* Liquid knob (the 1.3.3 switch in the HarmonyOS app): held or crossing it swells into a wide clear lens the track
     shows through, then settles white. Width grows towards the middle, so the knob never leaves the track. */
  .mac-switch:active:not(:disabled) .thumb {
    width: 24px;
    height: 19px;
    top: 1px;
    left: 1px;
    background: rgba(255, 255, 255, 0.78);
    box-shadow: 0 2px 6px rgba(0, 0, 0, 0.22), inset 0 0 0 0.5px rgba(255, 255, 255, 0.95);
  }
  .mac-switch.on:active:not(:disabled) .thumb {
    transform: translateX(9px);
    background: color-mix(in srgb, var(--on-ink) 78%, transparent);
  }
  .mac-switch.touched .thumb {
    animation: knobLens var(--dur-slow) var(--ease-out);
  }
  .mac-switch.touched.on .thumb {
    animation-name: knobLensOn;
  }
  @keyframes knobLens {
    0%,
    45% {
      width: 24px;
      background: rgba(255, 255, 255, 0.78);
    }
  }
  @keyframes knobLensOn {
    0%,
    45% {
      width: 24px;
      margin-left: -4px;
      background: color-mix(in srgb, var(--on-ink) 78%, transparent);
    }
  }

  @media (prefers-reduced-motion: reduce) {
    .mac-switch.touched .thumb,
    .mac-switch.touched.on .thumb {
      animation: none;
    }
    .mac-switch:active:not(:disabled) .thumb {
      width: 17px;
      height: 17px;
      top: 2px;
      left: 2px;
    }
    .mac-switch.on:active:not(:disabled) .thumb {
      transform: translateX(14px);
    }
  }
</style>
