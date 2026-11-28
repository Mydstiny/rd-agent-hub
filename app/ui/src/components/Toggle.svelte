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
</script>

<button
  type="button"
  role="switch"
  aria-checked={checked}
  aria-label={ariaLabel}
  class="mac-switch"
  class:on={checked}
  class:touched
  {disabled}
  onclick={() => {
    touched = true;
    onchange(!checked);
  }}
>
  <span class="thumb"></span>
</button>

<style>
  .mac-switch {
    position: relative;
    width: 34px;
    height: 20px;
    border-radius: var(--radius-full);
    background: var(--seg-track);
    border: 0.5px solid var(--border-strong);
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
  .mac-switch.on {
    background: var(--accent);
    border-color: transparent;
  }
  .mac-switch.on:hover:not(:disabled) {
    background: color-mix(in srgb, var(--accent) 90%, var(--text-1));
  }

  .thumb {
    position: absolute;
    top: 1.5px;
    left: 1.5px;
    width: 16px;
    height: 16px;
    border-radius: 50%;
    background: #ffffff;
    box-shadow: 0 1px 2.5px rgba(0, 0, 0, 0.22);
    transform: translateX(0);
    transition: transform var(--dur-std) var(--ease-std);
  }
  .mac-switch.on .thumb {
    transform: translateX(14px);
  }

  /* Thumb stretches ~10% mid-travel and settles, no bounce (spec 06 §9.1). */
  .mac-switch.touched .thumb {
    animation: thumbOff var(--dur-std) var(--ease-std);
  }
  .mac-switch.touched.on .thumb {
    animation: thumbOn var(--dur-std) var(--ease-std);
  }

  @keyframes thumbOn {
    from {
      transform: translateX(0) scaleX(1);
    }
    50% {
      transform: translateX(7px) scaleX(1.12);
    }
    to {
      transform: translateX(14px) scaleX(1);
    }
  }
  @keyframes thumbOff {
    from {
      transform: translateX(14px) scaleX(1);
    }
    50% {
      transform: translateX(7px) scaleX(1.12);
    }
    to {
      transform: translateX(0) scaleX(1);
    }
  }

  @media (prefers-reduced-motion: reduce) {
    .mac-switch.touched .thumb,
    .mac-switch.touched.on .thumb {
      animation: none;
    }
  }
</style>
