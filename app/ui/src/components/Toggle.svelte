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
</script>

<button
  type="button"
  role="switch"
  aria-checked={checked}
  aria-label={ariaLabel}
  class="mac-switch"
  class:on={checked}
  {disabled}
  onclick={() => onchange(!checked)}
>
  <span class="thumb"></span>
</button>

<style>
  .mac-switch {
    position: relative;
    width: 34px;
    height: 19px;
    border-radius: 99px;
    background: var(--seg-track);
    border: 0.5px solid var(--border-strong);
    padding: 0;
    flex-shrink: 0;
    transition: background-color 180ms var(--ease-spring), border-color 180ms var(--ease-fast);
  }
  .mac-switch:active:not(:disabled) {
    transform: none;
  }
  .mac-switch.on {
    background: var(--accent);
    border-color: transparent;
  }
  .thumb {
    position: absolute;
    top: 1.5px;
    left: 1.5px;
    width: 15px;
    height: 15px;
    border-radius: 50%;
    background: #ffffff;
    box-shadow: 0 1px 2.5px rgba(0, 0, 0, 0.22);
    transition: transform 200ms var(--ease-spring), width 140ms var(--ease-fast);
  }
  .mac-switch.on .thumb {
    transform: translateX(15px);
  }
  .mac-switch:active:not(:disabled) .thumb {
    width: 17px;
  }
  .mac-switch.on:active:not(:disabled) .thumb {
    transform: translateX(13px);
  }
</style>
