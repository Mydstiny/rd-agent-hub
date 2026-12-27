<script lang="ts">
  export type IconName =
    | 'play'
    | 'pause'
    | 'refresh'
    | 'plus'
    | 'trash'
    | 'copy'
    | 'check'
    | 'chevron-right'
    | 'chevron-down'
    | 'qr'
    | 'shield'
    | 'folder'
    | 'wifi'
    | 'network'
    | 'laptop'
    | 'tablet'
    | 'phone'
    | 'alert'
    | 'accessibility'
    | 'download'
    | 'power'
    | 'external'
    | 'x'
    | 'globe'
    | 'sliders'
    | 'sparkles'
    | 'link';

  let {
    name,
    size = 14,
    strokeWidth = 1.7,
    className = '',
  }: {
    name: IconName;
    size?: number;
    strokeWidth?: number;
    className?: string;
  } = $props();
</script>

<svg
  width={size}
  height={size}
  viewBox="0 0 24 24"
  fill="none"
  stroke="currentColor"
  stroke-width={strokeWidth}
  stroke-linecap="round"
  stroke-linejoin="round"
  class={className}
  aria-hidden="true"
>
  {#if name === 'play'}
    <polygon points="7 4.5 19.5 12 7 19.5 7 4.5" fill="currentColor" stroke="none" />
  {:else if name === 'pause'}
    <rect x="6.5" y="5" width="3.8" height="14" rx="1.2" fill="currentColor" stroke="none" />
    <rect x="13.7" y="5" width="3.8" height="14" rx="1.2" fill="currentColor" stroke="none" />
  {:else if name === 'refresh'}
    <path d="M20 11a8 8 0 1 0 2 5.3" />
    <path d="M20 4v7h-7" />
  {:else if name === 'plus'}
    <path d="M12 5v14M5 12h14" />
  {:else if name === 'trash'}
    <path d="M4 7h16M10 11v6M14 11v6M6 7l1 12a2 2 0 0 0 2 2h6a2 2 0 0 0 2-2l1-12M9 7V4a1 1 0 0 1 1-1h4a1 1 0 0 1 1 1v3" />
  {:else if name === 'copy'}
    <rect x="9" y="9" width="11" height="11" rx="2" />
    <path d="M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1" />
  {:else if name === 'check'}
    <path d="M5 12.5l4.5 4.5L19 7.5" />
  {:else if name === 'chevron-right'}
    <path d="M9 6l6 6-6 6" />
  {:else if name === 'chevron-down'}
    <path d="M6 9l6 6 6-6" />
  {:else if name === 'qr'}
    <rect x="3" y="3" width="7" height="7" rx="1.2" />
    <rect x="14" y="3" width="7" height="7" rx="1.2" />
    <rect x="3" y="14" width="7" height="7" rx="1.2" />
    <path d="M14 14h3v3h-3zM20 14v3M14 20h6M20 19v2" />
  {:else if name === 'shield'}
    <path d="M12 3l7 3v5.5c0 4.6-3 8.1-7 9.5-4-1.4-7-4.9-7-9.5V6l7-3z" />
    <path d="M9.5 12.2l1.8 1.8 3.6-3.8" />
  {:else if name === 'folder'}
    <path d="M3 7a2 2 0 0 1 2-2h4.2l2 2.2H19a2 2 0 0 1 2 2v7.8a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2V7z" />
  {:else if name === 'wifi'}
    <path d="M5 12.6a10 10 0 0 1 14 0" />
    <path d="M8.5 16a5.5 5.5 0 0 1 7 0" />
    <circle cx="12" cy="19.2" r="1.2" fill="currentColor" stroke="none" />
  {:else if name === 'network'}
    <circle cx="12" cy="5" r="2.2" />
    <circle cx="5.5" cy="18" r="2.2" />
    <circle cx="18.5" cy="18" r="2.2" />
    <path d="M10.9 7L6.7 16M13.1 7l4.2 9M7.7 18h8.6" />
  {:else if name === 'laptop'}
    <rect x="4" y="5" width="16" height="11" rx="1.8" />
    <path d="M2 19h20" />
  {:else if name === 'tablet'}
    <rect x="4" y="3" width="16" height="18" rx="2.2" />
    <path d="M11 17.5h2" />
  {:else if name === 'phone'}
    <rect x="6.5" y="2.5" width="11" height="19" rx="2.4" />
    <path d="M11 18h2" />
  {:else if name === 'alert'}
    <path d="M10.3 4.2L2.6 17.5A1.8 1.8 0 0 0 4.2 20h15.6a1.8 1.8 0 0 0 1.6-2.5L13.7 4.2a1.9 1.9 0 0 0-3.4 0z" />
    <path d="M12 9.5v4.5M12 17h.01" />
  {:else if name === 'accessibility'}
    <circle cx="12" cy="5" r="1.8" />
    <path d="M5 9.5h14M12 9.5v4.5m0 0l-3 5.5m3-5.5l3 5.5" />
  {:else if name === 'download'}
    <path d="M12 4v11M8 11.5l4 4 4-4M4 19h16" />
  {:else if name === 'power'}
    <path d="M12 3v8M6.8 6.4a8 8 0 1 0 10.4 0" />
  {:else if name === 'external'}
    <path d="M14 5h5v5M19 5l-8 8M10 6H6a2 2 0 0 0-2 2v10a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2v-4" />
  {:else if name === 'x'}
    <path d="M6 6l12 12M18 6L6 18" />
  {:else if name === 'globe'}
    <circle cx="12" cy="12" r="9" />
    <path d="M3 12h18M12 3a13 13 0 0 1 0 18M12 3a13 13 0 0 0 0 18" />
  {:else if name === 'sliders'}
    <path d="M4 7h10M18 7h2M4 17h4M12 17h8" />
    <circle cx="16" cy="7" r="2" />
    <circle cx="10" cy="17" r="2" />
  {:else if name === 'sparkles'}
    <path d="M12 3l1.7 5.3L19 10l-5.3 1.7L12 17l-1.7-5.3L5 10l5.3-1.7L12 3z" />
  {:else if name === 'link'}
    <path d="M10 14a4.5 4.5 0 0 1 0-6.4l2.2-2.2a4.5 4.5 0 0 1 6.4 6.4l-1.4 1.4" />
    <path d="M14 10a4.5 4.5 0 0 1 0 6.4l-2.2 2.2a4.5 4.5 0 0 1-6.4-6.4l1.4-1.4" />
  {/if}
</svg>
