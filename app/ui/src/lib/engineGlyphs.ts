export interface EngineVisual {
  light: string;
  dark: string;
  kind: 'text' | 'svg';
  text?: string;
  paths?: string[];
  circle?: { cx: number; cy: number; r: number };
}

/**
 * Self-drawn minimalist geometric marks & recognition colors per 06-design-motion.md §2.2 & §6.1.
 * Strictly zero vendor logos.
 */
export const ENGINE_VISUALS: Record<string, EngineVisual> = {
  codex: {
    light: '#0B8F78',
    dark: '#3EDCBE',
    kind: 'text',
    text: '>_',
  },
  claude: {
    light: '#C25E3A',
    dark: '#E8926E',
    kind: 'svg',
    paths: [
      'M12 3v6',
      'M12 15v6',
      'M3 12h6',
      'M15 12h6',
      'M6 6l3.5 3.5',
      'M14.5 14.5L18 18',
      'M18 6l-3.5 3.5',
      'M9.5 14.5L6 18',
    ],
  },
  pi: {
    light: '#7A45E0',
    dark: '#B58CFF',
    kind: 'text',
    text: 'π',
  },
  dsh: {
    light: '#3157F0',
    dark: '#7F9BFF',
    kind: 'svg',
    circle: { cx: 12, cy: 12, r: 2.1 },
    paths: ['M7 7a7 7 0 0 0 0 10', 'M17 7a7 7 0 0 1 0 10'],
  },
  agy: {
    light: '#CF3D8E',
    dark: '#FF7AC6',
    kind: 'svg',
    paths: ['M5 15l7-8 7 8', 'M8 19h8'],
  },
  workbuddy: {
    light: '#0F7EA8',
    dark: '#5CC8F0',
    kind: 'svg',
    paths: ['M4 9h16v10H4z', 'M9 9V6h6v3', 'M9 13v2', 'M15 13v2'],
  },
  echo: {
    light: '#5A6475',
    dark: '#9BA3B4',
    kind: 'svg',
    paths: ['M4 12h3l2-5 4 10 2-5h5'],
  },
};

export function visualFor(id: string): EngineVisual {
  return (
    ENGINE_VISUALS[id] ?? {
      light: '#575D6B',
      dark: '#A6ABB8',
      kind: 'text',
      text: 'AI',
    }
  );
}

export function engineAccent(id: string, dark: boolean): string {
  const v = visualFor(id);
  return dark ? v.dark : v.light;
}
