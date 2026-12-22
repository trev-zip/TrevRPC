/** The theme.css tokens of the colors that the canvases draw with, by their names in a `Palette`. */
export const tokens = {
  background: "--color-background",
  surface: "--color-surface",
  sunken: "--color-sunken",
  foreground: "--color-foreground",
  foregroundSubtle: "--color-foreground-subtle",
  fill: "--color-fill",
  line: "--color-line",
  lineStrong: "--color-line-strong",
  mark: "--color-mark",
  message: "--color-message",
  messageEdge: "--color-message-edge",
  messageForeground: "--color-message-foreground",
  messageStale: "--color-message-stale",
  lost: "--color-lost",
  blocked: "--color-blocked",
} as const;

/** The theme's colors that the canvases draw with, read from theme.css's tokens. */
export type Palette = Record<keyof typeof tokens, string>;
