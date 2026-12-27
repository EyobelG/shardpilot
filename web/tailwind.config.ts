import type { Config } from "tailwindcss";

const config: Config = {
  content: [
    "./src/pages/**/*.{js,ts,jsx,tsx,mdx}",
    "./src/components/**/*.{js,ts,jsx,tsx,mdx}",
    "./src/app/**/*.{js,ts,jsx,tsx,mdx}",
  ],
  theme: {
    extend: {
      colors: {
        // Instrument-panel palette: warm graphite bezel + aviation annunciator
        // colors (amber = active/caution, green = nominal, red = critical),
        // not the generic near-black + cyan-glow dashboard default.
        sp: {
          canvas: "#15171C",
          surface: "#1C1F26",
          elevated: "#262A32",
          border: "#33373F",
          "border-active": "#4A4E57",
          primary: "#FFB400",
          electric: "#FFB400",
          healthy: "#4C9A6A",
          warning: "#D99A3D",
          critical: "#E5484D",
          migrating: "#C98A3E",
          text: "#EDEAE2",
          "text-secondary": "#A8A296",
          "text-muted": "#6F6B62",
        },
      },
      fontFamily: {
        sans: ["var(--font-sans)", "-apple-system", "BlinkMacSystemFont", "system-ui", "sans-serif"],
        mono: ["var(--font-jetbrains)", "ui-monospace", "SFMono-Regular", "monospace"],
      },
    },
  },
  plugins: [],
};

export default config;
