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
        sp: {
          canvas: "#070B14",
          surface: "#0E1628",
          elevated: "#16213A",
          border: "#1F2D4A",
          "border-active": "#2E4470",
          primary: "#2563EB",
          electric: "#38BDF8",
          healthy: "#10B981",
          warning: "#F59E0B",
          critical: "#EF4444",
          migrating: "#818CF8",
          text: "#F1F5F9",
          "text-secondary": "#94A3B8",
          "text-muted": "#64748B",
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
