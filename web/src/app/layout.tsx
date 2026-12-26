import type { Metadata } from "next";
import "./globals.css";

export const metadata: Metadata = {
  title: "ShardPilot — Predictive Database Infrastructure",
  description: "Intelligent. Distributed. Adaptive. Live shard topology, PAS forecasting, and zero-downtime migration console.",
};

export default function RootLayout({
  children,
}: Readonly<{
  children: React.ReactNode;
}>) {
  return (
    <html lang="en">
      <body className="font-sans antialiased bg-sp-canvas text-sp-text min-h-screen">
        {children}
      </body>
    </html>
  );
}
