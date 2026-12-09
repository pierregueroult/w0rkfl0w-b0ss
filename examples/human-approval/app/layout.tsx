import type { ReactNode } from "react";

export const metadata = { title: "Human approval - workflow-world-pgboss" };

export default function RootLayout({ children }: { children: ReactNode }) {
  return (
    <html lang="en">
      <body>{children}</body>
    </html>
  );
}
