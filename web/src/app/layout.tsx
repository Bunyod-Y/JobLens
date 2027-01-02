import type { Metadata } from "next";
import Link from "next/link";
import { Suspense } from "react";
import { Analytics } from "@vercel/analytics/next";
import { ConnectedNavigation, Navigation } from "@/components/navigation";
import "@fontsource-variable/manrope";
import "./globals.css";

export const metadata: Metadata = {
  title: { default: "JobLens | Find data jobs", template: "%s | JobLens" },
  description: "Explore data jobs by role, country, and skills, then visit the original listing.",
};

export default function RootLayout({ children }: { children: React.ReactNode }) {
  return (
    <html lang="en">
      <body>
        <a className="skip-link" href="#main-content">Skip to content</a>
        <Suspense fallback={<Navigation />}><ConnectedNavigation /></Suspense>
        <main id="main-content" tabIndex={-1}>{children}</main>
        <footer className="site-footer">
          <div className="shell footer-inner">
            <span className="footer-name">JobLens</span>
            <div className="footer-links">
              <Link href="/privacy" prefetch={false}>Privacy</Link>
              <Link href="/about" prefetch={false}>About the project <span aria-hidden="true">↗</span></Link>
            </div>
          </div>
        </footer>
        <Analytics />
      </body>
    </html>
  );
}
