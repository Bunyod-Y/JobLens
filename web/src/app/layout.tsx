import type { Metadata } from "next";
import Link from "next/link";
import { Suspense } from "react";
import { Analytics } from "@vercel/analytics/next";
import { ConnectedNavigation, Navigation } from "@/components/navigation";
import "@fontsource-variable/manrope";
import "./globals.css";

export const metadata: Metadata = {
  metadataBase: new URL("https://joblens.online"),
  title: { default: "JobLens | Data Engineering Jobs in the UK & Europe", template: "%s | JobLens" },
  description: "JobLens is a data-career discovery platform in development, starting with Data Engineer roles in the United Kingdom and planned European coverage.",
  openGraph: {
    type: "website",
    siteName: "JobLens",
    locale: "en_GB",
    title: "JobLens | Data Engineering Jobs in the UK & Europe",
    description: "Explore the JobLens data-career platform preview and our planned UK and European coverage.",
  },
  twitter: { card: "summary" },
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
