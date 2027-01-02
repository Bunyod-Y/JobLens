import { existsSync } from "node:fs";
import type { NextConfig } from "next";
import { releaseProblems, site } from "./src/lib/site";

// Vercel sets VERCEL_ENV. Local builds and previews are not stopped.
if (process.env.VERCEL_ENV === "production") {
  const problems = releaseProblems(site, existsSync("public/data"));
  if (problems.length > 0) throw new Error(`Not ready for a public release: ${problems.join("; ")}`);
}

const nextConfig: NextConfig = {
  /* config options here */
  cacheComponents: true,
  partialPrefetching: true,
  poweredByHeader: false,
  headers: async () => [
    {
      source: "/:path*",
      headers: [
        { key: "X-Content-Type-Options", value: "nosniff" },
        // Without the path: filters and keywords are part of the Jobs address.
        { key: "Referrer-Policy", value: "strict-origin" },
        { key: "Content-Security-Policy", value: "frame-ancestors 'none'" },
      ],
    },
  ],
  turbopack: {
    rules: {
      "*.css": {
        loaders: ["@tailwindcss/turbopack"],
        as: "*.css",
      },
    },
  },
};

export default nextConfig;
