/** Facts about the public site. The owner supplies what is still empty before a release. */
export const site = {
  operator: "Bunyod Yoqubov",
  /** Country the operator is based in, shown in the privacy notice. */
  country: "Uzbekistan",
  /** Mail address or HTTPS page for private messages. Set on the host, never commit it. */
  contact: (process.env.SITE_CONTACT ?? "").trim(),
  /** Who made public/london.webp and under which terms it is used. */
  heroImageOrigin: "Made with ChatGPT for JobLens, see docs/licensing.md",
  privacyUpdated: "2027-01-02",
};

export function contactHref(contact: string) {
  if (/^[^\s@<>"]+@[^\s@<>"]+\.[^\s@<>"]+$/.test(contact)) return `mailto:${contact}`;
  return /^https:\/\/[^\s<>"]+\.[^\s<>"]+$/.test(contact) ? contact : undefined;
}

/** What still forbids a public release. A production build on Vercel stops when this is not empty. */
export function releaseProblems(details: typeof site, hasDataFolder: boolean) {
  return [
    !details.country.trim() && "country in src/lib/site.ts is empty",
    !contactHref(details.contact) && "SITE_CONTACT is not a mail address or HTTPS page",
    !details.heroImageOrigin.trim() && "heroImageOrigin in src/lib/site.ts is empty",
    hasDataFolder && "public/data exists, but this release publishes no listings",
  ].filter((problem) => problem !== false);
}
