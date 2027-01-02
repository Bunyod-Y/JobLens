import type { Metadata } from "next";
import { contactHref, site } from "@/lib/site";

export const metadata: Metadata = {
  title: "Privacy",
  alternates: { canonical: "/privacy" },
  description: "Which data JobLens and its host process when you visit, and how to contact the operator.",
};

export default function Privacy() {
  const href = contactHref(site.contact);
  return (
    <div className="shell content-page">
      <h1>Privacy</h1>
      <p className="page-intro">JobLens has no accounts, no advertising, no analytics and sets no cookies.</p>
      <section className="prose-section">
        <h2>Who runs JobLens</h2>
        <p>{site.operator}, a private person{site.country && ` based in ${site.country}`}, runs JobLens as a non-commercial open-source project and is responsible for how this site uses your data.</p>
        {href
          ? <p>Private contact: <a className="text-link contact-link" href={href}>{site.contact}</a></p>
          : <p><strong>No contact address is set. This preview must not be published.</strong></p>}
      </section>
      <section className="prose-section">
        <h2>What happens when you visit</h2>
        <p>Your browser requests pages from Vercel Inc. in the United States, which hosts JobLens. With each request Vercel receives your IP address, the time, the requested address and technical details of your browser. The requested address can include the role, country, skills and keywords you searched for.</p>
        <p>This is needed to deliver the site and keep it secure. The legal basis under the UK GDPR and EU GDPR is the legitimate interest in running a working and safe site.</p>
        <p>JobLens keeps no copy of this data and does not use it to identify you. The operator can see technical logs in the hosting account for up to one hour. For its own records Vercel is itself responsible and decides how long it keeps them.</p>
        <p>Your data is processed in the United States and possibly other countries. Vercel states that it is certified under the EU-U.S. Data Privacy Framework and its UK Extension, and that it uses standard contractual clauses or other legal mechanisms where required. Details are in the <a className="text-link" href="https://vercel.com/legal/privacy-policy">Vercel privacy policy</a>.</p>
      </section>
      <section className="prose-section">
        <h2>What stays in your browser</h2>
        <p>Filtering runs on your device. Your filters are part of the page address, so they can still reach Vercel, for example when you reload the page or open a shared link. While the Jobs page is open, it asks this site every five minutes whether new listings exist.</p>
        <p>JobLens stores nothing in your browser apart from its normal cache of page files. During an attack, Vercel may check your browser before it shows the site and remember the result for about an hour.</p>
      </section>
      <section className="prose-section">
        <h2>Links to other sites</h2>
        <p>Links to GitHub and other sites lead away from JobLens. Their own privacy rules apply there.</p>
      </section>
      <section className="prose-section">
        <h2>Your rights</h2>
        <p><strong>You have the right to object at any time,</strong> for reasons arising from your situation, to the use of your data that is based on legitimate interest.</p>
        <p>You can also ask for access to your data, its correction or deletion, and a limit on its use. Write to the contact above. Your message passes through the provider of that address. It is used only to answer you and kept only as long as that needs, which is also a legitimate interest.</p>
        <p>If you are unhappy with how your data is handled, you can complain to the operator at the contact above. You can also complain to a data protection authority: in the United Kingdom the <a className="text-link" href="https://ico.org.uk/make-a-complaint/">Information Commission (ICO)</a>, in the European Union the authority of your country.</p>
      </section>
      <p>Last updated <time dateTime={site.privacyUpdated}>{site.privacyUpdated}</time></p>
    </div>
  );
}
