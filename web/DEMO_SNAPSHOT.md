# Demo snapshot delivery

The website can show only the generated `mock:GB:nightly-*` pilot from the private Databricks test pipeline. Cards are marked as demo and cannot be applied to. The real-source blocks and production build guard against `public/data` remain in place.

For the limited online demo, Vercel Global Config holds one `snapshot` item mapping the four `/data/...` paths to their exact JSON strings. Set `JOBLENS_DEMO_CONFIG_ID` and `JOBLENS_DEMO_CONFIG_TOKEN` (read-only token) in Vercel, never in Git. Missing configuration, an absent item, expiry, or failed validation cannot serve listings. The existing browser reader still checks the checksums and expiry. Each replace of the item is atomic; publishing a new demo item does not require redeployment. This bridge has a 128,000-byte demo ceiling and is not the production 2 MB object-store adapter.

The test-only nightly job still publishes to private Delta tables. An authorized exporter must read and verify the active four objects and replace the demo item; that automation is not part of this website release. No external job provider is enabled. No publishing credential is placed in the browser or repository.
