# Public snapshot v1

The [JSON Schema](public-snapshot-v1.schema.json) is the export allowlist. The browser reader selects only the fields it uses and validates the version, file paths, byte sizes, SHA-256 checksums, source links, and agreement between listing rows and facet indexes.

| File | Contents |
| --- | --- |
| `/data/current.json` | Active `snapshot_id`, schema version, absolute same-origin manifest path, and UTC publication and expiry timestamps. |
| `/data/v/{snapshot_id}/manifest.json` | Matching version and publication time, explicitly approved sources, and jobs and facets descriptors. An optional coverage field describes permitted countries and roles. |
| `/data/v/{snapshot_id}/jobs.json` | Public card fields. Each row has a unique numeric `row_id` and `posting_key` in `source:country:id` form. |
| `/data/v/{snapshot_id}/facets.json` | Ordered options for role, country, work arrangement, and skills, each with a label and its ascending list of matching row IDs. |

Serve only approved exports under `/data`. **Never commit a snapshot:** the repository is public, and a listing in its history cannot be withdrawn. JSON at a public URL is readable in full. The publisher must validate files against the allowlist before placing them there. Keep credentials, raw source payloads, complete descriptions, salaries, and aggregate metrics out of this export.

## Source policy

Publish a source entry only when the project owner has documented permission for public redistribution of its listings and has verified its attribution requirements. Set `public_index` to `true`, provide a public attribution label and HTTPS site, and declare the HTTPS origins allowed for original listing links. Preserve permitted source-provided URLs, including authorized tracking parameters. The v1 reader blocks Adzuna and Remotive until their permissions and required attribution have been implemented.

The local preview ships without a current pointer. Test fixtures are served by Playwright interception and live under `web/tests/`.

## Freshness and recovery

Keep version folders immutable. Prepare and verify every file in a new version before switching `current.json`. A missing pointer shows the unpublished state. Missing, corrupt, or incompatible files show the unavailable state. A retry reads the pointer again and loads a complete valid version. The preview labels snapshots stale 24 hours after publication and hides cards at `expires_at`.
