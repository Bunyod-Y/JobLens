# JobLens local preview

Run from the JobLens repository in PowerShell with Node.js LTS.

```powershell
cd web
npm.cmd ci
npm.cmd run dev
```

Open [http://localhost:3000](http://localhost:3000) or use the port printed by Next.js. The preview includes Home, Jobs, How It Works, and About. The Jobs page displays the unpublished state until an approved snapshot is supplied. See the [public snapshot contract](../contracts/README.md) for data and source requirements.

## Sprint 1 checks

```powershell
npm.cmd run lint
npm.cmd run build
npx.cmd playwright install chromium
npm.cmd test
```

To use an installed Microsoft Edge instead of downloading Chromium, set `$env:JOBLENS_BROWSER_CHANNEL = "msedge"` before running the tests. The suite starts the production build on loopback port 3107. It checks keyboard navigation, responsive layouts, snapshot failures, saved filter state, and zero network requests during interactive filtering, sorting, and pagination. Use `npm.cmd test -- --trace on` to retain Playwright traces with a network log in the ignored `test-results/` directory.

## Release A: the public site without listings

The production branch on Vercel is `main`, the root directory is `web`. A production build there stops until these are set:

| What | Where |
| --- | --- |
| Country of the operator (set) | `country` in `src/lib/site.ts` |
| Origin and terms of `public/london.webp` (set) | `heroImageOrigin` in `src/lib/site.ts` |
| Private contact, a mail address or HTTPS page | Environment variable `SITE_CONTACT` on Vercel, Production only. Never commit it |
| No snapshot | `public/data` must not exist |
| System environment variables | "Enable access to System Environment Variables" must stay on in the Vercel project. Without it the check cannot run |

After a deployment check that `/data/current.json` answers 404 without a redirect, that Jobs says "No published listings yet", that `/privacy` shows country and contact, and that the site sets no cookies.

The privacy notice states facts that the operator has to keep true: no income from the site, the free Vercel plan (logs for one hour), and Vercel as the only host. Change the text together with these facts.
