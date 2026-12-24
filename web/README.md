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
