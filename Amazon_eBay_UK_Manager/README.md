# Amazon eBay UK Manager
Separate Windows application. Run Launch.bat from this folder. It clones the pinned Amazon scraper into a separate LocalAppData directory, installs dependencies and opens port 8001. The original source files are not modified. Production eBay credentials are entered locally. Database files stay local. Review all categories, conditions and attributes before listing. Live eBay credentials and Windows testing are required.

## Docker Compose Watch development

From the repository root, double click `Launch_Docker_Development.bat` with Docker Desktop running. The development dashboard uses http://127.0.0.1:8002/manager, simulated eBay and Amazon listings, a separate persistent SQLite volume and automatic file sync/restart. The Windows live dashboard remains on port 8001. See [Docker development instructions](../engineering/tasks/docker-development.md).

## Development and safe validation

The customised manager uses port 8001 and a local SQLite catalogue, whereas the root Docker configuration launches the original scraper on port 8000. The manager's Windows launcher prepares its environment and creates its database automatically when the application starts. Do not treat the root scraper container as a complete manager deployment.

Developers and coding agents should start with the repository [AGENTS.md](../AGENTS.md), the [engineering skill](../engineering/SKILL.md) and the [baseline audit](../engineering/audit.md).

From the repository root, run the dependency-free offline manager characterization tests:

```powershell
python -m unittest discover -s engineering/tests -p "test_*.py" -v
```

These tests import the pure domain modules, isolate selected functions, mock external responses and use temporary SQLite data. The architecture tests also verify launcher file copies and route ownership. They do not launch the manager, validate the graphical interface or contact a real eBay account. Full Windows and browser integration tests require a separate controlled environment. See the [release checklist](../engineering/release_checklist.md) and [coverage map](../engineering/coverage.md).

GitHub Actions is configured to run the offline tests for review-ready pull requests. It does not deploy anything, load account credentials or execute live commercial operations. Draft pull requests do not start the test job. Confirm available Actions minutes before marking a pull request ready if avoiding additional charges.

## Release candidate and local operation
See [local Windows release and operations](../engineering/tasks/production.md). A successful review-ready Windows workflow builds a private ZIP containing the pinned scraper and manager source, a release manifest and checksum. Existing checkout launches remain supported; packaged launches do not require Git access. The local manager readiness endpoint is http://127.0.0.1:8001/manager-health. Do not expose it publicly.

## Module layout
See [architecture and module responsibilities](../engineering/tasks/architecture.md). The Windows launcher copies the three pure domain modules alongside manager.py and the existing seller modules. No database migration or new runtime dependency is required.

## Temu browser extraction
Import Products uses the original Temu V3 browser extractor, reading window.rawData.store in a visible temporary Microsoft Edge session. No separate scraper, RapidAPI key or third-party service. Enter a product ID or full URL and select Get Live Data. If normal page access fails or Temu does not expose the expected page data, use Copy original Temu script or Download Temu script, run it on the opened Temu product page in Edge DevTools, and import the resulting JSON. The original script also exports CSV. UK GBP only. No automated challenge bypass or reuse of your personal browser profile. Verify supply permission, images, stock and shipping before publishing.

## Seller Hub draft creation (Sell Feed API)
Test Sell Feed (FX_LISTING) in Settings > API Access Centre using the existing seller OAuth inventory scope. In Products, open Seller Hub draft (Sell Feed API). Download the draft CSV for manual upload, or explicitly create a Seller Hub draft. The app records the task, submits only a Draft CSV, and can refresh the status and download the result. An accepted upload does not confirm creation. Complete item specifics and policies in Seller Hub. Check the actual Seller Hub drafts before submission and after reported success. One journal entry per SKU prevents blind repeat submissions and duplicate app publishing; reconcile any uncertain or failed task manually rather than deleting it or submitting again. Account access and actual FX_LISTING draft action support must be verified on a single real draft before relying on bulk use. No live test calls are made by CI.

## Portable Amazon and Temu browser extension
Run the BAT launcher. In Microsoft Edge open edge://extensions, turn on Developer mode, select Load unpacked and choose `%LOCALAPPDATA%\Amazon_eBay_UK_Manager_Browser_Extension`. Pin UK Supplier Product Extractor. Open an Amazon UK or Temu product in your own logged-in browser, click the extension, click Extract and send to app, then review and import in the manager. Each PC/browser profile installs once; reload extension after updates. No external provider, passwords or cookies requested. Existing scraper and manual JSON workflows remain. Temu new drafts default to supplier cost + £5 and quantity 3, limited by known stock; unavailable or missing price zero. No automatic publication. See engineering/tasks/browser-extension.md for adding suppliers and troubleshooting.
