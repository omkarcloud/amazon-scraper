# Amazon eBay UK Manager: Windows distribution

This branch contains only the standalone release package, based on the reviewed Windows release candidate 1.0.0 RC1. The Amazon Scraper master branch is unchanged.

## Installation

1. Download the ZIP of this branch and extract it to a permanent folder.
2. Install Python 3.12 with PATH enabled, and Microsoft Edge.
3. Open the Amazon_eBay_UK_Manager folder and double click Launch.bat. Do not add or edit files inside the verified package directory.
4. When Notepad prompts for configuration, enter your own eBay production application credentials (App ID, Cert ID, RuName), save, close Notepad, and launch again.
5. Open http://127.0.0.1:8001/manager and authorise your own seller account in the dashboard.

Git, Docker and access to the private development repository are not needed. Each Windows user has separate local business data and credentials. Read Amazon_eBay_UK_Manager/OPERATIONS.md before updating or restoring a backup. No public server hosting is supported. Use only authorised suppliers and comply with eBay policies. No user credentials or business records are distributed. Upstream licence: Amazon_eBay_UK_Manager/bundled-runtime/LICENSE.
