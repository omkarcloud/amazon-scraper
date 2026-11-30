$ErrorActionPreference='Stop'
Set-Location $PSScriptRoot
$work=Join-Path $env:LOCALAPPDATA 'Amazon_eBay_UK_Manager'
if (!(Test-Path "$work\.git")) {
 git clone https://github.com/Publichealthintelligence/amazon-scraper.git $work
 if ($LASTEXITCODE -ne 0) { throw 'Clone failed' }
 git -C $work checkout --detach d0a3e9b55349886654aad3a6ca62f4029569966c
 if ($LASTEXITCODE -ne 0) { throw 'Checkout failed' }
}
if (!(Test-Path "$work\.venv\Scripts\python.exe")) { python -m venv "$work\.venv" }
$py="$work\.venv\Scripts\python.exe"
Copy-Item "$PSScriptRoot\manager.py" "$work\manager.py" -Force
Copy-Item "$PSScriptRoot\manager.html" "$work\manager.html" -Force
& $py -m pip install -r "$work\requirements.txt"
if ($LASTEXITCODE -ne 0) { throw 'Dependency installation failed' }
if (!$env:EBAY_CLIENT_ID) { $env:EBAY_CLIENT_ID=Read-Host 'eBay Production App ID' }
if (!$env:EBAY_CLIENT_SECRET) { $s=Read-Host 'eBay Production Cert ID' -AsSecureString; $env:EBAY_CLIENT_SECRET=[System.Net.NetworkCredential]::new('', $s).Password }
$env:PYTHONUTF8='1'
Set-Location $work
& $py manager.py
