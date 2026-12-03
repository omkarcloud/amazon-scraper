$ErrorActionPreference='Stop'
Set-Location $PSScriptRoot
if ([string]::IsNullOrWhiteSpace($env:LOCALAPPDATA)) { throw 'LOCALAPPDATA is required.' }
Get-Command python -ErrorAction Stop | Out-Null
$listener=Get-NetTCPConnection -LocalPort 8001 -State Listen -ErrorAction SilentlyContinue
if ($listener) { throw 'Port 8001 is already in use. Close the previous manager server before launching again.' }
$pin='d0a3e9b55349886654aad3a6ca62f4029569966c'
$bundle=Join-Path $PSScriptRoot 'bundled-runtime'
if (Test-Path -LiteralPath $bundle) {
 & python -B "$PSScriptRoot\manager_runtime.py" --verify-release "$PSScriptRoot"
 if ($LASTEXITCODE -ne 0) { throw 'Release verification failed. Obtain a fresh package.' }
 $release=Get-Content -LiteralPath "$PSScriptRoot\release-manifest.json" -Raw | ConvertFrom-Json
 $work=Join-Path $env:LOCALAPPDATA ('Amazon_eBay_UK_Manager_Release_Runtime_'+$release.source_commit)
 New-Item -ItemType Directory -Path $work -Force | Out-Null
 Copy-Item "$bundle\*" $work -Recurse -Force
} else {
 Get-Command git -ErrorAction Stop | Out-Null
 $work=Join-Path $env:LOCALAPPDATA 'Amazon_eBay_UK_Manager_Independent_Runtime'
 if (!(Test-Path "$work\.git")) {
  if (Test-Path $work) { throw 'Runtime directory exists but is not a Git checkout. Inspect it before reinstalling.' }
  git clone https://github.com/Publichealthintelligence/Amazon_eBay_UK_Manager.git $work
  if ($LASTEXITCODE -ne 0) { throw 'Clone failed' }
  git -C $work checkout --detach $pin
  if ($LASTEXITCODE -ne 0) { throw 'Checkout failed' }
 }
 $actual=git -C $work rev-parse HEAD
 if ($LASTEXITCODE -ne 0 -or $actual -ne $pin) { throw 'Unexpected scraper runtime revision. Inspect the checkout; it has not been reset.' }
}
if (!(Test-Path "$work\.venv\Scripts\python.exe")) {
 python -m venv "$work\.venv"
 if ($LASTEXITCODE -ne 0) { throw 'Virtual environment creation failed' }
}
$py="$work\.venv\Scripts\python.exe"
Copy-Item "$PSScriptRoot\product_mapping.py" "$work\product_mapping.py" -Force
Copy-Item "$PSScriptRoot\supplier_rules.py" "$work\supplier_rules.py" -Force
Copy-Item "$PSScriptRoot\seller_validation.py" "$work\seller_validation.py" -Force
Copy-Item "$PSScriptRoot\seller_operations.py" "$work\seller_operations.py" -Force
Copy-Item "$PSScriptRoot\seller_oauth.py" "$work\seller_oauth.py" -Force
Copy-Item "$PSScriptRoot\manager.py" "$work\manager.py" -Force
Copy-Item "$PSScriptRoot\manager.html" "$work\manager.html" -Force
Copy-Item "$PSScriptRoot\manager_runtime.py" "$work\manager_runtime.py" -Force
Copy-Item "$PSScriptRoot\manager_background.py" "$work\manager_background.py" -Force
Copy-Item "$PSScriptRoot\runtime-requirements.txt" "$work\runtime-requirements.txt" -Force
& $py -B "$work\manager_runtime.py" --check-dependencies
if ($LASTEXITCODE -ne 0) {
 & $py -m pip install -r "$work\runtime-requirements.txt"
 if ($LASTEXITCODE -ne 0) { throw 'Pinned dependency installation failed' }
}
& $py -m pip check
if ($LASTEXITCODE -ne 0) { throw 'Dependency consistency check failed' }
$credentialDir=Join-Path $env:LOCALAPPDATA 'Amazon_eBay_UK_Manager_Config'
$credentialFile=Join-Path $credentialDir 'credentials.json'
if (!(Test-Path $credentialFile)) {
 New-Item -ItemType Directory -Path $credentialDir -Force | Out-Null
 Copy-Item "$PSScriptRoot\credentials.example.json" $credentialFile
 Start-Process notepad.exe -ArgumentList ('"' + $credentialFile + '"') -Wait
}
$config=Get-Content -LiteralPath $credentialFile -Raw -Encoding UTF8 | ConvertFrom-Json
foreach ($key in @('EBAY_CLIENT_ID','EBAY_CLIENT_SECRET','EBAY_RUNAME')) {
 $value=[string]$config.$key
 if ([string]::IsNullOrWhiteSpace($value) -or $value.StartsWith('YOUR_')) { throw "Fill $key in $credentialFile and launch again." }
 [Environment]::SetEnvironmentVariable($key,$value.Trim(),'Process')
}


$extensionDir=Join-Path $env:LOCALAPPDATA 'Amazon_eBay_UK_Manager_Browser_Extension'
New-Item -ItemType Directory -Path (Join-Path $extensionDir 'adapters') -Force | Out-Null
foreach ($name in @('manifest.json','core.js','transport.js','popup.html','popup.js','adapters/amazon.js','adapters/temu.js')) {
 Copy-Item -LiteralPath (Join-Path (Join-Path $PSScriptRoot 'BrowserExtension') $name) -Destination (Join-Path $extensionDir $name) -Force
}
Write-Host "Edge extension folder: $extensionDir (Load unpacked once per browser profile; reload after updates.)"
$env:PYTHONUTF8='1'
Set-Location $work
& $py -B manager_runtime.py --preflight
if ($LASTEXITCODE -ne 0) { throw 'Startup validation failed' }
& $py manager.py
if ($LASTEXITCODE -ne 0) { throw 'Manager stopped with an error. Review the console before restarting.' }
