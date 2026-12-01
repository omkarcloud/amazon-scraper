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
Copy-Item "$PSScriptRoot\seller_operations.py" "$work\seller_operations.py" -Force
Copy-Item "$PSScriptRoot\seller_oauth.py" "$work\seller_oauth.py" -Force
Copy-Item "$PSScriptRoot\manager.py" "$work\manager.py" -Force
$listener=Get-NetTCPConnection -LocalPort 8001 -State Listen -ErrorAction SilentlyContinue
if ($listener) { throw 'Port 8001 is already in use. Close the previous manager server before launching again.' }
Copy-Item "$PSScriptRoot\manager.html" "$work\manager.html" -Force
Write-Host "Frontend source: $PSScriptRoot\manager.html"
Write-Host "Frontend version: $([regex]::Match((Get-Content -LiteralPath "$work\manager.html" -Raw),'<title>(.*?)</title>').Groups[1].Value)"
& $py -m pip install -r "$work\requirements.txt"
if ($LASTEXITCODE -ne 0) { throw 'Dependency installation failed' }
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

Write-Host 'Live eBay API mode: no local database setup required.'
$env:PYTHONUTF8='1'
Set-Location $work
& $py -m pip install cryptography playwright
if ($LASTEXITCODE -ne 0) { throw "Callback dependency installation failed" }
& $py manager.py
