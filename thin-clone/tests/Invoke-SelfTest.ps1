<#
    Self-tests for the parts of SqlThinClone that need no SQL Server and no Windows disks:
    naming, quoting, file layout, T-SQL and diskpart text, the catalog, and the dry-run guarantee.
    Runs on Windows PowerShell 5.1 or PowerShell 7 on any OS, with no extra modules.

        pwsh -NoProfile -File .\tests\Invoke-SelfTest.ps1
#>
$ErrorActionPreference = 'Stop'
$modulePath = Join-Path $PSScriptRoot '..\SqlThinClone\SqlThinClone.psd1'
$module = Import-Module $modulePath -Force -PassThru

$results = & $module {
    $script:fails = 0
    $script:passes = 0
    function Check([string]$Name, [scriptblock]$Test) {
        try {
            if (& $Test) { $script:passes++; Write-Host "  pass  $Name" -ForegroundColor Green }
            else { $script:fails++; Write-Host "  FAIL  $Name" -ForegroundColor Red }
        }
        catch { $script:fails++; Write-Host "  FAIL  $Name ($($_.Exception.Message))" -ForegroundColor Red }
    }
    function Throws([scriptblock]$Block) { try { & $Block; $false } catch { $true } }

    Write-Host 'Names and quoting'
    Check 'accepts dev_alice' { Test-TcName 'dev_alice' }
    Check 'rejects a leading digit' { -not (Test-TcName '1dev') }
    Check 'rejects a bracket' { -not (Test-TcName 'a]b') }
    Check 'rejects a space' { -not (Test-TcName 'dev alice') }
    Check 'rejects an empty name' { -not (Test-TcName '') }
    Check 'quotes ] in identifiers' { (ConvertTo-TcQuotedName 'a]b') -eq '[a]]b]' }
    Check "escapes ' in strings" { (ConvertTo-TcSqlString "O'Brien") -eq "N'O''Brien'" }

    Write-Host 'File layout'
    $fileList = @(
        [pscustomobject]@{ FileId = 2; LogicalName = 'AW_log'; Type = 'L'; PhysicalName = 'C:\Program Files\MSSQL16.MSSQLSERVER\MSSQL\DATA\AW_log.ldf'; Size = 1GB }
        [pscustomobject]@{ FileId = 1; LogicalName = 'AW'; Type = 'D'; PhysicalName = 'C:\Program Files\MSSQL16.MSSQLSERVER\MSSQL\DATA\AW.mdf'; Size = 2GB }
        [pscustomobject]@{ FileId = 3; LogicalName = 'AW data 2'; Type = 'D'; PhysicalName = 'D:\MSSQL16.MSSQLSERVER\Data\NoExtension'; Size = 512MB }
    )
    $layout = @(ConvertTo-TcFileLayout $fileList)
    Check 'orders files by FileId' { ($layout.FileId -join ',') -eq '1,2,3' }
    Check 'keeps the original extensions' { $layout[0].FileName -eq 'AW.mdf' -and $layout[1].FileName -eq 'AW_log.ldf' }
    Check 'adds .ndf when a secondary file has no extension' { $layout[2].FileName -eq 'AW_data_2.ndf' }
    Check 'ignores dots in folder names' { $layout[2].FileName -notmatch 'MSSQL' }
    Check 'rejects FILESTREAM files' {
        Throws { ConvertTo-TcFileLayout @([pscustomobject]@{ FileId = 1; LogicalName = 'fs'; Type = 'S'; PhysicalName = 'C:\fs'; Size = 0 }) }
    }
    Check 'rejects two names that map to one file' {
        Throws { ConvertTo-TcFileLayout @(
                [pscustomobject]@{ FileId = 1; LogicalName = 'a b'; Type = 'D'; PhysicalName = 'C:\x.mdf'; Size = 1 }
                [pscustomobject]@{ FileId = 2; LogicalName = 'a_b'; Type = 'D'; PhysicalName = 'C:\y.mdf'; Size = 1 }
                [pscustomobject]@{ FileId = 3; LogicalName = 'log'; Type = 'L'; PhysicalName = 'C:\l.ldf'; Size = 1 }) }
    }
    Check 'rejects a file list with no log' {
        Throws { ConvertTo-TcFileLayout @([pscustomobject]@{ FileId = 1; LogicalName = 'a'; Type = 'D'; PhysicalName = 'C:\a.mdf'; Size = 1 }) }
    }

    Write-Host 'Image size'
    Check 'leaves room for clones: 3.5 GB database -> 17,408 MB' { (Get-TcImageMaximumMB -Layout $layout) -eq 17408 }
    Check 'never goes below 10,240 MB plus room' { (Get-TcImageMaximumMB -Layout @([pscustomobject]@{ SizeBytes = 1MB })) -eq 10242 }
    Check 'honours -MaximumSizeGB' { (Get-TcImageMaximumMB -Layout $layout -MaximumSizeGB 50) -eq 51200 }

    Write-Host 'T-SQL and diskpart text'
    $folder = Join-Path ([IO.Path]::GetTempPath()) 'db'
    $restore = Get-TcRestoreSql -Database '__thinclone_image_AW' -BackupPath "D:\Backups\AW's.bak" -Layout $layout -DbFolder $folder
    Check 'restore moves every file' { ([regex]::Matches($restore, 'MOVE ')).Count -eq 3 }
    Check 'restore escapes the backup path' { $restore -like "*N'D:\Backups\AW''s.bak'*" }
    Check 'restore recovers the database' { $restore -like '*, RECOVERY, STATS = 10;' }
    $attach = Get-TcAttachSql -Database 'dev_alice' -Layout $layout -DbFolder $folder
    Check 'attach lists the primary file first' { $attach -match "^CREATE DATABASE \[dev_alice\] ON \(FILENAME = N'[^']*AW\.mdf'\)" }
    Check 'attach puts the log under LOG ON' { $attach -match "LOG ON \(FILENAME = N'[^']*AW_log\.ldf'\) FOR ATTACH;$" }
    Check 'attach keeps the secondary file in ON' { $attach -match "AW\.mdf'\), \(FILENAME = N'[^']*AW_data_2\.ndf'\) LOG ON" }
    $detach = Get-TcDetachSql 'dev]x'
    Check 'detach quotes the name and checks it exists' { $detach.StartsWith("IF DB_ID(N'dev]x') IS NOT NULL") -and $detach.Contains('ALTER DATABASE [dev]]x] SET SINGLE_USER') }
    Check 'base disk line' { (New-TcDiskpartLine -Kind Base -Path 'C:\i\AW.vhdx' -MaximumMB 17408) -eq 'create vdisk file="C:\i\AW.vhdx" maximum=17408 type=expandable' }
    Check 'differencing disk line' { (New-TcDiskpartLine -Kind Child -Path 'C:\c\x.vhdx' -ParentPath 'C:\i\AW.vhdx') -eq 'create vdisk file="C:\c\x.vhdx" parent="C:\i\AW.vhdx"' }
    Check 'splits scripts on GO lines' { (Split-TcSqlBatches "UPDATE a SET b = 1;`nGO`nUPDATE c SET d = 2;`n go `n").Count -eq 2 }
    Check 'does not split on words containing GO' { (Split-TcSqlBatches "SELECT 'GOOD';`nSELECT 1 AS GOAL;").Count -eq 1 }

    Write-Host 'Catalog'
    $root = Join-Path ([IO.Path]::GetTempPath()) ('thinclone-test-' + [guid]::NewGuid())
    try {
        $empty = Read-TcCatalog $root
        Check 'a missing catalog reads as empty' { @($empty.Images).Count -eq 0 -and @($empty.Clones).Count -eq 0 }
        $empty.Images = @($empty.Images) + [pscustomobject]@{ Name = 'AW'; VhdPath = 'x'; Files = $layout }
        $empty.Clones = @($empty.Clones) + [pscustomobject]@{ Name = 'dev_alice'; Image = 'AW' }
        Save-TcCatalog $empty $root
        $back = Read-TcCatalog $root
        Check 'one image and one clone round-trip' { @($back.Images).Count -eq 1 -and @($back.Clones).Count -eq 1 }
        Check 'the file layout round-trips' { @($back.Images[0].Files).Count -eq 3 -and $back.Images[0].Files[2].FileName -eq 'AW_data_2.ndf' }
        Check 'no temporary file is left behind' { -not (Test-Path (Join-Path $root 'catalog.json.tmp')) }
    }
    finally { Remove-Item -LiteralPath $root -Recurse -Force -ErrorAction SilentlyContinue }

    Write-Host 'Delete guard'
    $base = Join-Path ([IO.Path]::GetTempPath()) 'tc'
    Check 'allows a file inside the clones folder' { Test-TcUnderFolder -Path (Join-Path (Join-Path $base 'clones') 'a.vhdx') -Folder (Join-Path $base 'clones') }
    Check 'refuses a file outside it' { -not (Test-TcUnderFolder -Path (Join-Path $base 'other.vhdx') -Folder (Join-Path $base 'clones')) }
    Check 'refuses a sibling folder with the same prefix' { -not (Test-TcUnderFolder -Path (Join-Path (Join-Path $base 'clones2') 'a.vhdx') -Folder (Join-Path $base 'clones')) }
    Check 'refuses a path that climbs out with ..' { -not (Test-TcUnderFolder -Path (Join-Path $base 'clones/../secret.vhdx') -Folder (Join-Path $base 'clones')) }

    Write-Host 'Service identities'
    Check 'default instance maps to NT SERVICE\MSSQLSERVER' { (ConvertTo-TcServiceSidName 'SQL Server (MSSQLSERVER)') -eq 'NT SERVICE\MSSQLSERVER' }
    Check 'named instance maps to NT SERVICE\MSSQL$DEV' { (ConvertTo-TcServiceSidName 'SQL Server (DEV)') -eq 'NT SERVICE\MSSQL$DEV' }
    Check 'an unreadable service name throws' { Throws { ConvertTo-TcServiceSidName 'SQL Server' } }
    Check 'the grant preview names every account' { $g = Format-TcGrant 'C:\x.vhdx' @('RAF\gmsa$', 'NT SERVICE\MSSQLSERVER'); $g.Contains('/grant "RAF\gmsa$:F"') -and $g.Contains('/grant "NT SERVICE\MSSQLSERVER:F"') }

    Write-Host 'Dry run'
    $state = @{ Ran = 0 }
    $planSteps = @(New-TcStep 'touch' '' { $state.Ran++ })
    Invoke-TcPlan -TcSteps $planSteps -TcTitle 'dry' 6>$null
    Check 'a dry run runs no step' { $state.Ran -eq 0 }
    Invoke-TcPlan -TcSteps $planSteps -TcExecute -TcTitle 'live' 6>$null
    Check '-Execute runs each step once' { $state.Ran -eq 1 }
    Check 'a failing step stops the plan' {
        $order = @{ After = $false }
        $bad = @((New-TcStep 'fail' '' { throw 'boom' }), (New-TcStep 'after' '' { $order.After = $true }))
        (Throws { Invoke-TcPlan -TcSteps $bad -TcExecute -TcTitle 'x' 6>$null }) -and -not $order.After
    }

    Write-Host 'Remove commands, on dummy files'
    $root = Join-Path ([IO.Path]::GetTempPath()) ('thinclone-test-' + [guid]::NewGuid())
    try {
        $imgDir = Join-Path $root 'images'
        New-Item -ItemType Directory -Path $imgDir -Force | Out-Null
        $imgFile = Join-Path $imgDir 'AW.vhdx'
        Set-Content -LiteralPath $imgFile -Value 'dummy image'
        Set-ItemProperty -LiteralPath $imgFile -Name IsReadOnly -Value $true
        $outside = Join-Path $root 'precious.vhdx'
        Set-Content -LiteralPath $outside -Value 'not ours'
        $cat = [pscustomobject]@{
            Images = @([pscustomobject]@{ Name = 'AW'; VhdPath = $imgFile; Files = $layout })
            Clones = @(
                [pscustomobject]@{ Name = 'dev_alice'; Image = 'AW'; VhdPath = (Join-Path (Join-Path $root 'clones') 'dev_alice.vhdx'); MountPath = 'm'; SqlInstance = '.'; Database = 'dev_alice' }
                [pscustomobject]@{ Name = 'tampered'; Image = 'AW'; VhdPath = $outside; MountPath = 'm'; SqlInstance = '.'; Database = 'tampered' }
            )
        }
        Save-TcCatalog $cat $root

        Check 'image removal refuses while clones depend on it' { Throws { Remove-SqlThinCloneImage -Name AW -Root $root -Execute 6>$null } }
        Check 'the image file is still there' { Test-Path -LiteralPath $imgFile }
        Check 'clone removal refuses a catalog path outside the clones folder' { Throws { Remove-SqlThinClone -Name tampered -Root $root -Execute 6>$null } }
        Check 'the outside file is still there' { Test-Path -LiteralPath $outside }
        Check 'removing an unknown clone is refused' { Throws { Remove-SqlThinClone -Name nobody -Root $root -Execute 6>$null } }

        $cat.Clones = @(); Save-TcCatalog $cat $root
        Remove-SqlThinCloneImage -Name AW -Root $root 6>$null
        Check 'a dry-run image removal keeps the file and the catalog entry' { (Test-Path -LiteralPath $imgFile) -and @((Read-TcCatalog $root).Images).Count -eq 1 }
        Remove-SqlThinCloneImage -Name AW -Root $root -Execute 6>$null
        Check 'with -Execute the read-only image is deleted' { -not (Test-Path -LiteralPath $imgFile) }
        Check 'and leaves the catalog empty' { @((Read-TcCatalog $root).Images).Count -eq 0 }
        Check 'and touches nothing else' { Test-Path -LiteralPath $outside }
    }
    finally {
        Get-ChildItem -LiteralPath $root -Recurse -File -ErrorAction SilentlyContinue | ForEach-Object { $_.IsReadOnly = $false }
        Remove-Item -LiteralPath $root -Recurse -Force -ErrorAction SilentlyContinue
    }

    [pscustomobject]@{ Passed = $script:passes; Failed = $script:fails }
}

Write-Host ''
Write-Host ("{0} passed, {1} failed" -f $results.Passed, $results.Failed)
if ($results.Failed) { exit 1 }
