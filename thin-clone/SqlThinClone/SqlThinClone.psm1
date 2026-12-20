#Requires -Version 5.1
<#
    SqlThinClone: thin, writable copies of a SQL Server database in seconds.

    An image is a full copy of a database's files inside a VHDX virtual disk, written once and then
    marked read-only. A clone is a differencing VHDX whose parent is the image: it stores only the
    pages the clone changes, so it starts at a few megabytes. The clone's disk is mounted to a folder
    and its database attached with CREATE DATABASE ... FOR ATTACH.

    Everything that changes something is dry-run by default. Each command prints the steps it would
    take (with the exact T-SQL and diskpart commands) and does nothing until you add -Execute.
#>
Set-StrictMode -Version Latest

$script:DefaultRoot = 'C:\SqlThinClone'

#region Naming, quoting and paths ---------------------------------------------------------------

function Test-TcName {
    param([Parameter(Mandatory)][AllowEmptyString()][string]$Name)
    return ($Name -match '^[A-Za-z][A-Za-z0-9_]{0,99}$')
}

function Assert-TcName {
    param([string]$Name, [string]$What)
    if (-not (Test-TcName $Name)) {
        throw "$What '$Name' is not valid. Use a letter followed by up to 99 letters, digits or underscores."
    }
}

function ConvertTo-TcQuotedName {
    param([Parameter(Mandatory)][string]$Name)
    '[' + $Name.Replace(']', ']]') + ']'
}

function ConvertTo-TcSqlString {
    param([Parameter(Mandatory)][AllowEmptyString()][string]$Value)
    "N'" + $Value.Replace("'", "''") + "'"
}

function Get-TcPaths {
    param(
        [Parameter(Mandatory)][string]$Root,
        [Parameter(Mandatory)][string]$Name,
        [Parameter(Mandatory)][ValidateSet('Image', 'Clone')][string]$Kind
    )
    $vhdFolder = if ($Kind -eq 'Image') { 'images' } else { 'clones' }
    $mountName = if ($Kind -eq 'Image') { "_image_$Name" } else { $Name }
    $mount = Join-Path (Join-Path $Root 'mounts') $mountName
    [pscustomobject]@{
        VhdFolder = Join-Path $Root $vhdFolder
        Vhd       = Join-Path (Join-Path $Root $vhdFolder) "$Name.vhdx"
        Mount     = $mount
        DbFolder  = Join-Path $mount 'db'
    }
}

function Test-TcUnderFolder {
    # True when Path sits inside Folder. Guards every delete against a hand-edited catalog.
    param([Parameter(Mandatory)][string]$Path, [Parameter(Mandatory)][string]$Folder)
    $sep = [IO.Path]::DirectorySeparatorChar
    $full = [IO.Path]::GetFullPath($Path)
    $base = [IO.Path]::GetFullPath($Folder).TrimEnd($sep, '\', '/') + $sep
    return $full.StartsWith($base, [StringComparison]::OrdinalIgnoreCase)
}

#endregion

#region Database file layout and T-SQL ----------------------------------------------------------

function ConvertTo-TcFileLayout {
    # Turns RESTORE FILELISTONLY rows into the file names the image and every clone will use.
    param([Parameter(Mandatory)][object[]]$FileList)
    $layout = foreach ($f in ($FileList | Sort-Object { [int]$_.FileId })) {
        $type = [string]$f.Type
        if ($type -notin 'D', 'L') {
            throw "File '$($f.LogicalName)' is type '$type' (FILESTREAM or full-text). This version supports data (D) and log (L) files only."
        }
        $ext = [IO.Path]::GetExtension(([string]$f.PhysicalName).Replace('\', '/'))
        if (-not $ext) {
            $ext = if ($type -eq 'L') { '.ldf' } elseif ([int]$f.FileId -eq 1) { '.mdf' } else { '.ndf' }
        }
        $safe = ([string]$f.LogicalName) -replace '[^A-Za-z0-9_.-]', '_'
        [pscustomobject]@{
            FileId      = [int]$f.FileId
            LogicalName = [string]$f.LogicalName
            Type        = $type
            SizeBytes   = [int64]$f.Size
            FileName    = "$safe$ext"
        }
    }
    $layout = @($layout)
    $clash = @($layout | Group-Object FileName | Where-Object Count -gt 1)
    if ($clash.Count) {
        throw "Two or more logical file names map to the same file name: $(($clash.Name) -join ', ')."
    }
    if (-not @($layout | Where-Object Type -eq 'L').Count) { throw 'The backup lists no log file.' }
    $layout
}

function Get-TcImageMaximumMB {
    # A differencing disk can never grow past its parent's maximum size, so the image is created
    # with room for clones to write: twice the database size plus 10 GB. The disk is expandable,
    # so the unused space costs nothing.
    param([Parameter(Mandatory)][object[]]$Layout, [int]$MaximumSizeGB = 0)
    if ($MaximumSizeGB -gt 0) { return [int64]$MaximumSizeGB * 1024 }
    $bytes = [int64](($Layout | Measure-Object -Property SizeBytes -Sum).Sum)
    $mb = [int64][math]::Ceiling($bytes / 1MB)
    [int64][math]::Max(10240, $mb * 2 + 10240)
}

function Get-TcRestoreSql {
    param([string]$Database, [string]$BackupPath, [object[]]$Layout, [string]$DbFolder)
    $moves = foreach ($f in $Layout) {
        'MOVE {0} TO {1}' -f (ConvertTo-TcSqlString $f.LogicalName), (ConvertTo-TcSqlString (Join-Path $DbFolder $f.FileName))
    }
    'RESTORE DATABASE {0} FROM DISK = {1} WITH {2}, RECOVERY, STATS = 10;' -f `
        (ConvertTo-TcQuotedName $Database), (ConvertTo-TcSqlString $BackupPath), ($moves -join ', ')
}

function Get-TcAttachSql {
    param([string]$Database, [object[]]$Layout, [string]$DbFolder)
    $spec = { param($f) '(FILENAME = {0})' -f (ConvertTo-TcSqlString (Join-Path $DbFolder $f.FileName)) }
    $data = foreach ($f in ($Layout | Where-Object Type -eq 'D' | Sort-Object FileId)) { & $spec $f }
    $log = foreach ($f in ($Layout | Where-Object Type -eq 'L' | Sort-Object FileId)) { & $spec $f }
    'CREATE DATABASE {0} ON {1} LOG ON {2} FOR ATTACH;' -f (ConvertTo-TcQuotedName $Database), (@($data) -join ', '), (@($log) -join ', ')
}

function Get-TcDetachSql {
    param([string]$Database)
    $q = ConvertTo-TcQuotedName $Database
    $s = ConvertTo-TcSqlString $Database
    "IF DB_ID($s) IS NOT NULL BEGIN ALTER DATABASE $q SET SINGLE_USER WITH ROLLBACK IMMEDIATE; EXEC sp_detach_db @dbname = $s, @skipchecks = 'true'; END;"
}

function Split-TcSqlBatches {
    # Splits a script on GO lines, as sqlcmd does, because SqlClient cannot run GO.
    param([Parameter(Mandatory)][AllowEmptyString()][string]$Script)
    # The leading comma stops PowerShell unrolling a one-batch result into a bare string.
    , @($Script -split '(?im)^[ \t]*GO[ \t]*$' | Where-Object { $_.Trim() })
}

#endregion

#region diskpart, disks and folders (Windows only) ---------------------------------------------

function New-TcDiskpartLine {
    param(
        [Parameter(Mandatory)][ValidateSet('Base', 'Child')][string]$Kind,
        [Parameter(Mandatory)][string]$Path,
        [string]$ParentPath,
        [int64]$MaximumMB
    )
    if ($Kind -eq 'Base') { "create vdisk file=`"$Path`" maximum=$MaximumMB type=expandable" }
    else { "create vdisk file=`"$Path`" parent=`"$ParentPath`"" }
}

function Invoke-TcDiskpart {
    param([Parameter(Mandatory)][string[]]$Lines)
    $file = [IO.Path]::GetTempFileName()
    try {
        Set-Content -LiteralPath $file -Value $Lines -Encoding ASCII
        $out = & diskpart.exe /s $file 2>&1
        if ($LASTEXITCODE -ne 0) { throw "diskpart failed (exit $LASTEXITCODE):`n$($out -join "`n")" }
    }
    finally { Remove-Item -LiteralPath $file -ErrorAction SilentlyContinue }
}

function Mount-TcVhd {
    param([Parameter(Mandatory)][string]$VhdPath, [Parameter(Mandatory)][string]$MountPath, [switch]$Initialize)
    Mount-DiskImage -ImagePath $VhdPath -StorageType VHDX -NoDriveLetter -Access ReadWrite -ErrorAction Stop | Out-Null
    $number = (Get-DiskImage -ImagePath $VhdPath | Get-Disk -ErrorAction Stop).Number

    # Every clone of an image starts with the same MBR disk signature. Windows takes a second disk
    # with a duplicate signature offline ("signature collision"); bringing it online makes Windows
    # write a new signature, and that write lands in the clone's own differencing file. The image is
    # never written. MBR is used rather than GPT because GPT partition IDs would also collide, and
    # Windows has no supported way to change them.
    $disk = Get-Disk -Number $number
    if ($disk.IsOffline) { Set-Disk -Number $number -IsOffline $false -ErrorAction Stop }
    $disk = Get-Disk -Number $number
    if (-not $Initialize -and $disk.PartitionStyle -eq 'MBR') {
        $twin = @(Get-Disk | Where-Object { $_.Number -ne $number -and $_.PartitionStyle -eq 'MBR' -and $_.Signature -eq $disk.Signature })
        if ($twin.Count) { Set-Disk -Number $number -Signature (Get-Random -Minimum 1 -Maximum ([int]::MaxValue)) -ErrorAction Stop }
    }
    if ((Get-Disk -Number $number).IsReadOnly) { Set-Disk -Number $number -IsReadOnly $false -ErrorAction Stop }

    if ($Initialize) {
        Initialize-Disk -Number $number -PartitionStyle MBR -ErrorAction Stop
        $new = New-Partition -DiskNumber $number -UseMaximumSize -ErrorAction Stop
        Format-Volume -Partition $new -FileSystem NTFS -AllocationUnitSize 65536 -NewFileSystemLabel 'SqlThinClone' -Confirm:$false -ErrorAction Stop | Out-Null
    }

    # The one data partition is the largest on the disk (MBR reports it as type IFS).
    $part = @(Get-Partition -DiskNumber $number | Sort-Object Size -Descending) | Select-Object -First 1
    if (-not $part) { throw "No data partition found on $VhdPath." }
    New-Item -ItemType Directory -Path $MountPath -Force | Out-Null
    $wanted = $MountPath.TrimEnd('\') + '\'
    if (@($part.AccessPaths) -notcontains $wanted) {
        Add-PartitionAccessPath -DiskNumber $number -PartitionNumber $part.PartitionNumber -AccessPath $MountPath -ErrorAction Stop
    }
}

function Dismount-TcVhd {
    param([Parameter(Mandatory)][string]$VhdPath, [Parameter(Mandatory)][string]$MountPath)
    $image = Get-DiskImage -ImagePath $VhdPath -ErrorAction SilentlyContinue
    if ($image -and $image.Attached) {
        $number = ($image | Get-Disk).Number
        $wanted = $MountPath.TrimEnd('\') + '\'
        $parts = @(Get-Partition -DiskNumber $number -ErrorAction SilentlyContinue | Where-Object { @($_.AccessPaths) -contains $wanted })
        foreach ($p in $parts) {
            Remove-PartitionAccessPath -DiskNumber $number -PartitionNumber $p.PartitionNumber -AccessPath $MountPath -ErrorAction Stop
        }
        Dismount-DiskImage -ImagePath $VhdPath -ErrorAction Stop | Out-Null
    }
    if (Test-Path -LiteralPath $MountPath) {
        if (@(Get-ChildItem -LiteralPath $MountPath -Force).Count -eq 0) { Remove-Item -LiteralPath $MountPath -Force }
        else { Write-Warning "Left $MountPath in place because it is not empty." }
    }
}

function Grant-TcAccess {
    # Grants each account full control of a file, or of a folder and everything in it.
    param([Parameter(Mandatory)][string]$Path, [Parameter(Mandatory)][string[]]$Accounts)
    $icaclsArgs = [Collections.Generic.List[string]]::new()
    $icaclsArgs.Add($Path)
    $isFolder = Test-Path -LiteralPath $Path -PathType Container
    foreach ($a in $Accounts) {
        $icaclsArgs.Add('/grant')
        $icaclsArgs.Add($(if ($isFolder) { "${a}:(OI)(CI)F" } else { "${a}:F" }))
    }
    # /T also reaches existing files: SQL Server resets a database file's permissions to the
    # detaching login on detach, so inherited folder permissions alone would not reach them.
    if ($isFolder) { $icaclsArgs.Add('/T') }
    $out = & icacls.exe $icaclsArgs.ToArray() 2>&1
    if ($LASTEXITCODE -ne 0) { throw "icacls failed (exit $LASTEXITCODE): $($out -join ' ')" }
}

function Format-TcGrant {
    param([string]$Path, [string[]]$Accounts)
    'icacls "{0}" {1}' -f $Path, (($Accounts | ForEach-Object { "/grant `"${_}:F`"" }) -join ' ')
}

#endregion

#region SQL Server ------------------------------------------------------------------------------

function Invoke-TcSql {
    param(
        [Parameter(Mandatory)][string]$SqlInstance,
        [Parameter(Mandatory)][string]$Query,
        [string]$Database = 'master',
        [switch]$NonQuery
    )
    $builder = New-Object System.Data.SqlClient.SqlConnectionStringBuilder
    $builder['Data Source'] = $SqlInstance
    $builder['Initial Catalog'] = $Database
    $builder['Integrated Security'] = $true
    $builder['Application Name'] = 'SqlThinClone'
    $conn = New-Object System.Data.SqlClient.SqlConnection $builder.ConnectionString
    try {
        $conn.Open()
        $cmd = $conn.CreateCommand()
        $cmd.CommandText = $Query
        $cmd.CommandTimeout = 0
        if ($NonQuery) { [void]$cmd.ExecuteNonQuery(); return }
        $table = New-Object System.Data.DataTable
        $reader = $cmd.ExecuteReader()
        try { $table.Load($reader) } finally { $reader.Dispose() }
        foreach ($row in $table.Rows) { $row }
    }
    finally { $conn.Dispose() }
}

function Invoke-TcSqlScript {
    param([string]$SqlInstance, [string]$Database, [string]$Path)
    foreach ($batch in (Split-TcSqlBatches (Get-Content -LiteralPath $Path -Raw))) {
        Invoke-TcSql -SqlInstance $SqlInstance -Database $Database -Query $batch -NonQuery
    }
}

function Assert-TcLocalInstance {
    # Disks are mounted on this machine, so the instance must run here too.
    param([Parameter(Mandatory)][string]$SqlInstance)
    $row = @(Invoke-TcSql -SqlInstance $SqlInstance -Query "SELECT CAST(SERVERPROPERTY('ComputerNamePhysicalNetBIOS') AS nvarchar(128)) AS HostName;")[0]
    if ([string]$row.HostName -ne $env:COMPUTERNAME) {
        throw "$SqlInstance runs on $($row.HostName), not on this machine ($env:COMPUTERNAME). Run SqlThinClone on the SQL Server host."
    }
}

function Test-TcDatabaseExists {
    param([string]$SqlInstance, [string]$Database)
    $row = @(Invoke-TcSql -SqlInstance $SqlInstance -Query "SELECT DB_ID($(ConvertTo-TcSqlString $Database)) AS Id;")[0]
    return ($row.Id -isnot [DBNull])
}

function ConvertTo-TcServiceSidName {
    # 'SQL Server (MSSQLSERVER)' -> 'NT SERVICE\MSSQLSERVER'; 'SQL Server (DEV)' -> 'NT SERVICE\MSSQL$DEV'.
    param([Parameter(Mandatory)][string]$ServiceName)
    if ($ServiceName -notmatch '\(([^)]+)\)\s*$') { throw "Cannot read the instance name from service '$ServiceName'." }
    $instance = $Matches[1]
    if ($instance -eq 'MSSQLSERVER') { 'NT SERVICE\MSSQLSERVER' } else { 'NT SERVICE\MSSQL$' + $instance }
}

function Get-TcServiceIdentities {
    # The accounts that must reach the database files: the service's logon account and its
    # per-service SID. SQL Server setup grants the data folders to the SID, and a virtual disk
    # takes its device permissions from the .vhdx file, so both are granted on the file and folder.
    param([Parameter(Mandatory)][string]$SqlInstance)
    $row = @(Invoke-TcSql -SqlInstance $SqlInstance -Query "SELECT TOP (1) servicename, service_account FROM sys.dm_server_services WHERE servicename LIKE N'SQL Server (%';")[0]
    @([string]$row.service_account, (ConvertTo-TcServiceSidName ([string]$row.servicename))) | Select-Object -Unique
}

function Get-TcOrphanedUsers {
    param([string]$SqlInstance, [string]$Database)
    $query = @'
SELECT dp.name
FROM sys.database_principals AS dp
LEFT JOIN sys.server_principals AS sp ON sp.sid = dp.sid
WHERE dp.type IN ('S', 'U', 'G')
  AND dp.authentication_type_desc IN ('INSTANCE', 'WINDOWS')
  AND dp.principal_id > 4
  AND sp.sid IS NULL;
'@
    @(Invoke-TcSql -SqlInstance $SqlInstance -Database $Database -Query $query) | ForEach-Object { [string]$_.name }
}

#endregion

#region Catalog ---------------------------------------------------------------------------------

function Read-TcCatalog {
    param([Parameter(Mandatory)][string]$Root)
    $path = Join-Path $Root 'catalog.json'
    $images = @(); $clones = @()
    if (Test-Path -LiteralPath $path) {
        $raw = Get-Content -LiteralPath $path -Raw | ConvertFrom-Json
        if ($raw.PSObject.Properties['Images'] -and $null -ne $raw.Images) { $images = @($raw.Images) }
        if ($raw.PSObject.Properties['Clones'] -and $null -ne $raw.Clones) { $clones = @($raw.Clones) }
    }
    [pscustomobject]@{ Images = $images; Clones = $clones }
}

function Save-TcCatalog {
    param([Parameter(Mandatory)]$Catalog, [Parameter(Mandatory)][string]$Root)
    if (-not (Test-Path -LiteralPath $Root)) { New-Item -ItemType Directory -Path $Root | Out-Null }
    $path = Join-Path $Root 'catalog.json'
    $tmp = "$path.tmp"
    [pscustomobject]@{ Images = @($Catalog.Images); Clones = @($Catalog.Clones) } |
        ConvertTo-Json -Depth 6 | Set-Content -LiteralPath $tmp -Encoding UTF8
    Move-Item -LiteralPath $tmp -Destination $path -Force
}

#endregion

#region Plan runner -----------------------------------------------------------------------------

function New-TcStep {
    param([string]$Action, [string]$Detail, [scriptblock]$Run)
    [pscustomobject]@{ Action = $Action; Detail = $Detail; Run = $Run }
}

function Invoke-TcPlan {
    # Steps run in the caller's scope, so their script blocks see the caller's variables.
    # Local names are prefixed to avoid hiding them.
    param([object[]]$TcSteps, [switch]$TcExecute, [string]$TcTitle)
    Write-Host ''
    Write-Host $TcTitle -ForegroundColor Cyan
    if (-not $TcExecute) {
        Write-Host 'DRY RUN: nothing will be changed. Review the steps, then run again with -Execute.' -ForegroundColor Yellow
    }
    $tcIndex = 0
    foreach ($tcStep in $TcSteps) {
        $tcIndex++
        Write-Host ('[{0}/{1}] {2}' -f $tcIndex, $TcSteps.Count, $tcStep.Action)
        if ($tcStep.Detail) { Write-Host ('      ' + $tcStep.Detail) -ForegroundColor DarkGray }
        if ($TcExecute) {
            try { & $tcStep.Run }
            catch {
                throw "Step $tcIndex ($($tcStep.Action)) failed: $($_.Exception.Message) Steps before it completed; see 'Recovering from a failed run' in the README."
            }
        }
    }
    if ($TcExecute) { Write-Host 'Done.' -ForegroundColor Green }
}

#endregion

#region Public commands -------------------------------------------------------------------------

function New-SqlThinCloneImage {
    <#
    .SYNOPSIS
        Builds a read-only image from a full backup. Clones are created from the image.
    .EXAMPLE
        New-SqlThinCloneImage -Name AW -SqlInstance . -BackupPath D:\Backups\AdventureWorks.bak
        Dry run: prints every step, the T-SQL and the diskpart command. Add -Execute to run them.
    #>
    [CmdletBinding()]
    param(
        [Parameter(Mandatory)][string]$Name,
        [Parameter(Mandatory)][string]$SqlInstance,
        [Parameter(Mandatory)][string]$BackupPath,
        [string]$Root = $script:DefaultRoot,
        [int]$MaximumSizeGB = 0,
        [string]$PostRestoreScript,
        [switch]$Execute
    )
    Assert-TcName $Name 'Image name'
    $catalog = Read-TcCatalog $Root
    if (@($catalog.Images | Where-Object Name -eq $Name).Count) { throw "An image named '$Name' is already in $Root." }
    $paths = Get-TcPaths -Root $Root -Name $Name -Kind Image
    if (Test-Path -LiteralPath $paths.Vhd) { throw "$($paths.Vhd) already exists." }
    if ($PostRestoreScript -and -not (Test-Path -LiteralPath $PostRestoreScript)) { throw "Post-restore script not found: $PostRestoreScript" }

    Assert-TcLocalInstance $SqlInstance
    $imageDb = "__thinclone_image_$Name"
    if (Test-TcDatabaseExists $SqlInstance $imageDb) { throw "Database $imageDb already exists on $SqlInstance." }

    $layout = @(ConvertTo-TcFileLayout @(Invoke-TcSql -SqlInstance $SqlInstance -Query "RESTORE FILELISTONLY FROM DISK = $(ConvertTo-TcSqlString $BackupPath);"))
    $maxMB = Get-TcImageMaximumMB -Layout $layout -MaximumSizeGB $MaximumSizeGB
    if ($maxMB -gt 2096128) { throw "The image would need $maxMB MB, over the 2 TB limit of an MBR disk. Pass a smaller -MaximumSizeGB, or use a smaller database for this version." }
    $diskpart = New-TcDiskpartLine -Kind Base -Path $paths.Vhd -MaximumMB $maxMB
    $restoreSql = Get-TcRestoreSql -Database $imageDb -BackupPath $BackupPath -Layout $layout -DbFolder $paths.DbFolder
    $detachSql = Get-TcDetachSql $imageDb
    $accounts = @(Get-TcServiceIdentities $SqlInstance)
    $record = [pscustomobject]@{
        Name              = $Name
        VhdPath           = $paths.Vhd
        SourceBackup      = $BackupPath
        BuiltOn           = $SqlInstance
        MaximumMB         = $maxMB
        PostRestoreScript = $PostRestoreScript
        CreatedUtc        = (Get-Date).ToUniversalTime().ToString('o')
        Files             = $layout
    }

    $steps = @(
        New-TcStep "Create the image disk ($maxMB MB maximum, expandable)" "diskpart: $diskpart" {
            New-Item -ItemType Directory -Path $paths.VhdFolder -Force | Out-Null
            Invoke-TcDiskpart @($diskpart)
        }
        New-TcStep "Grant $($accounts -join ' and ') access to the disk file (a mounted disk takes its permissions from it)" (Format-TcGrant $paths.Vhd $accounts) {
            Grant-TcAccess -Path $paths.Vhd -Accounts $accounts
        }
        New-TcStep 'Mount, partition and format it (MBR, NTFS, 64 KB clusters)' "Mount point: $($paths.Mount)" {
            Mount-TcVhd -VhdPath $paths.Vhd -MountPath $paths.Mount -Initialize
        }
        New-TcStep "Create the database folder and grant $($accounts -join ' and ') full control" (Format-TcGrant $paths.DbFolder $accounts) {
            New-Item -ItemType Directory -Path $paths.DbFolder -Force | Out-Null
            Grant-TcAccess -Path $paths.DbFolder -Accounts $accounts
        }
        New-TcStep 'Restore the backup into the image' $restoreSql {
            Invoke-TcSql -SqlInstance $SqlInstance -Query $restoreSql -NonQuery
        }
    )
    if ($PostRestoreScript) {
        $steps += New-TcStep 'Run the post-restore script (masking or clean-up)' "Script: $PostRestoreScript" {
            Invoke-TcSqlScript -SqlInstance $SqlInstance -Database $imageDb -Path $PostRestoreScript
        }
    }
    $steps += @(
        New-TcStep 'Detach the image database' $detachSql {
            Invoke-TcSql -SqlInstance $SqlInstance -Query $detachSql -NonQuery
        }
        New-TcStep 'Dismount the image disk' $paths.Vhd {
            Dismount-TcVhd -VhdPath $paths.Vhd -MountPath $paths.Mount
        }
        New-TcStep 'Mark the image file read-only, so nothing can change it under its clones' $paths.Vhd {
            Set-ItemProperty -LiteralPath $paths.Vhd -Name IsReadOnly -Value $true
        }
        New-TcStep 'Record the image in the catalog' (Join-Path $Root 'catalog.json') {
            $c = Read-TcCatalog $Root
            $c.Images = @($c.Images) + $record
            Save-TcCatalog $c $Root
        }
    )
    Invoke-TcPlan -TcSteps $steps -TcExecute:$Execute -TcTitle "New image '$Name' from $BackupPath"
}

function New-SqlThinClone {
    <#
    .SYNOPSIS
        Creates a writable clone of an image and attaches it as a database.
    .EXAMPLE
        New-SqlThinClone -Name dev_alice -ImageName AW -SqlInstance . -Execute
    #>
    [CmdletBinding()]
    param(
        [Parameter(Mandatory)][string]$Name,
        [Parameter(Mandatory)][string]$ImageName,
        [Parameter(Mandatory)][string]$SqlInstance,
        [string]$Root = $script:DefaultRoot,
        [switch]$Execute
    )
    Assert-TcName $Name 'Clone name'
    $catalog = Read-TcCatalog $Root
    $image = @($catalog.Images | Where-Object Name -eq $ImageName) | Select-Object -First 1
    if (-not $image) { throw "No image named '$ImageName' in $Root. Run Get-SqlThinClone to list images." }
    if (@($catalog.Clones | Where-Object Name -eq $Name).Count) { throw "A clone named '$Name' is already in $Root." }
    if (-not (Test-Path -LiteralPath $image.VhdPath)) { throw "The image file is missing: $($image.VhdPath)" }
    $paths = Get-TcPaths -Root $Root -Name $Name -Kind Clone
    if (Test-Path -LiteralPath $paths.Vhd) { throw "$($paths.Vhd) already exists." }

    Assert-TcLocalInstance $SqlInstance
    if (Test-TcDatabaseExists $SqlInstance $Name) { throw "Database $Name already exists on $SqlInstance." }

    $layout = @($image.Files)
    $diskpart = New-TcDiskpartLine -Kind Child -Path $paths.Vhd -ParentPath $image.VhdPath
    $attachSql = Get-TcAttachSql -Database $Name -Layout $layout -DbFolder $paths.DbFolder
    $accounts = @(Get-TcServiceIdentities $SqlInstance)
    $record = [pscustomobject]@{
        Name        = $Name
        Image       = $ImageName
        VhdPath     = $paths.Vhd
        MountPath   = $paths.Mount
        SqlInstance = $SqlInstance
        Database    = $Name
        CreatedBy   = "$env:USERDOMAIN\$env:USERNAME"
        CreatedUtc  = (Get-Date).ToUniversalTime().ToString('o')
    }

    $steps = @(
        New-TcStep 'Create the differencing disk (stores only what this clone changes)' "diskpart: $diskpart" {
            New-Item -ItemType Directory -Path $paths.VhdFolder -Force | Out-Null
            Invoke-TcDiskpart @($diskpart)
        }
        New-TcStep "Grant $($accounts -join ' and ') access to the disk file (a mounted disk takes its permissions from it)" (Format-TcGrant $paths.Vhd $accounts) {
            Grant-TcAccess -Path $paths.Vhd -Accounts $accounts
        }
        New-TcStep 'Mount it' "Mount point: $($paths.Mount)" {
            Mount-TcVhd -VhdPath $paths.Vhd -MountPath $paths.Mount
        }
        New-TcStep "Grant $($accounts -join ' and ') full control of the database folder" (Format-TcGrant $paths.DbFolder $accounts) {
            Grant-TcAccess -Path $paths.DbFolder -Accounts $accounts
        }
        New-TcStep 'Attach the database' $attachSql {
            Invoke-TcSql -SqlInstance $SqlInstance -Query $attachSql -NonQuery
        }
        New-TcStep 'Check for users with no matching login' '' {
            $orphans = @(Get-TcOrphanedUsers -SqlInstance $SqlInstance -Database $Name)
            if ($orphans.Count) { Write-Warning "Users with no matching login on ${SqlInstance}: $($orphans -join ', ')" }
        }
        New-TcStep 'Record the clone in the catalog' (Join-Path $Root 'catalog.json') {
            $c = Read-TcCatalog $Root
            $c.Clones = @($c.Clones) + $record
            Save-TcCatalog $c $Root
        }
    )
    Invoke-TcPlan -TcSteps $steps -TcExecute:$Execute -TcTitle "New clone '$Name' of image '$ImageName' on $SqlInstance"
}

function Get-SqlThinClone {
    <#
    .SYNOPSIS
        Lists images and clones, with each file's current size on disk.
    #>
    [CmdletBinding()]
    param([string]$Root = $script:DefaultRoot)
    $catalog = Read-TcCatalog $Root
    $size = { param($p) if (Test-Path -LiteralPath $p) { [math]::Round((Get-Item -LiteralPath $p).Length / 1MB, 1) } else { $null } }
    foreach ($i in $catalog.Images) {
        $clones = @($catalog.Clones | Where-Object Image -eq $i.Name)
        [pscustomobject]@{ Kind = 'Image'; Name = $i.Name; Image = $null; Database = $null; SizeMB = (& $size $i.VhdPath); Clones = $clones.Count; CreatedUtc = $i.CreatedUtc; Path = $i.VhdPath }
    }
    foreach ($c in $catalog.Clones) {
        [pscustomobject]@{ Kind = 'Clone'; Name = $c.Name; Image = $c.Image; Database = $c.Database; SizeMB = (& $size $c.VhdPath); Clones = $null; CreatedUtc = $c.CreatedUtc; Path = $c.VhdPath }
    }
}

function Remove-SqlThinClone {
    <#
    .SYNOPSIS
        Detaches a clone's database, dismounts its disk and deletes its differencing file.
        The image and other clones are not touched.
    #>
    [CmdletBinding()]
    param(
        [Parameter(Mandatory)][string]$Name,
        [string]$Root = $script:DefaultRoot,
        [switch]$Execute
    )
    $catalog = Read-TcCatalog $Root
    $clone = @($catalog.Clones | Where-Object Name -eq $Name) | Select-Object -First 1
    if (-not $clone) { throw "No clone named '$Name' in $Root. Only clones in the catalog can be removed." }
    $clonesFolder = (Get-TcPaths -Root $Root -Name $Name -Kind Clone).VhdFolder
    if (-not (Test-TcUnderFolder -Path $clone.VhdPath -Folder $clonesFolder)) {
        throw "Refusing to delete $($clone.VhdPath): it is outside $clonesFolder."
    }
    Assert-TcLocalInstance $clone.SqlInstance
    $detachSql = Get-TcDetachSql $clone.Database

    $steps = @(
        New-TcStep "Detach database $($clone.Database) (open connections are rolled back)" $detachSql {
            Invoke-TcSql -SqlInstance $clone.SqlInstance -Query $detachSql -NonQuery
        }
        New-TcStep 'Dismount the clone disk' $clone.VhdPath {
            Dismount-TcVhd -VhdPath $clone.VhdPath -MountPath $clone.MountPath
        }
        New-TcStep 'Delete the differencing file' $clone.VhdPath {
            if (Test-Path -LiteralPath $clone.VhdPath) { Remove-Item -LiteralPath $clone.VhdPath -Force }
        }
        New-TcStep 'Remove the clone from the catalog' (Join-Path $Root 'catalog.json') {
            $c = Read-TcCatalog $Root
            $c.Clones = @($c.Clones | Where-Object Name -ne $Name)
            Save-TcCatalog $c $Root
        }
    )
    Invoke-TcPlan -TcSteps $steps -TcExecute:$Execute -TcTitle "Remove clone '$Name'"
}

function Remove-SqlThinCloneImage {
    <#
    .SYNOPSIS
        Deletes an image. Refuses while any clone still depends on it.
    #>
    [CmdletBinding()]
    param(
        [Parameter(Mandatory)][string]$Name,
        [string]$Root = $script:DefaultRoot,
        [switch]$Execute
    )
    $catalog = Read-TcCatalog $Root
    $image = @($catalog.Images | Where-Object Name -eq $Name) | Select-Object -First 1
    if (-not $image) { throw "No image named '$Name' in $Root." }
    $dependants = @($catalog.Clones | Where-Object Image -eq $Name)
    if ($dependants.Count) {
        throw "Image '$Name' still has $($dependants.Count) clone(s): $(($dependants.Name) -join ', '). Remove them first; deleting the image would break them."
    }
    $imagesFolder = (Get-TcPaths -Root $Root -Name $Name -Kind Image).VhdFolder
    if (-not (Test-TcUnderFolder -Path $image.VhdPath -Folder $imagesFolder)) {
        throw "Refusing to delete $($image.VhdPath): it is outside $imagesFolder."
    }

    $steps = @(
        New-TcStep 'Clear the read-only flag and delete the image file' $image.VhdPath {
            if (Test-Path -LiteralPath $image.VhdPath) {
                Set-ItemProperty -LiteralPath $image.VhdPath -Name IsReadOnly -Value $false
                Remove-Item -LiteralPath $image.VhdPath -Force
            }
        }
        New-TcStep 'Remove the image from the catalog' (Join-Path $Root 'catalog.json') {
            $c = Read-TcCatalog $Root
            $c.Images = @($c.Images | Where-Object Name -ne $Name)
            Save-TcCatalog $c $Root
        }
    )
    Invoke-TcPlan -TcSteps $steps -TcExecute:$Execute -TcTitle "Remove image '$Name'"
}

#endregion

Export-ModuleMember -Function New-SqlThinCloneImage, New-SqlThinClone, Get-SqlThinClone, Remove-SqlThinClone, Remove-SqlThinCloneImage
