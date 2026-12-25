#requires -Version 5.1
<#
.SYNOPSIS
    Shrink rowstore tables, heaps, and indexes in a single database. 
    Moves objects onto a target filegroup - including LOB/BLOB (TEXTIMAGE / LOB_DATA) data.
    Preserves constraints (PK / UNIQUE / FK / CHECK / DEFAULT).

.DESCRIPTION
    For each user table the script generates (and optionally executes) the correct DDL:

      * Clustered tables (no LOB)  : CREATE ... CLUSTERED INDEX ... WITH (DROP_EXISTING = ON)
                                     ON [TargetFG]. Moves IN_ROW_DATA + ROW_OVERFLOW_DATA.
                                     PK/UNIQUE constraints are preserved because the
                                     constraint-backing index is rebuilt in place, not dropped.

      * Clustered tables (LOB)     : Uses the partition-scheme trick (Jitbit, "Update from 2021").
                                     Recreate the clustered index onto a partition scheme whose
                                     partitions ALL map to [TargetFG] - this rewrites every
                                     allocation unit, including LOB_DATA, onto the target FG -
                                     then recreate it again onto the plain filegroup to
                                     de-partition. Function/scheme are dropped afterwards.

      * Heaps (no LOB)             : CREATE a temporary CLUSTERED INDEX on [TargetFG] (moves the
                                     data), then DROP it WITH (MOVE TO [TargetFG]) to return a
                                     heap that now lives on the target FG.

      * Heaps (LOB)                : Same temp-clustered-index approach, but the temp index is
                                     built onto the partition scheme so LOB_DATA is relocated too,
                                     then dropped WITH (MOVE TO [TargetFG]).

      * Nonclustered indexes       : CREATE ... NONCLUSTERED INDEX ... WITH (DROP_EXISTING = ON)
                                     ON [TargetFG]. Filtered indexes, included columns, uniqueness
                                     and key-column sort direction are all reproduced.

    Every CREATE INDEX uses SORT_IN_TEMPDB = ON. Compression is configurable (keep as-is, or
    force PAGE / ROW / NONE). ONLINE is optional (Enterprise / Developer only).

    By DESIGN the default is "script only" - nothing touches the database unless you pass
    -Execute. Always review the generated T-SQL, take a backup, and run in a maintenance
    window with adequate free space (roughly the size of your largest object) and log headroom.

.PARAMETER SqlInstance
    Target SQL Server instance, e.g. 'SQL01' or 'SQL01\PROD,1433'.

.PARAMETER Database
    The database whose objects will be moved.

.PARAMETER TargetFileGroup
    Destination filegroup. Must already exist, contain at least one file, and not be read-only.

.PARAMETER Compression
    AsIs (default) keeps each object's current compression; Page / Row / None force that setting.

.PARAMETER Online
    Emit WITH (ONLINE = ON) on index operations (Enterprise / Developer edition only).

.PARAMETER MaxDop
    Optional MAXDOP hint applied to index builds.

.PARAMETER Schema
    Optional schema include-filter (one or more schema names). Default: all schemas.

.PARAMETER IncludeTable
    Optional list of 'schema.table' names to process. Default: all tables (subject to -Schema
    and -ExcludeTable). Useful for tests and maintenance windows.

.PARAMETER ExcludeTable
    Optional list of 'schema.table' names to skip.

.PARAMETER OrderBy
    Processing order: Name (default, schema then table), SizeAsc, or SizeDesc (by total MB).

.PARAMETER SkipAlreadyOnTarget
    Skip tables / indexes that already reside on -TargetFileGroup when compression already
    matches (always true when -Compression AsIs). Use this to resume after a partial run.

.PARAMETER LowPriorityAbortAfterMinutes
    When -Online is set and this value is greater than 0, emit
    ONLINE = ON (WAIT_AT_LOW_PRIORITY (MAX_DURATION = n MINUTES, ABORT_AFTER_WAIT = ...))
    so the online switch waits with a low-priority lock instead of blocking the workload.
    Requires SQL Server 2014 or later.

.PARAMETER LowPriorityAbortAfterWait
    ABORT_AFTER_WAIT action used with -LowPriorityAbortAfterMinutes: NONE, SELF (default),
    or BLOCKERS. SELF cannot be combined with MAX_DURATION = 0.

.PARAMETER OutputScriptPath
    Writes the generated T-SQL to this .sql file (always written when supplied).

.PARAMETER Execute
    Actually run the generated DDL against the database. Omit for a dry run / script generation.

.PARAMETER StatementTimeout
    Per-statement timeout in seconds when executing. 0 = unlimited (default).

.PARAMETER NewFilePath
    Full physical .ndf path used when the target filegroup must be created or given a file.
    Default derives from the database's existing data directory.

.PARAMETER NewFileSizeMB
    Size of a newly created data file, in MB. Default 1024.

.PARAMETER NewFileGrowthMB
    Autogrowth of a newly created data file, in MB. Default 256.

.PARAMETER ReportOnly
    Classify and size every object; emit no DDL.

.PARAMETER ReportCsvPath
    Optional path to export the per-object -ReportOnly output to CSV.

.PARAMETER IncludeColumnstore
    Also relocate clustered / nonclustered columnstore indexes.

.PARAMETER LogToScreen
    Write a progress line to the host as each object is evaluated.

.EXAMPLE
    # Dry run - generate a reviewable script, change nothing:
    .\shrinkDbObjects.ps1 -SqlInstance SQL01 -Database Sales `
        -TargetFileGroup DATA_FG2 -OutputScriptPath .\move_sales.sql

.EXAMPLE
    # Execute, forcing PAGE compression, online:
    .\shrinkDbObjects.ps1 -SqlInstance SQL01 -Database Sales `
        -TargetFileGroup DATA_FG2 -Compression Page -Online -Execute

.EXAMPLE
    # Resume a partial run, targeting two tables, largest first:
    .\shrinkDbObjects.ps1 -SqlInstance SQL01 -Database Sales `
        -TargetFileGroup DATA_FG2 -SkipAlreadyOnTarget `
        -IncludeTable 'dbo.Orders','dbo.OrderLines' -OrderBy SizeDesc -Execute

.NOTES
    Columnstore indexes (clustered and nonclustered) are relocated only when -IncludeColumnstore
    is supplied; otherwise they are skipped with a warning. Rowstore -Compression never applies to
    columnstore (its compression is COLUMNSTORE / COLUMNSTORE_ARCHIVE and is preserved as-is); an
    ORDERED clustered columnstore's ORDER clause is not reconstructed, so verify ordering if used.

    Skipped (with a warning) by design: partitioned tables/indexes (moving everything to ONE
    filegroup conflicts with an existing partition scheme), XML / spatial / full-text / in-memory /
    FILESTREAM structures, disabled indexes, indexed views, and nonclustered indexes whose LOB
    *included* columns would need their own partition-trick pass. These need bespoke handling.

    LOB-move technique credit: Alex Yumashev / Jitbit,
    "Moving SQL table text/image to a new filegroup" (Update from 2021).
#>
[CmdletBinding(SupportsShouldProcess, ConfirmImpact = 'High')]
param(
    [Parameter(Mandatory)][string]   $SqlInstance,
    [Parameter(Mandatory)][string]   $Database,
    [Parameter(Mandatory)][string]   $TargetFileGroup,
    [ValidateSet('AsIs', 'Page', 'Row', 'None')][string] $Compression = 'AsIs',
    [switch]   $Online,
    [int]      $MaxDop,
    [string[]] $Schema,
    [string[]] $IncludeTable,
    [string[]] $ExcludeTable,
    [ValidateSet('Name', 'SizeAsc', 'SizeDesc')][string] $OrderBy = 'Name',
    [switch]   $SkipAlreadyOnTarget,
    [ValidateRange(0, 71582)][int] $LowPriorityAbortAfterMinutes = 0,
    [ValidateSet('NONE', 'SELF', 'BLOCKERS')][string] $LowPriorityAbortAfterWait = 'SELF',
    [string]   $OutputScriptPath,
    [switch]   $Execute,
    [int]      $StatementTimeout = 0,
    # When the target filegroup does not exist (or exists but has no file) it is created.
    # These control the data file that gets added.
    [string]   $NewFilePath,            # full physical .ndf path; default derives from the DB's data dir
    [int]      $NewFileSizeMB = 1024,
    [int]      $NewFileGrowthMB = 256,
    [switch]   $ReportOnly,             # classify + size every object; emit no DDL
    [string]   $ReportCsvPath,          # optional: export the per-object report to CSV
    [switch]   $IncludeColumnstore,     # also relocate clustered/nonclustered columnstore indexes
    [switch]   $LogToScreen
)

$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

if ($LowPriorityAbortAfterMinutes -gt 0 -and -not $Online) {
    Write-Warning "-LowPriorityAbortAfterMinutes is ignored unless -Online is also specified."
}

# --------------------------------------------------------------------------------------------
# Query plumbing - prefer dbatools, then SqlServer module, then raw SqlClient.
# --------------------------------------------------------------------------------------------
$script:QueryEngine = $null
if (Get-Command Invoke-DbaQuery -ErrorAction SilentlyContinue) { $script:QueryEngine = 'dbatools' }
elseif (Get-Command Invoke-Sqlcmd -ErrorAction SilentlyContinue) { $script:QueryEngine = 'sqlserver' }
else { $script:QueryEngine = 'sqlclient' }

function Invoke-Query {
    [CmdletBinding()]
    param(
        [Parameter(Mandatory)][string] $Sql,
        [switch] $NonQuery
    )
    switch ($script:QueryEngine) {
        'dbatools' {
            # Pass QueryTimeout unconditionally: 0 means unlimited. Omitting it makes
            # Invoke-DbaQuery fall back to the connection default (~600 s).
            $p = @{ SqlInstance = $SqlInstance; Database = $Database; Query = $Sql
                    EnableException = $true; QueryTimeout = $StatementTimeout }
            if ($NonQuery) { Invoke-DbaQuery @p -As SingleValue | Out-Null }
            else { Invoke-DbaQuery @p }
        }
        'sqlserver' {
            $p = @{ ServerInstance = $SqlInstance; Database = $Database; Query = $Sql
                    QueryTimeout = ($(if ($StatementTimeout -gt 0) { $StatementTimeout } else { 65535 }))
                    ErrorAction = 'Stop' }
            if ($NonQuery) { Invoke-Sqlcmd @p | Out-Null } else { Invoke-Sqlcmd @p }
        }
        'sqlclient' {
            $cs = "Server=$SqlInstance;Database=$Database;Integrated Security=SSPI;TrustServerCertificate=True"
            $cn = [System.Data.SqlClient.SqlConnection]::new($cs)
            try {
                $cn.Open()
                $cmd = $cn.CreateCommand()
                $cmd.CommandText = $Sql
                $cmd.CommandTimeout = $StatementTimeout
                if ($NonQuery) { $cmd.ExecuteNonQuery() | Out-Null }
                else {
                    $da = [System.Data.SqlClient.SqlDataAdapter]::new($cmd)
                    $dt = [System.Data.DataTable]::new()
                    $da.Fill($dt) | Out-Null
                    , $dt
                }
            }
            finally { $cn.Dispose() }
        }
    }
}

# --------------------------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------------------------
function Quote-Name { param([string]$Name) "[" + ($Name -replace ']', ']]') + "]" }

# Base system type of a column (unwraps alias / user-defined types).
function Get-BaseTypeName {
    param($Col)
    if ($null -eq $Col) { return $null }
    $base = $null
    if ($Col.PSObject.Properties['BaseTypeName'] -and -not [string]::IsNullOrWhiteSpace([string]$Col.BaseTypeName)) {
        $base = [string]$Col.BaseTypeName
    }
    else {
        $base = [string]$Col.TypeName
    }
    return $base.ToLowerInvariant()
}

function Test-AliasOrClrType {
    param($Col)
    if ($null -eq $Col) { return $false }
    if ($Col.PSObject.Properties['IsAssemblyType'] -and [bool]$Col.IsAssemblyType) { return $true }
    if ($Col.PSObject.Properties['IsUserDefined'] -and [bool]$Col.IsUserDefined) { return $true }
    $declared = ([string]$Col.TypeName).ToLowerInvariant()
    $base     = Get-BaseTypeName $Col
    # sysname is a built-in alias for nvarchar(128); treat any declared/base mismatch as an alias.
    if ($declared -eq 'sysname') { return $true }
    if ($base -and $declared -ne $base) { return $true }
    return $false
}

# Exact type specification for CREATE PARTITION FUNCTION. Bare names such as nvarchar /
# decimal default to nvarchar(1) / decimal(18,0) and fail the engine's type-parity check.
function Get-SqlTypeSpec {
    param($Col)
    if ($null -eq $Col) { return $null }
    $tn = Get-BaseTypeName $Col
    $maxLen = [int]$Col.MaxLength
    $prec   = 0
    $scale  = 0
    if ($Col.PSObject.Properties['Precision']) { $prec  = [int]$Col.Precision }
    if ($Col.PSObject.Properties['Scale'])     { $scale = [int]$Col.Scale }

    switch ($tn) {
        'decimal'         { return "decimal($prec,$scale)" }
        'numeric'         { return "numeric($prec,$scale)" }
        'float'           { if ($prec -gt 0) { return "float($prec)" } else { return 'float' } }
        'time'            { return "time($scale)" }
        'datetime2'       { return "datetime2($scale)" }
        'datetimeoffset'  { return "datetimeoffset($scale)" }
        'char'            { return "char($maxLen)" }
        'varchar'         { if ($maxLen -lt 0) { return 'varchar(max)' } else { return "varchar($maxLen)" } }
        'nchar'           { return "nchar($([int]($maxLen / 2)))" }
        'nvarchar'        { if ($maxLen -lt 0) { return 'nvarchar(max)' } else { return "nvarchar($([int]($maxLen / 2)))" } }
        'binary'          { return "binary($maxLen)" }
        'varbinary'       { if ($maxLen -lt 0) { return 'varbinary(max)' } else { return "varbinary($maxLen)" } }
        default           { return $tn }
    }
}

# A type-valid (but value-irrelevant) boundary literal. Both partitions map to the SAME
# filegroup, so the actual boundary value never matters - it only has to be legal for the type.
function Get-BoundaryLiteral {
    param([string]$TypeName)
    if ([string]::IsNullOrWhiteSpace($TypeName)) { return $null }
    switch -Regex ($TypeName.ToLowerInvariant()) {
        '^(tinyint|smallint|int|bigint|bit|decimal|numeric|money|smallmoney|float|real)$' { '0' ; break }
        '^(date|datetime|datetime2|smalldatetime|datetimeoffset)$' { "'20000101'" ; break }
        '^time$' { "'00:00:00'" ; break }
        '^uniqueidentifier$' { "'00000000-0000-0000-0000-000000000000'" ; break }
        '^(binary|varbinary)$' { '0x00' ; break }
        '^(char|varchar)$' { "''" ; break }
        '^(nchar|nvarchar|sysname)$' { "N''" ; break }
        default { $null }
    }
}

# Resolve the compression clause string for an object given the -Compression mode.
function Resolve-Compression {
    param([string]$CurrentDesc)
    switch ($Compression) {
        'AsIs' { if ([string]::IsNullOrWhiteSpace($CurrentDesc)) { 'NONE' } else { $CurrentDesc.ToUpperInvariant() } }
        'Page' { 'PAGE' }
        'Row'  { 'ROW' }
        'None' { 'NONE' }
    }
}

function Test-CompressionMatches {
    param([string]$CurrentDesc)
    if ($Compression -eq 'AsIs') { return $true }
    $want = Resolve-Compression $CurrentDesc
    $cur  = if ([string]::IsNullOrWhiteSpace($CurrentDesc)) { 'NONE' } else { $CurrentDesc.ToUpperInvariant() }
    return ($want -eq $cur)
}

function Test-AlreadyOnTarget {
    param(
        [string]$DataSpaceType,
        [string]$DataSpaceName,
        [string]$CurrentCompression,
        [switch]$Columnstore
    )
    if (-not $SkipAlreadyOnTarget) { return $false }
    if ([string]$DataSpaceType -ne 'FG') { return $false }
    if ([string]$DataSpaceName -ne $TargetFileGroup) { return $false }
    if ($Columnstore) { return $true }
    return (Test-CompressionMatches $CurrentCompression)
}

function Test-ObjectInScope {
    param([string]$SchemaName, [string]$ObjectName)
    $full = "$SchemaName.$ObjectName"
    if ($Schema -and ($Schema -notcontains $SchemaName)) { return $false }
    if ($IncludeTable -and ($IncludeTable -notcontains $full)) { return $false }
    if ($ExcludeTable -and ($ExcludeTable -contains $full)) { return $false }
    return $true
}

# ONLINE [= ON [(WAIT_AT_LOW_PRIORITY (...))]] fragment, or $null when online is off.
function Get-OnlineOptionSql {
    param([switch]$Enable)
    if (-not $Enable) { return $null }
    if ($LowPriorityAbortAfterMinutes -gt 0) {
        return "ONLINE = ON (WAIT_AT_LOW_PRIORITY (MAX_DURATION = $LowPriorityAbortAfterMinutes MINUTES, ABORT_AFTER_WAIT = $LowPriorityAbortAfterWait))"
    }
    return 'ONLINE = ON'
}

function Add-PreservedIndexOptions {
    param($Opts, $IndexMeta)
    if ($null -eq $IndexMeta) { return }
    $fill = 0
    if ($IndexMeta.PSObject.Properties['FillFactor'] -and $null -ne $IndexMeta.FillFactor -and $IndexMeta.FillFactor -isnot [DBNull]) {
        $fill = [int]$IndexMeta.FillFactor
    }
    if ($fill -gt 0) { $Opts.Add("FILLFACTOR = $fill") }
    if ($IndexMeta.PSObject.Properties['IsPadded'] -and [bool]$IndexMeta.IsPadded) {
        $Opts.Add('PAD_INDEX = ON')
    }
    $isUnique = $false
    if ($IndexMeta.PSObject.Properties['IsUnique'] -and [bool]$IndexMeta.IsUnique) { $isUnique = $true }
    if ($isUnique -and $IndexMeta.PSObject.Properties['IgnoreDupKey'] -and [bool]$IndexMeta.IgnoreDupKey) {
        $Opts.Add('IGNORE_DUP_KEY = ON')
    }
    if ($IndexMeta.PSObject.Properties['AllowRowLocks'] -and -not [bool]$IndexMeta.AllowRowLocks) {
        $Opts.Add('ALLOW_ROW_LOCKS = OFF')
    }
    if ($IndexMeta.PSObject.Properties['AllowPageLocks'] -and -not [bool]$IndexMeta.AllowPageLocks) {
        $Opts.Add('ALLOW_PAGE_LOCKS = OFF')
    }
    if ($IndexMeta.PSObject.Properties['NoRecompute'] -and [bool]$IndexMeta.NoRecompute) {
        $Opts.Add('STATISTICS_NORECOMPUTE = ON')
    }
}

# Build the "WITH (...)" option list for a rowstore CREATE INDEX.
# SuppressOnline forces ONLINE off (rowstore index ops can't run ONLINE on a table that has a
# columnstore index). IndexMeta, when supplied with -DropExisting, preserves fill factor and
# related index options that DROP_EXISTING would otherwise reset to defaults.
function Get-WithOptions {
    param(
        [switch]$DropExisting,
        [string]$Compression,
        [switch]$NoSort,
        [switch]$SuppressOnline,
        $IndexMeta
    )
    $opts = [System.Collections.Generic.List[string]]::new()
    if ($DropExisting) { $opts.Add('DROP_EXISTING = ON') }
    if (-not $NoSort)  { $opts.Add('SORT_IN_TEMPDB = ON') }
    $onlineSql = Get-OnlineOptionSql -Enable:($Online -and -not $SuppressOnline)
    if ($onlineSql)    { $opts.Add($onlineSql) }
    if ($MaxDop)       { $opts.Add("MAXDOP = $MaxDop") }
    if ($Compression)  { $opts.Add("DATA_COMPRESSION = $Compression") }
    if ($DropExisting) { Add-PreservedIndexOptions -Opts $opts -IndexMeta $IndexMeta }
    'WITH (' + ($opts -join ', ') + ')'
}

# Build the "WITH (...)" option list for a columnstore index. No SORT_IN_TEMPDB, and the only
# valid DATA_COMPRESSION values are COLUMNSTORE / COLUMNSTORE_ARCHIVE (preserved from current).
function Get-ColumnstoreWithOptions {
    param([string]$CurrentCompression, $IndexMeta)
    $opts = [System.Collections.Generic.List[string]]::new()
    $opts.Add('DROP_EXISTING = ON')
    $onlineSql = Get-OnlineOptionSql -Enable:$Online
    if ($onlineSql) { $opts.Add($onlineSql) }
    if ($MaxDop) { $opts.Add("MAXDOP = $MaxDop") }
    if ([string]$CurrentCompression -eq 'COLUMNSTORE_ARCHIVE') { $opts.Add('DATA_COMPRESSION = COLUMNSTORE_ARCHIVE') }
    if ($IndexMeta) {
        if ($IndexMeta.PSObject.Properties['AllowRowLocks'] -and -not [bool]$IndexMeta.AllowRowLocks) {
            $opts.Add('ALLOW_ROW_LOCKS = OFF')
        }
        if ($IndexMeta.PSObject.Properties['AllowPageLocks'] -and -not [bool]$IndexMeta.AllowPageLocks) {
            $opts.Add('ALLOW_PAGE_LOCKS = OFF')
        }
    }
    'WITH (' + ($opts -join ', ') + ')'
}

function Get-DropIndexWithSql {
    param([switch]$EnableOnline)
    $parts = [System.Collections.Generic.List[string]]::new()
    $parts.Add("MOVE TO $tgtFG")
    $onlineSql = Get-OnlineOptionSql -Enable:$EnableOnline
    if ($onlineSql) { $parts.Add($onlineSql) }
    'WITH (' + ($parts -join ', ') + ')'
}

function Get-RebuildWithSql {
    param([string]$Compression, [switch]$EnableOnline)
    $parts = [System.Collections.Generic.List[string]]::new()
    $parts.Add("DATA_COMPRESSION = $Compression")
    $onlineSql = Get-OnlineOptionSql -Enable:$EnableOnline
    if ($onlineSql) { $parts.Add($onlineSql) }
    'WITH (' + ($parts -join ', ') + ')'
}

# Normalise a query result (DataTable vs PSObject collection vs single object) to an array of rows.
function ConvertTo-Rows {
    param($Result)
    if ($null -eq $Result) { return @() }
    if ($Result -is [System.Data.DataTable]) { return @($Result.Rows) }
    return @($Result)
}

# --------------------------------------------------------------------------------------------
# Pre-flight: ensure the target filegroup exists and has a data file (create if missing).
# Any creation DDL is collected in $prepBatches and runs first (in the script and on -Execute).
# --------------------------------------------------------------------------------------------
$tgtFG       = Quote-Name $TargetFileGroup
$prepBatches = [System.Collections.Generic.List[string]]::new()

Write-Verbose "Checking target filegroup [$TargetFileGroup] in [$Database] on [$SqlInstance]..."
$fgCheckSql = @"
SELECT fg.name AS FgName, fg.is_read_only AS IsReadOnly,
       (SELECT COUNT(*) FROM sys.database_files df WHERE df.data_space_id = fg.data_space_id) AS FileCount
FROM sys.filegroups fg
WHERE fg.name = N'$($TargetFileGroup -replace "'","''")';
"@
$fgRows  = @(ConvertTo-Rows (Invoke-Query -Sql $fgCheckSql))
$needFG  = ($fgRows.Count -eq 0)
$needFile = $false

if ($needFG) {
    Write-Verbose "Filegroup [$TargetFileGroup] not found - it will be created."
    $prepBatches.Add("ALTER DATABASE $(Quote-Name $Database) ADD FILEGROUP $tgtFG;")
    $needFile = $true
}
else {
    $fgRow = $fgRows[0]
    if ([bool]$fgRow.IsReadOnly) { throw "Target filegroup [$TargetFileGroup] is read-only." }
    if ([int]$fgRow.FileCount -lt 1) {
        Write-Verbose "Filegroup [$TargetFileGroup] exists but has no file - a file will be added."
        $needFile = $true
    }
}

if ($needFile) {
    # Resolve the physical path for the new data file.
    if ([string]::IsNullOrWhiteSpace($NewFilePath)) {
        $dirRows = @(ConvertTo-Rows (Invoke-Query -Sql "SELECT TOP (1) physical_name AS PhysicalName FROM sys.database_files WHERE type = 0 ORDER BY file_id;"))
        if ($dirRows.Count -eq 0) { throw "Could not determine a default data-file directory; pass -NewFilePath explicitly." }
        $dataDir   = Split-Path -Path ([string]$dirRows[0].PhysicalName) -Parent
        $logical   = "$($TargetFileGroup)_data"
        $physical  = Join-Path $dataDir "$logical.ndf"
    }
    else {
        $physical  = $NewFilePath
        $logical   = [System.IO.Path]::GetFileNameWithoutExtension($NewFilePath)
    }
    $physEsc = $physical -replace "'", "''"
    $logEsc  = $logical  -replace "'", "''"
    $addFileSql = @"
ALTER DATABASE $(Quote-Name $Database) ADD FILE
(
    NAME = N'$logEsc',
    FILENAME = N'$physEsc',
    SIZE = $($NewFileSizeMB)MB,
    FILEGROWTH = $($NewFileGrowthMB)MB
) TO FILEGROUP $tgtFG;
"@
    $prepBatches.Add($addFileSql)
    Write-Verbose "Will add file '$logical' ($physical, ${NewFileSizeMB}MB, grow ${NewFileGrowthMB}MB) to [$TargetFileGroup]."
}

# --------------------------------------------------------------------------------------------
# Gather metadata
# --------------------------------------------------------------------------------------------
# Tables: clustered-index info, LOB presence, partition state, current heap compression.
$tableSql = @"
SELECT
    t.object_id                                           AS ObjectId,
    s.name                                                AS SchemaName,
    t.name                                                AS TableName,
    ISNULL(ci.index_id, 0)                                AS ClusteredIndexId,   -- 0 = heap
    ISNULL(ci.type, 0)                                    AS ClusteredIndexType, -- 1 = rowstore CI, 5 = clustered columnstore
    ci.name                                               AS ClusteredIndexName,
    ISNULL(ci.is_unique, 0)                               AS ClusteredIsUnique,
    ISNULL(ci.is_disabled, 0)                             AS ClusteredIsDisabled,
    ds.type                                               AS DataSpaceType,       -- 'FG' or 'PS'
    ds.name                                               AS DataSpaceName,
    CASE WHEN EXISTS (
        -- Known LOB types by base system type (catches alias types and empty tables with
        -- no allocated LOB unit yet). geography/geometry are CLR types stored off-row as LOB_DATA.
        SELECT 1 FROM sys.columns c
        WHERE c.object_id = t.object_id
          AND ( TYPE_NAME(c.system_type_id) IN (N'text', N'ntext', N'image', N'xml', N'geography', N'geometry')
             OR (c.max_length = -1 AND TYPE_NAME(c.system_type_id) IN (N'varchar', N'nvarchar', N'varbinary')) )
    ) OR EXISTS (
        -- Anything actually allocated off-row: a LOB_DATA unit on the base rowstore
        -- structure (heap = index_id 0, clustered = 1). Type-agnostic, so it also catches
        -- arbitrary CLR UDTs. index_id IN (0,1) excludes nonclustered columnstore LOB.
        SELECT 1 FROM sys.partitions p
        JOIN sys.allocation_units au ON au.container_id = p.partition_id AND au.type = 2
        WHERE p.object_id = t.object_id AND p.index_id IN (0, 1)
    ) THEN 1 ELSE 0 END                                   AS HasLob,
    ISNULL((SELECT TOP (1) p.data_compression_desc
            FROM sys.partitions p
            WHERE p.object_id = t.object_id AND p.index_id IN (0,1)), 'NONE') AS CurrentCompression,
    t.is_memory_optimized                                 AS IsMemoryOptimized,
    CASE WHEN EXISTS (SELECT 1 FROM sys.columns c
                      WHERE c.object_id = t.object_id AND c.is_filestream = 1)
         THEN 1 ELSE 0 END                                AS HasFilestream
FROM sys.tables t
JOIN sys.schemas s ON s.schema_id = t.schema_id
LEFT JOIN sys.indexes ci ON ci.object_id = t.object_id AND ci.index_id = 1
LEFT JOIN sys.data_spaces ds ON ds.data_space_id = ISNULL(ci.data_space_id,
            (SELECT TOP(1) h.data_space_id FROM sys.indexes h
             WHERE h.object_id = t.object_id AND h.index_id = 0))
WHERE t.is_ms_shipped = 0
ORDER BY s.name, t.name;
"@

# All rowstore indexes we will (or might) move - clustered + nonclustered only.
$indexSql = @"
SELECT
    i.object_id                       AS ObjectId,
    i.index_id                        AS IndexId,
    i.name                            AS IndexName,
    i.type                            AS IndexType,          -- 1 = clustered, 2 = nonclustered, 5 = CCI, 6 = NC columnstore
    i.is_unique                       AS IsUnique,
    i.is_primary_key                  AS IsPrimaryKey,
    i.is_unique_constraint            AS IsUniqueConstraint,
    i.is_disabled                     AS IsDisabled,
    i.has_filter                      AS HasFilter,
    i.filter_definition               AS FilterDefinition,
    i.fill_factor                     AS [FillFactor],
    i.is_padded                       AS IsPadded,
    i.ignore_dup_key                  AS IgnoreDupKey,
    i.allow_row_locks                 AS AllowRowLocks,
    i.allow_page_locks                AS AllowPageLocks,
    ISNULL(st.no_recompute, 0)        AS NoRecompute,
    ds.type                           AS DataSpaceType,      -- 'FG' or 'PS'
    ds.name                           AS DataSpaceName,
    ISNULL((SELECT TOP (1) p.data_compression_desc
            FROM sys.partitions p
            WHERE p.object_id = i.object_id AND p.index_id = i.index_id), 'NONE') AS CurrentCompression
FROM sys.indexes i
JOIN sys.tables t ON t.object_id = i.object_id AND t.is_ms_shipped = 0
JOIN sys.data_spaces ds ON ds.data_space_id = i.data_space_id
LEFT JOIN sys.stats st ON st.object_id = i.object_id AND st.stats_id = i.index_id
WHERE i.type IN (1, 2, 5, 6)   -- 5/6 = columnstore (processed only with -IncludeColumnstore)
ORDER BY i.object_id, i.index_id;
"@

# Index key/include columns (ordered) for full index reproduction under DROP_EXISTING.
$indexColSql = @"
SELECT
    ic.object_id        AS ObjectId,
    ic.index_id         AS IndexId,
    ic.key_ordinal      AS KeyOrdinal,
    ic.is_included_column AS IsIncluded,
    ic.is_descending_key  AS IsDescending,
    ic.column_id        AS ColumnId,
    c.name              AS ColumnName
FROM sys.index_columns ic
JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
WHERE ic.index_id > 0   -- index_id 1 = clustered, 2..N = each nonclustered (NOT just 2)
ORDER BY ic.object_id, ic.index_id, ic.is_included_column, ic.key_ordinal;
"@

# Columns - used to choose a partition-/index-legal column for heap temp indexes.
$colSql = @"
SELECT
    c.object_id                         AS ObjectId,
    c.column_id                         AS ColumnId,
    c.name                              AS ColumnName,
    ty.name                             AS TypeName,
    TYPE_NAME(c.system_type_id)         AS BaseTypeName,
    ty.is_user_defined                  AS IsUserDefined,
    ty.is_assembly_type                 AS IsAssemblyType,
    c.max_length                        AS MaxLength,
    c.precision                         AS [Precision],
    c.scale                             AS Scale,
    c.is_computed                       AS IsComputed,
    c.is_nullable                       AS IsNullable,
    c.is_sparse                         AS IsSparse,
    c.is_column_set                     AS IsColumnSet
FROM sys.columns c
JOIN sys.types ty ON ty.user_type_id = c.user_type_id
JOIN sys.tables t ON t.object_id = c.object_id AND t.is_ms_shipped = 0
ORDER BY c.object_id, c.column_id;
"@

$tables    = @(ConvertTo-Rows (Invoke-Query -Sql $tableSql))
$indexes   = @(ConvertTo-Rows (Invoke-Query -Sql $indexSql))
$indexCols = @(ConvertTo-Rows (Invoke-Query -Sql $indexColSql))
$columns   = @(ConvertTo-Rows (Invoke-Query -Sql $colSql))

# Per-table size by allocation-unit type (MB). LOB_DATA (type 2) joins on partition_id;
# IN_ROW (1) and ROW_OVERFLOW (3) join on hobt_id.
$sizeSql = @"
SELECT
    p.object_id AS ObjectId,
    CAST(SUM(CASE WHEN au.type IN (1,3) THEN au.total_pages ELSE 0 END) * 8.0 / 1024 AS DECIMAL(18,2)) AS DataMB,
    CAST(SUM(CASE WHEN au.type = 2     THEN au.total_pages ELSE 0 END) * 8.0 / 1024 AS DECIMAL(18,2)) AS LobMB,
    CAST(SUM(au.total_pages) * 8.0 / 1024 AS DECIMAL(18,2)) AS TotalMB
FROM sys.partitions p
JOIN sys.allocation_units au
     ON (au.type IN (1,3) AND au.container_id = p.hobt_id)
     OR (au.type = 2      AND au.container_id = p.partition_id)
JOIN sys.tables t ON t.object_id = p.object_id AND t.is_ms_shipped = 0
GROUP BY p.object_id;
"@
$sizes = @(ConvertTo-Rows (Invoke-Query -Sql $sizeSql))
$sizeByObject = @{}
foreach ($r in $sizes) { $sizeByObject[[int]$r.ObjectId] = $r }

# Index types this script does NOT relocate (XML=3, spatial=4, columnstore=5/6, in-mem hash=7),
# plus full-text indexes and indexed views. Detected here so they're reported rather than
# silently left behind. Type 5 (clustered columnstore) is always handled in the main loop.
# Type 6 (nonclustered columnstore) is moved in the NC loop when -IncludeColumnstore, so only
# flag it otherwise.
$csExclude = if ($IncludeColumnstore) { '0, 1, 2, 5, 6, 7' } else { '0, 1, 2, 5, 7' }
$specialSql = @"
SELECT s.name AS SchemaName, t.name AS TableName, t.object_id AS ObjectId,
       i.name AS IndexName, i.type_desc AS TypeDesc
FROM sys.indexes i
JOIN sys.tables t ON t.object_id = i.object_id AND t.is_ms_shipped = 0
JOIN sys.schemas s ON s.schema_id = t.schema_id
WHERE i.type NOT IN ($csExclude)
UNION ALL
SELECT s.name, t.name, t.object_id, N'(full-text index)', N'FULLTEXT'
FROM sys.fulltext_indexes fi
JOIN sys.tables t ON t.object_id = fi.object_id AND t.is_ms_shipped = 0
JOIN sys.schemas s ON s.schema_id = t.schema_id
UNION ALL
SELECT s.name, v.name, v.object_id, i.name, N'INDEXED VIEW'
FROM sys.views v
JOIN sys.schemas s ON s.schema_id = v.schema_id
JOIN sys.indexes i ON i.object_id = v.object_id AND i.index_id > 0
WHERE v.is_ms_shipped = 0;
"@
$specialIdx = @(ConvertTo-Rows (Invoke-Query -Sql $specialSql))

function Get-Size {
    param([int]$ObjectId, [string]$Which)
    if ($sizeByObject.ContainsKey($ObjectId)) { return [decimal]$sizeByObject[$ObjectId].$Which }
    return [decimal]0
}

# Honour -OrderBy after sizes are known. Default Name preserves the historical schema/table order.
$tables = switch ($OrderBy) {
    'SizeAsc'  { @($tables | Sort-Object @{ Expression = { Get-Size -ObjectId ([int]$_.ObjectId) -Which 'TotalMB' } }, SchemaName, TableName) }
    'SizeDesc' { @($tables | Sort-Object @{ Expression = { Get-Size -ObjectId ([int]$_.ObjectId) -Which 'TotalMB' }; Descending = $true }, SchemaName, TableName) }
    default    { @($tables | Sort-Object SchemaName, TableName) }
}

# Per-object report rows (populated during classification, used by -ReportOnly).
$report = [System.Collections.Generic.List[object]]::new()
function Add-Report {
    param(
        [string]$Schema,
        [string]$Table,
        [string]$Structure,
        [bool]$Lob,
        [string]$Path,
        [int]$ObjectId,
        [switch]$NoSize
    )
    $ncCount = 0
    if ($idxByObject.ContainsKey($ObjectId)) {
        $ncCount = @($idxByObject[$ObjectId] | Where-Object { [int]$_.IndexType -eq 2 }).Count
    }
    $dataMb = [decimal]0
    $lobMb  = [decimal]0
    $totMb  = [decimal]0
    if (-not $NoSize) {
        $dataMb = Get-Size -ObjectId $ObjectId -Which 'DataMB'
        $lobMb  = Get-Size -ObjectId $ObjectId -Which 'LobMB'
        $totMb  = Get-Size -ObjectId $ObjectId -Which 'TotalMB'
    }
    $report.Add([pscustomobject]@{
        ObjectId  = $ObjectId
        Schema    = $Schema
        Table     = $Table
        Structure = $Structure
        LOB       = $(if ($Lob) { 'Y' } else { '' })
        NCIdx     = $ncCount
        DataMB    = $dataMb
        LobMB     = $lobMb
        TotalMB   = $totMb
        Path      = $Path
    })
}

# Index columns by object_id\index_id
$colsByIndex = @{}
foreach ($r in $indexCols) {
    $key = "$($r.ObjectId)`:$($r.IndexId)"
    if (-not $colsByIndex.ContainsKey($key)) { $colsByIndex[$key] = [System.Collections.Generic.List[object]]::new() }
    $colsByIndex[$key].Add($r)
}
# Columns by object_id
$colsByObject = @{}
foreach ($r in $columns) {
    if (-not $colsByObject.ContainsKey([int]$r.ObjectId)) { $colsByObject[[int]$r.ObjectId] = [System.Collections.Generic.List[object]]::new() }
    $colsByObject[[int]$r.ObjectId].Add($r)
}
# Indexes by object_id
$idxByObject = @{}
foreach ($r in $indexes) {
    if (-not $idxByObject.ContainsKey([int]$r.ObjectId)) { $idxByObject[[int]$r.ObjectId] = [System.Collections.Generic.List[object]]::new() }
    $idxByObject[[int]$r.ObjectId].Add($r)
}

$lobUnsafeTypes = @('text', 'ntext', 'image', 'xml', 'timestamp', 'rowversion',
                    'geography', 'geometry', 'hierarchyid', 'sql_variant')

$fixedWidthTypes = @('bit', 'tinyint', 'smallint', 'int', 'bigint', 'decimal', 'numeric',
                     'money', 'smallmoney', 'float', 'real', 'date', 'time', 'datetime',
                     'datetime2', 'smalldatetime', 'datetimeoffset', 'uniqueidentifier',
                     'char', 'nchar', 'binary', 'timestamp', 'rowversion')

function Test-PartitionLegal {
    param($Col)
    if ($null -eq $Col) { return $false }
    if ([bool]$Col.IsComputed) { return $false }
    # Alias and CLR types cannot be partitioning columns (CREATE PARTITION FUNCTION).
    if (Test-AliasOrClrType $Col) { return $false }
    $tn = Get-BaseTypeName $Col
    if ($lobUnsafeTypes -contains $tn) { return $false }
    if ($tn -in @('varchar','nvarchar','varbinary') -and [int]$Col.MaxLength -eq -1) { return $false }
    return $true
}

# Clustered-index key candidate for a heap temp CI: not computed / sparse / column_set,
# base type usable as a key, and within the 900-byte clustered key limit.
function Test-ClusteredKeyLegal {
    param($Col)
    if ($null -eq $Col) { return $false }
    if ([bool]$Col.IsComputed) { return $false }
    if ($Col.PSObject.Properties['IsSparse'] -and [bool]$Col.IsSparse) { return $false }
    if ($Col.PSObject.Properties['IsColumnSet'] -and [bool]$Col.IsColumnSet) { return $false }
    if ($Col.PSObject.Properties['IsAssemblyType'] -and [bool]$Col.IsAssemblyType) { return $false }
    $tn = Get-BaseTypeName $Col
    if ($lobUnsafeTypes -contains $tn) { return $false }
    if ($tn -in @('varchar','nvarchar','varbinary') -and [int]$Col.MaxLength -eq -1) { return $false }
    $bytes = Get-IndexKeyBytes $Col
    if ($bytes -le 0 -or $bytes -gt 900) { return $false }
    return $true
}

function Test-FixedWidthType {
    param($Col)
    $tn = Get-BaseTypeName $Col
    return ($fixedWidthTypes -contains $tn)
}

function Get-IndexKeyBytes {
    param($Col)
    $tn = Get-BaseTypeName $Col
    $maxLen = [int]$Col.MaxLength
    $prec   = 0
    $scale  = 0
    if ($Col.PSObject.Properties['Precision']) { $prec  = [int]$Col.Precision }
    if ($Col.PSObject.Properties['Scale'])     { $scale = [int]$Col.Scale }
    switch ($tn) {
        'bit'              { return 1 }
        'tinyint'          { return 1 }
        'smallint'         { return 2 }
        'int'              { return 4 }
        'bigint'           { return 8 }
        'smallmoney'       { return 4 }
        'money'            { return 8 }
        'smalldatetime'    { return 4 }
        'datetime'         { return 8 }
        'date'             { return 3 }
        'real'             { return 4 }
        'float'            { if ($prec -gt 0 -and $prec -le 24) { return 4 } else { return 8 } }
        'uniqueidentifier' { return 16 }
        'decimal'          {
            if ($prec -le 9)  { return 5 }
            if ($prec -le 19) { return 9 }
            if ($prec -le 28) { return 13 }
            return 17
        }
        'numeric'          {
            if ($prec -le 9)  { return 5 }
            if ($prec -le 19) { return 9 }
            if ($prec -le 28) { return 13 }
            return 17
        }
        'time'             {
            if ($scale -le 2) { return 3 }
            if ($scale -le 4) { return 4 }
            return 5
        }
        'datetime2'        {
            if ($scale -le 2) { return 6 }
            if ($scale -le 4) { return 7 }
            return 8
        }
        'datetimeoffset'   {
            if ($scale -le 2) { return 8 }
            if ($scale -le 4) { return 9 }
            return 10
        }
        'char'             { return $maxLen }
        'nchar'            { return $maxLen }
        'binary'           { return $maxLen }
        'varchar'          { if ($maxLen -lt 0) { return 901 } else { return $maxLen } }
        'nvarchar'         { if ($maxLen -lt 0) { return 901 } else { return $maxLen } }
        'varbinary'        { if ($maxLen -lt 0) { return 901 } else { return $maxLen } }
        default            { return 901 }
    }
}

# Prefer the narrowest fixed-width legal column; fall back to the narrowest variable-width
# column that still fits the 900-byte clustered key limit.
function Select-HeapKeyColumn {
    param([int]$ObjectId, [switch]$RequirePartitionLegal)
    if (-not $colsByObject.ContainsKey($ObjectId)) { return $null }
    $cands = @($colsByObject[$ObjectId] | Where-Object {
        (Test-ClusteredKeyLegal $_) -and
        (-not $RequirePartitionLegal -or (Test-PartitionLegal $_))
    })
    if ($cands.Count -eq 0) { return $null }
    return ($cands | Sort-Object `
        @{ Expression = { if (Test-FixedWidthType $_) { 0 } else { 1 } } },
        @{ Expression = { Get-IndexKeyBytes $_ } },
        @{ Expression = { [int]$_.ColumnId } } |
        Select-Object -First 1)
}

function Get-IndexMeta {
    param([int]$ObjectId, [int]$IndexId)
    if (-not $idxByObject.ContainsKey($ObjectId)) { return $null }
    return ($idxByObject[$ObjectId] | Where-Object { [int]$_.IndexId -eq $IndexId } | Select-Object -First 1)
}

function Get-KeyColumnList {
    param($ObjectId, $IndexId)
    $key = "$ObjectId`:$IndexId"
    if (-not $colsByIndex.ContainsKey($key)) { return $null }
    $keyCols = $colsByIndex[$key] | Where-Object { -not [bool]$_.IsIncluded -and [int]$_.KeyOrdinal -gt 0 } |
               Sort-Object { [int]$_.KeyOrdinal }
    ($keyCols | ForEach-Object {
        (Quote-Name $_.ColumnName) + ($(if ([bool]$_.IsDescending) { ' DESC' } else { ' ASC' }))
    }) -join ', '
}

function Get-IncludeColumnList {
    param($ObjectId, $IndexId)
    $key = "$ObjectId`:$IndexId"
    if (-not $colsByIndex.ContainsKey($key)) { return $null }
    $inc = $colsByIndex[$key] | Where-Object { [bool]$_.IsIncluded } | Sort-Object { [int]$_.KeyOrdinal }, { [string]$_.ColumnName }
    if (-not $inc) { return $null }
    ($inc | ForEach-Object { Quote-Name $_.ColumnName }) -join ', '
}

function Get-FirstKeyColumnName {
    param($ObjectId, $IndexId)
    $key = "$ObjectId`:$IndexId"
    $first = $colsByIndex[$key] | Where-Object { -not [bool]$_.IsIncluded -and [int]$_.KeyOrdinal -eq 1 } | Select-Object -First 1
    if ($first) { [string]$first.ColumnName } else { $null }
}

# All participating columns of a (nonclustered) columnstore index, ordered by column_id.
# Columnstore columns have no key order, so every row is taken regardless of key_ordinal.
function Get-ColumnstoreColumnList {
    param($ObjectId, $IndexId)
    $key = "$ObjectId`:$IndexId"
    if (-not $colsByIndex.ContainsKey($key)) { return $null }
    $cols = $colsByIndex[$key] | Sort-Object { [int]$_.ColumnId }
    if (-not $cols) { return $null }
    ($cols | ForEach-Object { Quote-Name $_.ColumnName }) -join ', '
}

function Test-IncludeHasLob {
    param($ObjectId, $IndexId)
    $key = "$ObjectId`:$IndexId"
    if (-not $colsByIndex.ContainsKey($key)) { return $false }
    $incNames = $colsByIndex[$key] | Where-Object { [bool]$_.IsIncluded } | ForEach-Object { [string]$_.ColumnName }
    if (-not $incNames) { return $false }
    if (-not $colsByObject.ContainsKey([int]$ObjectId)) { return $false }
    $objCols = $colsByObject[[int]$ObjectId]
    foreach ($n in $incNames) {
        $c = $objCols | Where-Object { [string]$_.ColumnName -eq $n } | Select-Object -First 1
        if ($c) {
            $tn = Get-BaseTypeName $c
            if ($tn -in @('text','ntext','image','xml','geography','geometry')) { return $true }
            if ($tn -in @('varchar','nvarchar','varbinary') -and [int]$c.MaxLength -eq -1) { return $true }
        }
    }
    return $false
}

function Get-PartitionSetupSql {
    param(
        [string]$PartitionFunction,
        [string]$PartitionScheme,
        [string]$TypeSpec,
        [string]$Literal
    )
    $qPartitionFunction = Quote-Name $PartitionFunction
    $qPartitionScheme   = Quote-Name $PartitionScheme
    @"
IF EXISTS (SELECT 1 FROM sys.partition_schemes   WHERE name = N'$PartitionScheme') DROP PARTITION SCHEME $qPartitionScheme;
IF EXISTS (SELECT 1 FROM sys.partition_functions WHERE name = N'$PartitionFunction') DROP PARTITION FUNCTION $qPartitionFunction;
CREATE PARTITION FUNCTION $qPartitionFunction ($TypeSpec) AS RANGE RIGHT FOR VALUES ($Literal);
CREATE PARTITION SCHEME   $qPartitionScheme AS PARTITION $qPartitionFunction ALL TO ($tgtFG);
"@
}

# --------------------------------------------------------------------------------------------
# Emit / collect batches
# --------------------------------------------------------------------------------------------
$batches   = [System.Collections.Generic.List[string]]::new()
$skips     = [System.Collections.Generic.List[string]]::new()
function Add-Batch { param([string]$Sql) $batches.Add($Sql.Trim()) }

foreach ($t in $tables) {
    $schemaName = [string]$t.SchemaName
    $tableName  = [string]$t.TableName
    $full       = "$schemaName.$tableName"
    $qFull      = (Quote-Name $schemaName) + '.' + (Quote-Name $tableName)
    $objId      = [int]$t.ObjectId

    if ($LogToScreen) {
        Write-Host "Evaluating object: $full ..." -ForegroundColor Cyan
    }

    if (-not (Test-ObjectInScope -SchemaName $schemaName -ObjectName $tableName)) { continue }

    # ---- skip conditions ------------------------------------------------------------------
    if ([bool]$t.IsMemoryOptimized) {
        $skips.Add("$full : memory-optimized table - filegroup move not applicable.")
        Add-Report -Schema $schemaName -Table $tableName -Structure 'Mem-opt' -Lob ([int]$t.HasLob -eq 1) -Path 'SKIPPED: memory-optimized' -ObjectId $objId
        continue
    }
    if ([bool]$t.HasFilestream) {
        $skips.Add("$full : has FILESTREAM column(s) - needs FILESTREAM filegroup handling.")
        Add-Report -Schema $schemaName -Table $tableName -Structure 'Table' -Lob ([int]$t.HasLob -eq 1) -Path 'SKIPPED: FILESTREAM' -ObjectId $objId
        continue
    }
    if ([string]$t.DataSpaceType -eq 'PS') {
        $skips.Add("$full : already partitioned - moving to a single filegroup conflicts with the partition scheme.")
        Add-Report -Schema $schemaName -Table $tableName -Structure 'Partitioned' -Lob ([int]$t.HasLob -eq 1) -Path 'SKIPPED: already partitioned' -ObjectId $objId
        continue
    }
    # Clustered COLUMNSTORE index also occupies index_id 1 but is type 5 (no key columns).
    # Without -IncludeColumnstore it is skipped (it must NOT be rebuilt as a rowstore index).
    $isCCI = ([int]$t.ClusteredIndexId -eq 1 -and [int]$t.ClusteredIndexType -ne 1)
    if ($isCCI -and -not $IncludeColumnstore) {
        $skips.Add("$full : clustered columnstore index - not relocated (re-run with -IncludeColumnstore, or CREATE CLUSTERED COLUMNSTORE INDEX ... WITH (DROP_EXISTING = ON) ON [$TargetFileGroup]).")
        Add-Report -Schema $schemaName -Table $tableName -Structure 'Clustered columnstore' -Lob ([int]$t.HasLob -eq 1) -Path 'SKIPPED: clustered columnstore' -ObjectId $objId
        continue
    }
    if ([int]$t.ClusteredIndexId -eq 1 -and [bool]$t.ClusteredIsDisabled) {
        $skips.Add("$full : clustered index is disabled - skipped so DROP_EXISTING does not fail or silently re-enable it. Rebuild or drop the disabled index first.")
        Add-Report -Schema $schemaName -Table $tableName -Structure 'Disabled clustered' -Lob ([int]$t.HasLob -eq 1) -Path 'SKIPPED: disabled clustered index' -ObjectId $objId
        continue
    }

    $isHeap   = ([int]$t.ClusteredIndexId -eq 0)
    $hasLob   = ([int]$t.HasLob -eq 1)
    $resolved = Resolve-Compression ([string]$t.CurrentCompression)
    $pathLabel = ''
    $structure = ''
    $ciMeta    = Get-IndexMeta -ObjectId $objId -IndexId 1

    # Rowstore index ops can't run ONLINE on a table that has any columnstore index
    # (clustered = this is a CCI table; nonclustered = a type-6 index exists). Columnstore
    # rebuilds themselves keep ONLINE - only the rowstore ops on such tables are forced offline.
    $tableHasCs = $isCCI -or (
        $idxByObject.ContainsKey($objId) -and
        @($idxByObject[$objId] | Where-Object { [int]$_.IndexType -eq 6 }).Count -gt 0
    )
    $onlineEff  = ($Online -and -not $tableHasCs)
    if ($Online -and $tableHasCs) {
        $skips.Add("$full : rowstore index moves run OFFLINE here (ONLINE is not allowed on a table with a columnstore index).")
    }

    $tableAlreadyOnTarget = Test-AlreadyOnTarget -DataSpaceType ([string]$t.DataSpaceType) `
        -DataSpaceName ([string]$t.DataSpaceName) -CurrentCompression ([string]$t.CurrentCompression) `
        -Columnstore:$isCCI

    # Names for the transient partition objects (object-scoped so they never collide).
    $pf = "ZZ_MoveFG_pf_$objId"
    $ps = "ZZ_MoveFG_ps_$objId"
    $qpf = Quote-Name $pf
    $qps = Quote-Name $ps

    $emittedTableMove = $false
    $headerAdded = $false

    if ($tableAlreadyOnTarget) {
        $pathLabel = 'Already on target'
        if ($isCCI) { $structure = 'Clustered columnstore' }
        elseif ($isHeap) { $structure = 'Heap' }
        else { $structure = 'Clustered' }
    }
    # ---- CLUSTERED COLUMNSTORE (only reached with -IncludeColumnstore) ---------------------
    elseif ($isCCI) {
        $structure = 'Clustered columnstore'
        $pathLabel = 'Clustered columnstore rebuild'
        $qci = Quote-Name ([string]$t.ClusteredIndexName)
        # CCI takes no column list; its rebuild relocates the columnstore segments (LOB_DATA) too.
        # Rowstore -Compression does not apply; columnstore compression is preserved as-is.
        if (-not $headerAdded) {
            Add-Batch "-- ===== $full =====  (heap=$isHeap, lob=$hasLob, cci=$isCCI, compression=$resolved)"
            $headerAdded = $true
        }
        Add-Batch "CREATE CLUSTERED COLUMNSTORE INDEX $qci ON $qFull`n$(Get-ColumnstoreWithOptions -CurrentCompression ([string]$t.CurrentCompression) -IndexMeta $ciMeta)`nON $tgtFG;"
        $emittedTableMove = $true
    }
    # ---- CLUSTERED TABLE ------------------------------------------------------------------
    elseif (-not $isHeap) {
        $structure = 'Clustered'
        $ciName  = [string]$t.ClusteredIndexName
        $qci     = Quote-Name $ciName
        $unique  = if ([int]$t.ClusteredIsUnique -eq 1) { 'UNIQUE ' } else { '' }
        $keyList = Get-KeyColumnList -ObjectId $objId -IndexId 1
        $with    = Get-WithOptions -DropExisting -Compression $resolved -SuppressOnline:$tableHasCs -IndexMeta $ciMeta

        if (-not $hasLob) {
            $pathLabel = 'Clustered rebuild'
            if (-not $headerAdded) {
                Add-Batch "-- ===== $full =====  (heap=$isHeap, lob=$hasLob, cci=$isCCI, compression=$resolved)"
                $headerAdded = $true
            }
            Add-Batch "CREATE ${unique}CLUSTERED INDEX $qci ON $qFull ($keyList)`n$with`nON $tgtFG;"
            $emittedTableMove = $true
        }
        else {
            # Partition-scheme trick: rewrite incl. LOB_DATA onto target FG, then de-partition.
            $partColName = Get-FirstKeyColumnName -ObjectId $objId -IndexId 1
            $partCol     = $null
            if ($colsByObject.ContainsKey($objId)) {
                $partCol = $colsByObject[$objId] | Where-Object { [string]$_.ColumnName -eq $partColName } | Select-Object -First 1
            }
            $baseType    = if ($partCol) { Get-BaseTypeName $partCol } else { $null }
            $literal     = if ($partCol) { Get-BoundaryLiteral $baseType } else { $null }
            $typeSpec    = if ($partCol) { Get-SqlTypeSpec $partCol } else { $null }

            if (-not $partCol -or -not (Test-PartitionLegal $partCol) -or -not $literal -or -not $typeSpec) {
                $pathLabel = "Clustered in-row only (LOB left; key '$partColName' not partitionable)"
                $skips.Add("$full : LOB present but the clustered key's leading column ('$partColName') is not partition-legal - in-row moved, LOB_DATA left in place. Recreate the table manually to relocate LOB.")
                if (-not $headerAdded) {
                    Add-Batch "-- ===== $full =====  (heap=$isHeap, lob=$hasLob, cci=$isCCI, compression=$resolved)"
                    $headerAdded = $true
                }
                Add-Batch "CREATE ${unique}CLUSTERED INDEX $qci ON $qFull ($keyList)`n$with`nON $tgtFG;"
                $emittedTableMove = $true
            }
            else {
                $pathLabel = 'Clustered + LOB partition move'
                $qPartCol = Quote-Name $partColName
                if (-not $headerAdded) {
                    Add-Batch "-- ===== $full =====  (heap=$isHeap, lob=$hasLob, cci=$isCCI, compression=$resolved)"
                    $headerAdded = $true
                }
                Add-Batch (Get-PartitionSetupSql -PartitionFunction $pf -PartitionScheme $ps -TypeSpec $typeSpec -Literal $literal)
                Add-Batch "CREATE ${unique}CLUSTERED INDEX $qci ON $qFull ($keyList)`n$with`nON $qps ($qPartCol);"
                Add-Batch "CREATE ${unique}CLUSTERED INDEX $qci ON $qFull ($keyList)`n$with`nON $tgtFG;"
                Add-Batch "DROP PARTITION SCHEME $qps;`nDROP PARTITION FUNCTION $qpf;"
                $emittedTableMove = $true
            }
        }
    }
    # ---- HEAP -----------------------------------------------------------------------------
    else {
        $structure = 'Heap'
        $tmp  = "ZZ_MoveFG_CI_$objId"
        $qtmp = Quote-Name $tmp
        $requirePart = $hasLob
        $keyCol = Select-HeapKeyColumn -ObjectId $objId -RequirePartitionLegal:$requirePart
        if (-not $keyCol -and $hasLob) {
            # No partition-legal key: still try an in-row heap move, and warn that LOB stays put.
            $keyCol = Select-HeapKeyColumn -ObjectId $objId
        }
        if (-not $keyCol) {
            $skips.Add("$full : heap has no index-legal column for a temporary clustered index - skipped.")
            Add-Report -Schema $schemaName -Table $tableName -Structure 'Heap' -Lob $hasLob -Path 'SKIPPED: no index-legal column' -ObjectId $objId
            continue
        }
        $qKeyCol = Quote-Name $keyCol.ColumnName
        $baseType = Get-BaseTypeName $keyCol
        $literal  = Get-BoundaryLiteral $baseType
        $typeSpec = Get-SqlTypeSpec $keyCol
        $canPartition = $hasLob -and (Test-PartitionLegal $keyCol) -and $literal -and $typeSpec

        if (-not $hasLob -or -not $canPartition) {
            if ($hasLob -and -not $canPartition) {
                $pathLabel = "Heap in-row only (LOB left; key '$($keyCol.ColumnName)' not partitionable)"
                $skips.Add("$full : LOB present but no partition-legal temporary clustered key is available - in-row moved, LOB_DATA left in place.")
            }
            else {
                $pathLabel = 'Heap move (temp CI)'
            }
            if (-not $headerAdded) {
                Add-Batch "-- ===== $full =====  (heap=$isHeap, lob=$hasLob, cci=$isCCI, compression=$resolved)"
                $headerAdded = $true
            }
            Add-Batch "CREATE CLUSTERED INDEX $qtmp ON $qFull ($qKeyCol) $(Get-WithOptions -SuppressOnline:$tableHasCs) ON $tgtFG;"
            Add-Batch "DROP INDEX $qtmp ON $qFull $(Get-DropIndexWithSql -EnableOnline:$onlineEff);"
            $emittedTableMove = $true
        }
        else {
            $pathLabel = 'Heap + LOB partition move'
            if (-not $headerAdded) {
                Add-Batch "-- ===== $full =====  (heap=$isHeap, lob=$hasLob, cci=$isCCI, compression=$resolved)"
                $headerAdded = $true
            }
            Add-Batch (Get-PartitionSetupSql -PartitionFunction $pf -PartitionScheme $ps -TypeSpec $typeSpec -Literal $literal)
            Add-Batch "CREATE CLUSTERED INDEX $qtmp ON $qFull ($qKeyCol) $(Get-WithOptions -SuppressOnline:$tableHasCs) ON $qps ($qKeyCol);"
            # De-partition onto the plain target FG (LOB already relocated), THEN drop to a heap.
            # Dropping a *partitioned* clustered index WITH (MOVE TO <single FG>) is not reliably
            # allowed, so we de-partition first via DROP_EXISTING.
            Add-Batch "CREATE CLUSTERED INDEX $qtmp ON $qFull ($qKeyCol) $(Get-WithOptions -DropExisting -SuppressOnline:$tableHasCs) ON $tgtFG;"
            Add-Batch "DROP INDEX $qtmp ON $qFull $(Get-DropIndexWithSql -EnableOnline:$onlineEff);"
            Add-Batch "DROP PARTITION SCHEME $qps;`nDROP PARTITION FUNCTION $qpf;"
            $emittedTableMove = $true
        }

        # Re-apply compression to the heap (dropping the temp CI leaves an uncompressed heap).
        if ($emittedTableMove -and $resolved -ne 'NONE') {
            Add-Batch "ALTER TABLE $qFull REBUILD $(Get-RebuildWithSql -Compression $resolved -EnableOnline:$onlineEff);"
        }
    }

    # ---- NONCLUSTERED INDEXES -------------------------------------------------------------
    $ncMoved = 0
    if ($idxByObject.ContainsKey($objId)) {
        $ncTypes = if ($IncludeColumnstore) { @(2, 6) } else { @(2) }
        foreach ($ix in ($idxByObject[$objId] | Where-Object { $ncTypes -contains [int]$_.IndexType })) {
            if ([string]$ix.DataSpaceType -eq 'PS') {
                $skips.Add("$full.$($ix.IndexName) : partitioned nonclustered index - skipped.")
                continue
            }
            if ([bool]$ix.IsDisabled) {
                $skips.Add("$full.$($ix.IndexName) : disabled index - skipped so DROP_EXISTING does not silently re-enable it.")
                continue
            }
            $ixIsCs = ([int]$ix.IndexType -eq 6)
            if (Test-AlreadyOnTarget -DataSpaceType ([string]$ix.DataSpaceType) -DataSpaceName ([string]$ix.DataSpaceName) `
                    -CurrentCompression ([string]$ix.CurrentCompression) -Columnstore:$ixIsCs) {
                continue
            }
            $ixName  = [string]$ix.IndexName
            $qix     = Quote-Name $ixName

            if (-not $headerAdded) {
                Add-Batch "-- ===== $full =====  (heap=$isHeap, lob=$hasLob, cci=$isCCI, compression=$resolved)"
                $headerAdded = $true
            }

            # Nonclustered columnstore: distinct syntax (column list, columnstore compression).
            if ($ixIsCs) {
                $cols = Get-ColumnstoreColumnList -ObjectId $objId -IndexId ([int]$ix.IndexId)
                Add-Batch "CREATE NONCLUSTERED COLUMNSTORE INDEX $qix ON $qFull ($cols)`n$(Get-ColumnstoreWithOptions -CurrentCompression ([string]$ix.CurrentCompression) -IndexMeta $ix)`nON $tgtFG;"
                $ncMoved++
                continue
            }

            $ixUniq  = if ([int]$ix.IsUnique -eq 1) { 'UNIQUE ' } else { '' }
            $ixKeys  = Get-KeyColumnList   -ObjectId $objId -IndexId ([int]$ix.IndexId)
            $ixIncl  = Get-IncludeColumnList -ObjectId $objId -IndexId ([int]$ix.IndexId)
            $ixComp  = Resolve-Compression ([string]$ix.CurrentCompression)
            $ixWith  = Get-WithOptions -DropExisting -Compression $ixComp -SuppressOnline:$tableHasCs -IndexMeta $ix

            if (Test-IncludeHasLob -ObjectId $objId -IndexId ([int]$ix.IndexId)) {
                $skips.Add("$full.$ixName : nonclustered index has LOB included column(s); in-row moved, the index's own LOB allocation may remain on the source FG.")
            }

            $stmt = "CREATE ${ixUniq}NONCLUSTERED INDEX $qix ON $qFull ($ixKeys)"
            if ($ixIncl) { $stmt += " INCLUDE ($ixIncl)" }
            if ([int]$ix.HasFilter -eq 1 -and $ix.FilterDefinition) { $stmt += " WHERE $($ix.FilterDefinition)" }
            $stmt += "`n$ixWith`nON $tgtFG;"
            Add-Batch $stmt
            $ncMoved++
        }
    }

    if (-not $emittedTableMove -and $ncMoved -eq 0) {
        if ($tableAlreadyOnTarget) {
            $skips.Add("$full : already on [$TargetFileGroup] with matching compression - skipped (-SkipAlreadyOnTarget).")
            Add-Report -Schema $schemaName -Table $tableName -Structure $structure -Lob $hasLob -Path 'SKIPPED: already on target' -ObjectId $objId
        }
        else {
            Add-Report -Schema $schemaName -Table $tableName -Structure $structure -Lob $hasLob -Path $pathLabel -ObjectId $objId
        }
        continue
    }

    if ($tableAlreadyOnTarget -and $ncMoved -gt 0) {
        $pathLabel = 'Already on target (nonclustered indexes moved)'
    }

    Add-Report -Schema $schemaName -Table $tableName -Structure $structure -Lob $hasLob -Path $pathLabel -ObjectId $objId
}

# Warn about index types this script does not relocate (left on their current filegroup).
# Report rows for these objects carry no size so table MB is not double-counted.
foreach ($si in $specialIdx) {
    $sFull = "$($si.SchemaName).$($si.TableName)"
    if (-not (Test-ObjectInScope -SchemaName ([string]$si.SchemaName) -ObjectName ([string]$si.TableName))) { continue }
    $kind = [string]$si.TypeDesc
    $skips.Add("$sFull.$($si.IndexName) : $kind - NOT moved (needs bespoke handling); left on its current filegroup.")
    Add-Report -Schema ([string]$si.SchemaName) -Table ([string]$si.TableName) -Structure $kind -Lob $false -Path "SKIPPED: $kind (not relocated)" -ObjectId ([int]$si.ObjectId) -NoSize
}

# --------------------------------------------------------------------------------------------
# -ReportOnly : classify + size every object, emit no DDL.
# --------------------------------------------------------------------------------------------
if ($ReportOnly) {
    $ordered = $report | Sort-Object -Property TotalMB -Descending

    $ordered | Format-Table -Property Schema, Table, Structure, LOB, NCIdx, DataMB, LobMB, TotalMB, Path -AutoSize | Out-Host

    $moved      = @($report | Where-Object { $_.Path -notlike 'SKIPPED:*' })
    $skippedRpt = @($report | Where-Object { $_.Path -like  'SKIPPED:*' })
    $lobLeft    = @($report | Where-Object { $_.Path -like  '*LOB left*' })

    # Totals use unique object ids so a table that also has XML / spatial / full-text /
    # indexed-view rows is not counted twice.
    $uniqueSized = @($report | Group-Object ObjectId | ForEach-Object {
        $withSize = @($_.Group | Where-Object { [decimal]$_.TotalMB -gt 0 -or [decimal]$_.DataMB -gt 0 -or [decimal]$_.LobMB -gt 0 })
        if ($withSize.Count -gt 0) { $withSize[0] } else { $_.Group[0] }
    })

    $totalData  = ($uniqueSized | Measure-Object DataMB  -Sum).Sum
    $totalLob   = ($uniqueSized | Measure-Object LobMB   -Sum).Sum
    $totalAll   = ($uniqueSized | Measure-Object TotalMB -Sum).Sum
    $movedSized = @($moved | Group-Object ObjectId | ForEach-Object { $_.Group[0] })
    $largest    = ($movedSized | Measure-Object TotalMB -Maximum).Maximum
    if (-not $totalData) { $totalData = 0 }
    if (-not $totalLob)  { $totalLob  = 0 }
    if (-not $totalAll)  { $totalAll  = 0 }
    if (-not $largest)   { $largest   = 0 }

    $movedTables   = @($moved | Where-Object { $_.Structure -ne 'INDEXED VIEW' -and $_.Path -notlike 'SKIPPED:*' } |
                       Group-Object ObjectId)
    $skippedTables = @($skippedRpt | Group-Object ObjectId)

    Write-Host ""
    Write-Host "==== Filegroup move report: [$Database] -> [$TargetFileGroup] ====" -ForegroundColor Cyan
    Write-Host ("  Tables to move        : {0}" -f $movedTables.Count)
    Write-Host ("  Tables skipped        : {0}" -f $skippedTables.Count)
    Write-Host ("  Tables w/ LOB left    : {0}" -f $lobLeft.Count)
    Write-Host ("  Data (in-row+ovf)     : {0:N0} MB" -f $totalData)
    Write-Host ("  LOB data              : {0:N0} MB" -f $totalLob)
    Write-Host ("  Total to relocate     : {0:N0} MB ({1:N1} GB)" -f $totalAll, ($totalAll / 1024))
    Write-Host ("  Largest single object : {0:N0} MB  <- transient headroom on [$TargetFileGroup]" -f $largest)
    Write-Host ""
    Write-Host "  Sizing guidance:" -ForegroundColor Yellow
    Write-Host ("    - Pre-size [$TargetFileGroup] to ~{0:N0} MB (it ends up holding all moved data)." -f $totalAll)
    Write-Host ("    - Add headroom of at least the largest object (~{0:N0} MB); LOB tables briefly double-write." -f $largest)
    Write-Host  "    - Heap + LOB moves rewrite the table several times (temp clustered index onto a"
    Write-Host  "      partition scheme, de-partition onto the target FG, then DROP back to a heap)."
    Write-Host  "      Budget extra free space and log for that write amplification; a compression"
    Write-Host  "      rebuild afterwards (ALTER TABLE ... REBUILD) adds another full pass."
    Write-Host  "    - SORT_IN_TEMPDB routes sort space to tempdb (~largest index); size tempdb accordingly."
    Write-Host  "    - In FULL recovery these rebuilds are fully logged; watch the log / take log backups."
    if ($skippedRpt.Count -gt 0 -or $lobLeft.Count -gt 0) {
        Write-Host ""
        Write-Host "  Skipped / partial (see Path column above):" -ForegroundColor Yellow
        @($skippedRpt + $lobLeft) | Sort-Object Schema, Table -Unique |
            ForEach-Object { Write-Host ("    - {0}.{1}: {2}" -f $_.Schema, $_.Table, $_.Path) }
    }

    if ($ReportCsvPath) {
        $ordered | Export-Csv -Path $ReportCsvPath -NoTypeInformation -Encoding UTF8
        Write-Host ""
        Write-Host "Report exported to: $ReportCsvPath" -ForegroundColor Cyan
    }
    return
}

# --------------------------------------------------------------------------------------------
# Assemble script
# --------------------------------------------------------------------------------------------
# Filegroup/file creation (if any) must run before everything else.
if ($prepBatches.Count -gt 0) {
    $marker = [System.Collections.Generic.List[string]]::new()
    $marker.Add("-- ===== Ensure target filegroup [$TargetFileGroup] exists =====")
    $marker.AddRange($prepBatches)
    $batches.InsertRange(0, $marker)
}

$header = @"
/* ============================================================================
   Move database objects to filegroup [$TargetFileGroup]
   Database     : $Database
   Instance     : $SqlInstance
   Compression  : $Compression
   Online       : $([bool]$Online)
   Generated    : $(Get-Date -Format 'u')
   ----------------------------------------------------------------------------
   REVIEW BEFORE RUNNING. Take a backup. Run in a maintenance window. Ensure the
   target filegroup has free space >= your largest object, and watch log growth.
   ============================================================================ */
USE $(Quote-Name $Database);
SET XACT_ABORT ON;
GO
"@

$scriptText = $header + "`n" + (($batches | ForEach-Object { $_ + "`nGO" }) -join "`n`n") + "`n"

if ($OutputScriptPath) {
    $scriptText | Out-File -FilePath $OutputScriptPath -Encoding UTF8
    Write-Host "T-SQL written to: $OutputScriptPath" -ForegroundColor Cyan
}

if ($skips.Count -gt 0) {
    Write-Warning "Skipped / flagged objects ($($skips.Count)):"
    $skips | ForEach-Object { Write-Warning "  - $_" }
}

# --------------------------------------------------------------------------------------------
# Execute (only with -Execute, and honouring -WhatIf / -Confirm)
# --------------------------------------------------------------------------------------------
if (-not $Execute) {
    Write-Host "`nDry run complete. $($batches.Count) batch(es) generated. Re-run with -Execute to apply." -ForegroundColor Yellow
    if (-not $OutputScriptPath) { return $scriptText }
    return
}

if ($PSCmdlet.ShouldProcess("$Database on $SqlInstance", "Move objects to filegroup [$TargetFileGroup]")) {
    $n = 0
    foreach ($b in $batches) {
        $n++
        if ($b -match '^\s*--') { continue }   # comment-only marker batch
        Write-Progress -Activity "Moving objects to [$TargetFileGroup]" -Status "Batch $n of $($batches.Count)" -PercentComplete (($n / $batches.Count) * 100)
        try { Invoke-Query -Sql $b -NonQuery }
        catch { throw "Failed on batch ${n}:`n$b`n`n$($_.Exception.Message)" }
    }
    Write-Progress -Activity "Moving objects to [$TargetFileGroup]" -Completed
    Write-Host "Done. Applied $n batch(es)." -ForegroundColor Green
}
