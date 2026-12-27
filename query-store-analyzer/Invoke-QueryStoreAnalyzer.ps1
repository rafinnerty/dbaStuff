#Requires -Version 5.1
<#
.SYNOPSIS
    Read-only SQL Server Query Store analyzer for "the database is slow" incidents.

.DESCRIPTION
    Scans currently running queries and blocking, checks Query Store health, compares
    a recent window with a baseline window, and writes a self-contained HTML report
    plus a concise console summary.

    The script never changes SQL Server. Every recommended fix is copy-paste T-SQL
    for a DBA to review, including rollback such as sp_query_store_unforce_plan.

    No dbatools or SqlServer module is required. Connections use Microsoft.Data.SqlClient
    when available, otherwise System.Data.SqlClient.

    License: MIT. See LICENSE in the repository root.

.PARAMETER SqlInstance
    Target SQL Server instance, e.g. 'sql1' or 'sql1\PROD,1433'.

.PARAMETER Database
    Database to analyse. Query Store and live requests are scoped to this database.

.PARAMETER RecentHours
    Length of the recent window, in hours. Default: 2. Fractional values are allowed
    (for example 0.05) so a lab demo can separate baseline from recent traffic.

.PARAMETER BaselineDays
    Length of the baseline window, in days, ending when the recent window starts.
    Default: 7.

.PARAMETER Top
    Maximum number of culprit cards to include. Default: 10.

.PARAMETER OutputPath
    Path of the HTML report. Default: .\QueryStoreAnalyzer_<Database>_<timestamp>.html

.PARAMETER JsonPath
    Optional path for a JSON dump of the analysis (useful for tickets and diffs).

.PARAMETER SqlCredential
    Optional SQL authentication credential. Omit for Windows authentication.

.PARAMETER TrustServerCertificate
    Trust the server certificate (typical on a lab instance with a self-signed cert).

.PARAMETER CommandTimeout
    Per-command timeout in seconds. Default: 60. 0 means unlimited.

.PARAMETER FunctionsOnly
    Load functions without connecting. Used by the Pester tests.

.EXAMPLE
    .\Invoke-QueryStoreAnalyzer.ps1 -SqlInstance sql1 -Database StackOverflow2013 -TrustServerCertificate

.EXAMPLE
    $cred = Get-Credential
    .\Invoke-QueryStoreAnalyzer.ps1 -SqlInstance sql1 -Database Sales -SqlCredential $cred -RecentHours 1 -BaselineDays 7 -Top 15 -OutputPath .\slow.html -JsonPath .\slow.json
#>
[CmdletBinding()]
param(
    [string]$SqlInstance,
    [string]$Database,
    [double]$RecentHours = 2,
    [int]$BaselineDays = 7,
    [int]$Top = 10,
    [string]$OutputPath,
    [string]$JsonPath,
    [pscredential]$SqlCredential,
    [switch]$TrustServerCertificate,
    [int]$CommandTimeout = 60,
    [switch]$FunctionsOnly
)

Set-StrictMode -Version 2
$ErrorActionPreference = 'Stop'
$script:SqlClientNamespace = $null

# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------

function ConvertTo-HtmlEncoded {
    param([AllowNull()][string]$Text)
    if ($null -eq $Text) { return '' }
    return [System.Net.WebUtility]::HtmlEncode($Text)
}

function ConvertTo-PlainText {
    param($Value)
    if ($null -eq $Value -or $Value -is [System.DBNull]) { return $null }
    if ($Value -is [System.Xml.XmlNode]) {
        if ($Value.InnerText) { return [string]$Value.InnerText }
        return [string]$Value.OuterXml
    }
    return [string]$Value
}

function ConvertTo-HexHash {
    param($Value)
    if ($null -eq $Value -or $Value -is [System.DBNull]) { return $null }
    if ($Value -is [byte[]]) {
        return ('0x' + ([BitConverter]::ToString($Value) -replace '-', ''))
    }
    $text = [string]$Value
    if ([string]::IsNullOrWhiteSpace($text)) { return $null }
    return $text.ToUpperInvariant()
}

function Get-Numeric {
    param($Value, [double]$Default = 0)
    if ($null -eq $Value -or $Value -is [System.DBNull]) { return $Default }
    try { return [double]$Value } catch { return $Default }
}

function Get-SafeRatio {
    param([double]$Numerator, [double]$Denominator)
    if ($Denominator -le 0) {
        if ($Numerator -gt 0) { return [double]::PositiveInfinity }
        return 1
    }
    return ($Numerator / $Denominator)
}

function Format-DurationFromUs {
    param([double]$Microseconds)
    if ($Microseconds -lt 0) { $Microseconds = 0 }
    $ms = $Microseconds / 1000.0
    if ($ms -lt 1) { return ('{0:N2} ms' -f $ms) }
    if ($ms -lt 1000) { return ('{0:N1} ms' -f $ms) }
    if ($ms -lt 60000) { return ('{0:N2} s' -f ($ms / 1000.0)) }
    return ('{0:N1} min' -f ($ms / 60000.0))
}

function Format-Number {
    param([double]$Value, [int]$Decimals = 0)
    if ($Decimals -le 0) { return $Value.ToString('N0') }
    return $Value.ToString('N' + $Decimals)
}

function ConvertTo-PlainArray {
    param($Value)
    if ($null -eq $Value) { return @() }
    if ($Value -is [System.Array]) { return @($Value) }
    $toArray = $Value.PSObject.Methods['ToArray']
    if ($toArray) { return @($Value.ToArray()) }
    return @($Value)
}

function Get-SqlBracketName {
    param([string]$Name)
    if ([string]::IsNullOrWhiteSpace($Name)) { return '[unknown]' }
    $clean = $Name -replace '^\[|\]$', ''
    return ('[' + ($clean -replace ']', ']]') + ']')
}

function Get-SqlStringLiteral {
    param([string]$Value)
    if ($null -eq $Value) { return "N''" }
    return ("N'" + ($Value -replace "'", "''") + "'")
}

function Select-PlanNodes {
    param($Doc, $Ns, [string]$LocalName)
    $nodes = $Doc.SelectNodes(('//sp:{0}' -f $LocalName), $Ns)
    if (-not $nodes -or $nodes.Count -eq 0) {
        $nodes = $Doc.SelectNodes(('//*[local-name()="{0}"]' -f $LocalName))
    }
    return $nodes
}

function ConvertFrom-DataTable {
    param($Table)
    $list = New-Object System.Collections.Generic.List[object]
    if ($null -eq $Table) { return @() }
    foreach ($row in $Table.Rows) {
        $obj = [ordered]@{}
        foreach ($col in $Table.Columns) {
            $val = $row[$col]
            if ($val -is [System.DBNull]) { $val = $null }
            $obj[$col.ColumnName] = $val
        }
        $list.Add([pscustomobject]$obj)
    }
    return @($list.ToArray())
}

function Get-PropertyValue {
    param($Object, [string]$Name, $Default = $null)
    if ($null -eq $Object) { return $Default }
    $prop = $Object.PSObject.Properties[$Name]
    if ($null -eq $prop) { return $Default }
    if ($null -eq $prop.Value -or $prop.Value -is [System.DBNull]) { return $Default }
    return $prop.Value
}

# ---------------------------------------------------------------------------
# SQL connectivity (Microsoft.Data.SqlClient, then System.Data.SqlClient)
# ---------------------------------------------------------------------------

function Get-SqlClientNamespace {
    if ($script:SqlClientNamespace) { return $script:SqlClientNamespace }

    $candidates = @(
        'Microsoft.Data.SqlClient',
        'System.Data.SqlClient'
    )
    foreach ($ns in $candidates) {
        try {
            Add-Type -AssemblyName $ns -ErrorAction Stop
            $script:SqlClientNamespace = $ns
            return $ns
        } catch {
            # try next
        }
        try {
            $asm = [System.Reflection.Assembly]::LoadWithPartialName($ns)
            if ($asm) {
                $script:SqlClientNamespace = $ns
                return $ns
            }
        } catch {
            # try next
        }
    }

    try {
        Add-Type -AssemblyName System.Data -ErrorAction Stop
        $null = [System.Data.SqlClient.SqlConnection]
        $script:SqlClientNamespace = 'System.Data.SqlClient'
        return $script:SqlClientNamespace
    } catch {
        throw "Neither Microsoft.Data.SqlClient nor System.Data.SqlClient could be loaded. Install a SQL client library or run from a machine with .NET Framework / SSMS."
    }
}

function New-AnalyzerSqlConnection {
    param(
        [Parameter(Mandatory)][string]$Instance,
        [Parameter(Mandatory)][string]$DatabaseName,
        [pscredential]$Credential,
        [switch]$TrustCert
    )

    $ns = Get-SqlClientNamespace
    $trust = 'False'
    if ($TrustCert) { $trust = 'True' }

    $builderType = $ns + '.SqlConnectionStringBuilder'
    $builder = New-Object $builderType
    $builder['Data Source'] = $Instance
    $builder['Initial Catalog'] = $DatabaseName
    $builder['Application Name'] = 'QueryStoreAnalyzer'
    $builder['Connect Timeout'] = 15
    try { $builder['TrustServerCertificate'] = [bool]$TrustCert } catch { }

    if ($Credential) {
        $builder['Integrated Security'] = $false
        $builder['User ID'] = $Credential.UserName
        $builder['Password'] = $Credential.GetNetworkCredential().Password
    } else {
        $builder['Integrated Security'] = $true
    }

    $connType = $ns + '.SqlConnection'
    $conn = New-Object $connType ($builder.ConnectionString)
    $conn.Open()
    return $conn
}

function Invoke-AnalyzerQuery {
    param(
        [Parameter(Mandatory)]$Connection,
        [Parameter(Mandatory)][string]$Sql,
        [int]$Timeout = 60
    )

    $cmd = $Connection.CreateCommand()
    $cmd.CommandText = $Sql
    $cmd.CommandTimeout = $Timeout
    $ns = Get-SqlClientNamespace
    $adapterType = $ns + '.SqlDataAdapter'
    $adapter = New-Object $adapterType $cmd
    $table = New-Object System.Data.DataTable
    [void]$adapter.Fill($table)
    return (ConvertFrom-DataTable -Table $table)
}

# ---------------------------------------------------------------------------
# Query Store health
# ---------------------------------------------------------------------------

function Get-QueryStoreHealthAssessment {
    param(
        [AllowNull()]$Options,
        [int]$ProductMajorVersion = 16,
        [int]$BaselineQueryCount = 0,
        [int]$RecentQueryCount = 0,
        [string]$DatabaseName = 'YourDatabase'
    )

    $db = Get-SqlBracketName $DatabaseName
    $fixes = New-Object System.Collections.Generic.List[object]

    if ($null -eq $Options) {
        $fixes.Add([pscustomobject]@{
            Title = 'Confirm Query Store is available'
            Sql   = "SELECT actual_state_desc, desired_state_desc, readonly_reason FROM sys.database_query_store_options;"
            Rollback = $null
            Notes = 'Query Store catalog views could not be read. Check VIEW DATABASE STATE permission and that this is SQL Server 2016 or later.'
        })
        return [pscustomobject]@{
            Status            = 'Unavailable'
            Badge             = 'UNAVAILABLE'
            Severity          = 'High'
            Summary           = 'Query Store catalog views could not be read on this database. Live activity is still reported below.'
            CanCompareHistory = $false
            Fixes             = (ConvertTo-PlainArray $fixes)
        }
    }

    $actual = [string](Get-PropertyValue $Options 'actual_state_desc' '')
    $desired = [string](Get-PropertyValue $Options 'desired_state_desc' '')
    $readonlyReason = Get-Numeric (Get-PropertyValue $Options 'readonly_reason' 0)
    $currentMb = Get-Numeric (Get-PropertyValue $Options 'current_storage_size_mb' 0)
    $maxMb = Get-Numeric (Get-PropertyValue $Options 'max_storage_size_mb' 0)
    $capture = [string](Get-PropertyValue $Options 'query_capture_mode_desc' '')

    if ($actual -eq 'OFF' -or $desired -eq 'OFF') {
        $fixes.Add([pscustomobject]@{
            Title = 'Turn Query Store on (review first)'
            Sql   = @"
ALTER DATABASE $db SET QUERY_STORE = ON;
ALTER DATABASE $db SET QUERY_STORE
(
    OPERATION_MODE = READ_WRITE,
    QUERY_CAPTURE_MODE = AUTO,
    MAX_STORAGE_SIZE_MB = 1024,
    INTERVAL_LENGTH_MINUTES = 15
);
"@
            Rollback = "ALTER DATABASE $db SET QUERY_STORE = OFF;"
            Notes = 'Query Store must be READ_WRITE before it can record a baseline. AUTO capture ignores insignificant queries.'
        })
        return [pscustomobject]@{
            Status            = 'OFF'
            Badge             = 'OFF'
            Severity          = 'High'
            Summary           = "Query Store is OFF on $DatabaseName. There is no runtime history to compare, so this report covers live activity and blocking only. Turn Query Store on, let a baseline accumulate, then re-run after the next slowdown."
            CanCompareHistory = $false
            Fixes             = (ConvertTo-PlainArray $fixes)
        }
    }

    if ($actual -eq 'READ_ONLY') {
        $reasonText = "readonly_reason=$readonlyReason"
        if ($readonlyReason -band 2 -or ($maxMb -gt 0 -and $currentMb -ge $maxMb)) {
            $reasonText = "max storage reached ($currentMb MB of $maxMb MB)"
        } elseif ($readonlyReason -band 1) {
            $reasonText = 'database is read-only'
        } elseif ($readonlyReason -band 8) {
            $reasonText = 'database is in emergency / suspect mode'
        }

        $newMax = 1024
        if ($maxMb -gt 0) { $newMax = [int][Math]::Max(1024, $maxMb * 2) }

        $fixes.Add([pscustomobject]@{
            Title = 'Return Query Store to READ_WRITE'
            Sql   = @"
ALTER DATABASE $db SET QUERY_STORE
(
    OPERATION_MODE = READ_WRITE,
    MAX_STORAGE_SIZE_MB = $newMax
);
"@
            Rollback = "ALTER DATABASE $db SET QUERY_STORE (OPERATION_MODE = READ_ONLY);"
            Notes = "Query Store is READ_ONLY because $reasonText. Existing history can still be read, but new runtime stats are not being captured."
        })
        $fixes.Add([pscustomobject]@{
            Title = 'Optional: clear Query Store (destructive, last resort)'
            Sql   = "ALTER DATABASE $db SET QUERY_STORE CLEAR;"
            Rollback = $null
            Notes = 'CLEAR deletes all Query Store history. Prefer raising MAX_STORAGE_SIZE_MB unless the captured data is disposable.'
        })

        $canCompare = ($BaselineQueryCount -gt 0 -or $RecentQueryCount -gt 0)
        return [pscustomobject]@{
            Status            = 'READ_ONLY'
            Badge             = 'READ ONLY'
            Severity          = 'High'
            Summary           = "Query Store is READ_ONLY on $DatabaseName ($reasonText). Historical comparison is still attempted from data already captured, but new executions are not being recorded."
            CanCompareHistory = $canCompare
            Fixes             = (ConvertTo-PlainArray $fixes)
        }
    }

    if ($actual -eq 'ERROR') {
        $fixes.Add([pscustomobject]@{
            Title = 'Inspect Query Store error state'
            Sql   = "SELECT * FROM sys.database_query_store_options;"
            Rollback = $null
            Notes = 'Query Store is in ERROR. Check the SQL Server error log and disk space for the database files.'
        })
        return [pscustomobject]@{
            Status            = 'ERROR'
            Badge             = 'ERROR'
            Severity          = 'High'
            Summary           = "Query Store is in ERROR on $DatabaseName. Live activity is still reported. Historical diagnosis may be incomplete."
            CanCompareHistory = ($BaselineQueryCount -gt 0)
            Fixes             = (ConvertTo-PlainArray $fixes)
        }
    }

    if ($BaselineQueryCount -le 0) {
        $fixes.Add([pscustomobject]@{
            Title = 'Give Query Store time to build a baseline'
            Sql   = @"
-- Optional: flush in-memory Query Store data to disk so a just-enabled store shows up quickly
EXEC sys.sp_query_store_flush_db;
SELECT actual_state_desc, current_storage_size_mb, max_storage_size_mb
FROM sys.database_query_store_options;
"@
            Rollback = $null
            Notes = 'A baseline needs captured intervals older than the recent window. After enabling Query Store, wait for normal workload to accumulate, then re-run.'
        })
        $summary = "Query Store is $actual"
        if ($capture) { $summary += " (capture mode $capture)" }
        $summary += ", but there is no baseline history yet for the requested window. Recent queries can still be ranked; regression vs baseline will be limited until older intervals exist."
        return [pscustomobject]@{
            Status            = 'NoBaseline'
            Badge             = 'NO BASELINE'
            Severity          = 'Medium'
            Summary           = $summary
            CanCompareHistory = $false
            Fixes             = (ConvertTo-PlainArray $fixes)
        }
    }

    $ok = "Query Store is $actual"
    if ($capture) { $ok += ", capture mode $capture" }
    if ($maxMb -gt 0) { $ok += (", storage {0:N0} / {1:N0} MB" -f $currentMb, $maxMb) }
    $ok += '. Recent vs baseline comparison is available.'
    return [pscustomobject]@{
        Status            = 'Healthy'
        Badge             = $actual
        Severity          = 'OK'
        Summary           = $ok
        CanCompareHistory = $true
        Fixes             = @()
    }
}

# ---------------------------------------------------------------------------
# Plan XML red flags
# ---------------------------------------------------------------------------

function Get-PlanXmlRedFlags {
    param(
        [AllowNull()][string]$PlanXml,
        [string]$DatabaseName = ''
    )

    $result = [pscustomobject]@{
        Parsed               = $false
        MissingIndexes       = @()
        ImplicitConversions  = @()
        Spills               = @()
        Lookups              = @()
        Scans                = @()
        Warnings             = @()
        Tables               = @()
        ParseError           = $null
    }

    if ([string]::IsNullOrWhiteSpace($PlanXml)) { return $result }

    $xmlText = $PlanXml.Trim()
    $xmlText = [regex]::Replace($xmlText, 'encoding\s*=\s*["'']utf-16["'']', 'encoding="utf-8"', 'IgnoreCase')

    try {
        $xml = New-Object System.Xml.XmlDocument
        $xml.XmlResolver = $null
        $xml.LoadXml($xmlText)
    } catch {
        $result.ParseError = $_.Exception.Message
        return $result
    }

    $result.Parsed = $true
    $nsm = New-Object System.Xml.XmlNamespaceManager($xml.NameTable)
    $nsm.AddNamespace('sp', 'http://schemas.microsoft.com/sqlserver/2004/07/showplan')

    $missing = New-Object System.Collections.Generic.List[object]
    foreach ($g in @(Select-PlanNodes $xml $nsm 'MissingIndexGroup')) {
        if ($null -eq $g) { continue }
        $impact = 0
        try { $impact = [double]$g.GetAttribute('Impact') } catch { $impact = 0 }
        $mi = $g.SelectSingleNode('.//sp:MissingIndex', $nsm)
        if (-not $mi) { $mi = $g.SelectSingleNode('.//*[local-name()="MissingIndex"]') }
        if (-not $mi) { continue }

        $schema = ($mi.GetAttribute('Schema') -replace '[\[\]]', '')
        $table = ($mi.GetAttribute('Table') -replace '[\[\]]', '')
        $db = ($mi.GetAttribute('Database') -replace '[\[\]]', '')
        if ([string]::IsNullOrWhiteSpace($schema)) { $schema = 'dbo' }

        $eq = New-Object System.Collections.Generic.List[string]
        $ineq = New-Object System.Collections.Generic.List[string]
        $inc = New-Object System.Collections.Generic.List[string]
        $groups = $mi.SelectNodes('.//sp:ColumnGroup', $nsm)
        if (-not $groups -or $groups.Count -eq 0) { $groups = $mi.SelectNodes('.//*[local-name()="ColumnGroup"]') }
        foreach ($cg in @($groups)) {
            $usage = $cg.GetAttribute('Usage')
            $cols = $cg.SelectNodes('.//sp:Column', $nsm)
            if (-not $cols -or $cols.Count -eq 0) { $cols = $cg.SelectNodes('.//*[local-name()="Column"]') }
            foreach ($c in @($cols)) {
                $colName = ($c.GetAttribute('Name') -replace '^\[|\]$', '')
                if ([string]::IsNullOrWhiteSpace($colName)) { continue }
                switch ($usage) {
                    'EQUALITY'   { $eq.Add($colName) }
                    'INEQUALITY' { $ineq.Add($colName) }
                    'INCLUDE'    { $inc.Add($colName) }
                }
            }
        }

        $keyCols = @((ConvertTo-PlainArray $eq) + (ConvertTo-PlainArray $ineq))
        if ($keyCols.Count -eq 0) { continue }
        $ixName = 'IX_QsAnalyzer_' + $table + '_' + (($keyCols | Select-Object -First 3) -join '_')
        if ($ixName.Length -gt 120) { $ixName = $ixName.Substring(0, 120) }
        $fullTable = (Get-SqlBracketName $schema) + '.' + (Get-SqlBracketName $table)
        $keySql = ($keyCols | ForEach-Object { '[' + ($_ -replace ']', ']]') + ']' }) -join ', '
        $incSql = ($inc | ForEach-Object { '[' + ($_ -replace ']', ']]') + ']' }) -join ', '
        $create = "CREATE INDEX [$ixName] ON $fullTable ($keySql)"
        if ($inc.Count -gt 0) { $create += " INCLUDE ($incSql)" }
        $create += ';'

        $missing.Add([pscustomobject]@{
            Impact     = $impact
            Database   = $db
            Schema     = $schema
            Table      = $table
            Equality   = (ConvertTo-PlainArray $eq)
            Inequality = (ConvertTo-PlainArray $ineq)
            Include    = (ConvertTo-PlainArray $inc)
            CreateSql  = $create
        })
    }
    $result.MissingIndexes = (ConvertTo-PlainArray $missing)

    $converts = New-Object System.Collections.Generic.List[string]
    foreach ($c in @(Select-PlanNodes $xml $nsm 'PlanAffectingConvert')) {
        if ($null -eq $c) { continue }
        $expr = $c.GetAttribute('Expression')
        $issue = $c.GetAttribute('ConvertIssue')
        $converts.Add(("Implicit conversion ({0}): {1}" -f $issue, $expr).Trim())
    }
    foreach ($c in @(Select-PlanNodes $xml $nsm 'Convert')) {
        if ($null -eq $c) { continue }
        $implicit = $c.GetAttribute('Implicit')
        if ($implicit -eq '1' -or $implicit -eq 'true') {
            $converts.Add('CONVERT_IMPLICIT expression in the plan (check predicate SARGability).')
        }
    }
    $result.ImplicitConversions = @($converts | Select-Object -Unique)

    $spills = New-Object System.Collections.Generic.List[string]
    foreach ($w in @(Select-PlanNodes $xml $nsm 'SpillToTempDb')) {
        if ($null -eq $w) { continue }
        $level = $w.GetAttribute('SpillLevel')
        $spills.Add(("Tempdb spill (level {0})" -f $level).Trim())
    }
    foreach ($w in @(Select-PlanNodes $xml $nsm 'SortSpillDetails')) {
        if ($null -eq $w) { continue }
        $spills.Add('Sort spilled to tempdb.')
    }
    foreach ($w in @(Select-PlanNodes $xml $nsm 'HashSpillDetails')) {
        if ($null -eq $w) { continue }
        $spills.Add('Hash operation spilled to tempdb.')
    }
    $result.Spills = @($spills | Select-Object -Unique)

    $lookups = New-Object System.Collections.Generic.List[string]
    $scans = New-Object System.Collections.Generic.List[string]
    $tables = New-Object System.Collections.Generic.List[string]
    foreach ($rel in @(Select-PlanNodes $xml $nsm 'RelOp')) {
        if ($null -eq $rel) { continue }
        $phys = $rel.GetAttribute('PhysicalOp')
        $obj = $rel.SelectSingleNode('.//sp:Object', $nsm)
        if (-not $obj) { $obj = $rel.SelectSingleNode('.//*[local-name()="Object"]') }
        $tableLabel = ''
        if ($obj) {
            $schema = ($obj.GetAttribute('Schema') -replace '[\[\]]', '')
            $table = ($obj.GetAttribute('Table') -replace '[\[\]]', '')
            $index = ($obj.GetAttribute('Index') -replace '[\[\]]', '')
            if ($table) {
                $tableLabel = $table
                if ($schema) { $tableLabel = $schema + '.' + $table }
                if ($tables -notcontains $tableLabel) { $tables.Add($tableLabel) }
            }
            if ($index) { $tableLabel = $tableLabel + '.' + $index }
        }
        if ($phys -match 'Lookup') {
            $lookups.Add(("{0} on {1}" -f $phys, $tableLabel).Trim())
        }
        if ($phys -match 'Scan' -and $phys -notmatch 'Constant Scan|Index Scan$') {
            # keep clustered / table / index scans
        }
        if ($phys -eq 'Table Scan' -or $phys -eq 'Clustered Index Scan' -or $phys -eq 'Index Scan') {
            $scans.Add(("{0} on {1}" -f $phys, $tableLabel).Trim())
        }
        $lookupAttr = $rel.GetAttribute('Lookup')
        if ($lookupAttr -eq '1' -or $lookupAttr -eq 'true') {
            $lookups.Add(("Key lookup on {0}" -f $tableLabel).Trim())
        }
    }
    $result.Lookups = @($lookups | Select-Object -Unique)
    $result.Scans = @($scans | Select-Object -Unique)
    $result.Tables = (ConvertTo-PlainArray $tables)

    $warnings = New-Object System.Collections.Generic.List[string]
    foreach ($w in @(Select-PlanNodes $xml $nsm 'ColumnsWithNoStatistics')) {
        if ($null -eq $w) { continue }
        $warnings.Add('Plan warning: columns with no statistics.')
    }
    foreach ($w in @(Select-PlanNodes $xml $nsm 'UnmatchedIndexes')) {
        if ($null -eq $w) { continue }
        $warnings.Add('Plan warning: unmatched indexes (filtered index / parametrisation mismatch).')
    }
    foreach ($w in @(Select-PlanNodes $xml $nsm 'SpillToTempDb')) { }
    foreach ($w in @(Select-PlanNodes $xml $nsm 'PlanAffectingConvert')) { }
    foreach ($warn in @(Select-PlanNodes $xml $nsm 'Warnings')) {
        if ($null -eq $warn) { continue }
        if ($warn.GetAttribute('NoJoinPredicate') -eq '1') { $warnings.Add('Plan warning: no join predicate (possible cartesian product).') }
    }
    $result.Warnings = @($warnings | Select-Object -Unique)

    return $result
}

function Get-UpdateStatisticsSql {
    param([string[]]$Tables)
    $stmts = New-Object System.Collections.Generic.List[string]
    foreach ($t in @($Tables)) {
        if ([string]::IsNullOrWhiteSpace($t)) { continue }
        $parts = $t.Split('.')
        if ($parts.Count -ge 2) {
            $schema = $parts[0]
            $table = $parts[1]
        } else {
            $schema = 'dbo'
            $table = $parts[0]
        }
        $full = (Get-SqlBracketName $schema) + '.' + (Get-SqlBracketName $table)
        $stmts.Add("UPDATE STATISTICS $full;  -- review row counts / stats age first")
    }
    return (ConvertTo-PlainArray $stmts)
}

# ---------------------------------------------------------------------------
# Blocking chains
# ---------------------------------------------------------------------------

function Get-BlockingChains {
    param(
        [object[]]$LiveRequests,
        [object[]]$WaitingTasks
    )

    $blockedBy = @{}
    $waitBySession = @{}

    foreach ($r in @($LiveRequests)) {
        $sid = [int](Get-Numeric (Get-PropertyValue $r 'session_id' 0))
        $blk = [int](Get-Numeric (Get-PropertyValue $r 'blocking_session_id' 0))
        if ($sid -gt 0 -and $blk -gt 0 -and $blk -ne $sid) {
            $blockedBy[$sid] = $blk
            $waitBySession[$sid] = [pscustomobject]@{
                WaitType     = [string](Get-PropertyValue $r 'wait_type' '')
                WaitMs       = [double](Get-Numeric (Get-PropertyValue $r 'wait_time' 0))
                SqlText      = [string](Get-PropertyValue $r 'sql_text' '')
                LoginName    = [string](Get-PropertyValue $r 'login_name' '')
            }
        }
    }

    foreach ($w in @($WaitingTasks)) {
        $sid = [int](Get-Numeric (Get-PropertyValue $w 'session_id' 0))
        $blk = [int](Get-Numeric (Get-PropertyValue $w 'blocking_session_id' 0))
        if ($sid -gt 0 -and $blk -gt 0 -and $blk -ne $sid) {
            if (-not $blockedBy.ContainsKey($sid)) { $blockedBy[$sid] = $blk }
            $existing = $null
            if ($waitBySession.ContainsKey($sid)) { $existing = $waitBySession[$sid] }
            $waitMs = [double](Get-Numeric (Get-PropertyValue $w 'wait_duration_ms' 0))
            if ($null -eq $existing -or $waitMs -gt $existing.WaitMs) {
                $sql = ''
                $login = ''
                if ($existing) { $sql = $existing.SqlText; $login = $existing.LoginName }
                $waitBySession[$sid] = [pscustomobject]@{
                    WaitType  = [string](Get-PropertyValue $w 'wait_type' '')
                    WaitMs    = $waitMs
                    SqlText   = $sql
                    LoginName = $login
                }
            }
        }
    }

    $blockers = @{}
    foreach ($sid in @($blockedBy.Keys)) {
        $blk = $blockedBy[$sid]
        if (-not $blockers.ContainsKey($blk)) { $blockers[$blk] = New-Object System.Collections.Generic.List[int] }
        $blockers[$blk].Add([int]$sid)
    }

    $chains = New-Object System.Collections.Generic.List[object]
    foreach ($lead in @($blockers.Keys)) {
        $isVictim = $blockedBy.ContainsKey($lead)
        if ($isVictim) { continue }

        $visited = New-Object 'System.Collections.Generic.HashSet[int]'
        $queue = New-Object System.Collections.Generic.Queue[int]
        $queue.Enqueue([int]$lead)
        $victims = New-Object System.Collections.Generic.List[int]
        $maxWait = 0.0
        $waitTypes = New-Object System.Collections.Generic.List[string]

        while ($queue.Count -gt 0) {
            $current = $queue.Dequeue()
            if (-not $blockers.ContainsKey($current)) { continue }
            foreach ($v in $blockers[$current]) {
                if ($visited.Add($v)) {
                    $victims.Add($v)
                    $queue.Enqueue($v)
                    if ($waitBySession.ContainsKey($v)) {
                        $info = $waitBySession[$v]
                        if ($info.WaitMs -gt $maxWait) { $maxWait = $info.WaitMs }
                        if ($info.WaitType -and ($waitTypes -notcontains $info.WaitType)) { $waitTypes.Add($info.WaitType) }
                    }
                }
            }
        }

        $leadRow = $LiveRequests | Where-Object { [int](Get-Numeric (Get-PropertyValue $_ 'session_id' 0)) -eq [int]$lead } | Select-Object -First 1
        $leadSql = ''
        $leadLogin = ''
        $leadStatus = ''
        if ($leadRow) {
            $leadSql = [string](Get-PropertyValue $leadRow 'sql_text' '')
            $leadLogin = [string](Get-PropertyValue $leadRow 'login_name' '')
            $leadStatus = [string](Get-PropertyValue $leadRow 'status' '')
        }

        $chains.Add([pscustomobject]@{
            LeadSessionId     = [int]$lead
            LeadLogin         = $leadLogin
            LeadStatus        = $leadStatus
            LeadSqlText       = $leadSql
            VictimCount       = $victims.Count
            VictimSessionIds  = (ConvertTo-PlainArray $victims)
            WaitTypes         = (ConvertTo-PlainArray $waitTypes)
            MaxBlockedMs      = $maxWait
        })
    }

    return @($chains | Sort-Object VictimCount, MaxBlockedMs -Descending)
}

function Get-LiveHeavyHitters {
    param(
        [object[]]$LiveRequests,
        [int]$TopN = 10
    )

    $scored = foreach ($r in @($LiveRequests)) {
        $elapsed = Get-Numeric (Get-PropertyValue $r 'total_elapsed_time' 0)
        $cpu = Get-Numeric (Get-PropertyValue $r 'cpu_time' 0)
        $reads = Get-Numeric (Get-PropertyValue $r 'logical_reads' 0)
        $wait = Get-Numeric (Get-PropertyValue $r 'wait_time' 0)
        $grantWait = Get-Numeric (Get-PropertyValue $r 'grant_wait_ms' 0)
        $score = $elapsed + $cpu + ($reads / 50.0) + $wait + ($grantWait * 2)
        [pscustomobject]@{
            Request = $r
            Score   = $score
            ElapsedMs = $elapsed
            CpuMs = $cpu
            LogicalReads = $reads
            WaitMs = $wait
            GrantWaitMs = $grantWait
        }
    }

    return @($scored | Sort-Object Score -Descending | Select-Object -First $TopN)
}

# ---------------------------------------------------------------------------
# Diagnosis
# ---------------------------------------------------------------------------

function Get-DominantWaitCategory {
    param($WaitMap)
    if ($null -eq $WaitMap) { return $null }
    $best = $null
    $bestVal = -1
    foreach ($key in @($WaitMap.Keys)) {
        $val = [double]$WaitMap[$key]
        if ($val -gt $bestVal) { $bestVal = $val; $best = $key }
    }
    return $best
}

function ConvertTo-WaitShareMap {
    param($WaitMap)
    $shares = @{}
    if ($null -eq $WaitMap) { return $shares }
    $total = 0.0
    foreach ($key in @($WaitMap.Keys)) { $total += [double]$WaitMap[$key] }
    if ($total -le 0) { return $shares }
    foreach ($key in @($WaitMap.Keys)) {
        $shares[$key] = ([double]$WaitMap[$key] / $total)
    }
    return $shares
}

function Compare-QueryWindowStats {
    param(
        [Parameter(Mandatory)]$Recent,
        $Baseline,
        $RecentPlans,
        $BaselinePlans,
        $RecentWaits,
        $BaselineWaits,
        $PlanFlags,
        [string]$DatabaseName = 'YourDatabase',
        [switch]$IsLive
    )

    $diagnoses = New-Object System.Collections.Generic.List[object]
    $queryId = [int](Get-Numeric (Get-PropertyValue $Recent 'QueryId' 0))

    $recentAvg = Get-Numeric (Get-PropertyValue $Recent 'AvgDurationUs' 0)
    $baseAvg = Get-Numeric (Get-PropertyValue $Baseline 'AvgDurationUs' 0)
    $recentExec = Get-Numeric (Get-PropertyValue $Recent 'Executions' 0)
    $baseExec = Get-Numeric (Get-PropertyValue $Baseline 'Executions' 0)
    $recentReads = Get-Numeric (Get-PropertyValue $Recent 'AvgLogicalReads' 0)
    $baseReads = Get-Numeric (Get-PropertyValue $Baseline 'AvgLogicalReads' 0)
    $recentRows = Get-Numeric (Get-PropertyValue $Recent 'AvgRowcount' 0)
    $baseRows = Get-Numeric (Get-PropertyValue $Baseline 'AvgRowcount' 0)
    $recentCpu = Get-Numeric (Get-PropertyValue $Recent 'AvgCpuUs' 0)
    $baseCpu = Get-Numeric (Get-PropertyValue $Baseline 'AvgCpuUs' 0)
    $recentMax = Get-Numeric (Get-PropertyValue $Recent 'MaxDurationUs' 0)
    $recentMin = Get-Numeric (Get-PropertyValue $Recent 'MinDurationUs' 0)
    $recentStdev = Get-Numeric (Get-PropertyValue $Recent 'StdevDurationUs' 0)
    $recentPlanId = [int](Get-Numeric (Get-PropertyValue $Recent 'DominantPlanId' 0))
    $basePlanId = [int](Get-Numeric (Get-PropertyValue $Baseline 'DominantPlanId' 0))
    $aborted = Get-Numeric (Get-PropertyValue $Recent 'AbortedCount' 0)
    $exceptions = Get-Numeric (Get-PropertyValue $Recent 'ExceptionCount' 0)
    $baseAborted = Get-Numeric (Get-PropertyValue $Baseline 'AbortedCount' 0)
    $recentPerHour = Get-Numeric (Get-PropertyValue $Recent 'ExecutionsPerHour' 0)
    $basePerHour = Get-Numeric (Get-PropertyValue $Baseline 'ExecutionsPerHour' 0)
    $forceFail = Get-Numeric (Get-PropertyValue $Recent 'ForceFailureCount' 0)
    $forceReason = [string](Get-PropertyValue $Recent 'LastForceFailureReason' '')

    $durationRatio = Get-SafeRatio $recentAvg $baseAvg
    $readsRatio = Get-SafeRatio $recentReads $baseReads
    $rowsRatio = Get-SafeRatio $recentRows $baseRows
    $freqRatio = Get-SafeRatio $recentPerHour $basePerHour
    $hasBaseline = ($null -ne $Baseline -and $baseExec -gt 0)

    $recentPlanList = @($RecentPlans)
    $basePlanList = @($BaselinePlans)

    $fastestBaselinePlan = $null
    if ($basePlanList.Count -gt 0) {
        $fastestBaselinePlan = @($basePlanList | Where-Object { (Get-Numeric (Get-PropertyValue $_ 'Executions' 0)) -gt 0 } | Sort-Object { Get-Numeric (Get-PropertyValue $_ 'AvgDurationUs' 0) } | Select-Object -First 1)
    }
    $slowestRecentPlan = $null
    $dominantRecentPlan = $null
    if ($recentPlanList.Count -gt 0) {
        $dominantRecentPlan = @($recentPlanList | Sort-Object { (Get-Numeric (Get-PropertyValue $_ 'AvgDurationUs' 0)) * (Get-Numeric (Get-PropertyValue $_ 'Executions' 0)) } -Descending | Select-Object -First 1)
        $slowestRecentPlan = @($recentPlanList | Sort-Object { Get-Numeric (Get-PropertyValue $_ 'AvgDurationUs' 0) } -Descending | Select-Object -First 1)
        if ($dominantRecentPlan) { $recentPlanId = [int](Get-Numeric (Get-PropertyValue $dominantRecentPlan 'PlanId' $recentPlanId)) }
    }
    if ($fastestBaselinePlan) { $basePlanId = [int](Get-Numeric (Get-PropertyValue $fastestBaselinePlan 'PlanId' $basePlanId)) }

    $planFlipped = $false
    if ($hasBaseline -and $recentPlanId -gt 0 -and $basePlanId -gt 0 -and $recentPlanId -ne $basePlanId) {
        $planFlipped = $true
    }

    # Plan regression / plan flip
    if ($planFlipped -and $hasBaseline -and $durationRatio -ge 1.5 -and $recentAvg -ge 50000) {
        $forceSql = "EXEC sys.sp_query_store_force_plan @query_id = $queryId, @plan_id = $basePlanId;"
        $unforceSql = "EXEC sys.sp_query_store_unforce_plan @query_id = $queryId, @plan_id = $basePlanId;"
        $basePlanAvg = Get-Numeric (Get-PropertyValue $fastestBaselinePlan 'AvgDurationUs' $baseAvg)
        $recentPlanAvg = Get-Numeric (Get-PropertyValue $dominantRecentPlan 'AvgDurationUs' $recentAvg)
        $why = "The recent window is using plan_id $recentPlanId (avg $(Format-DurationFromUs $recentPlanAvg)), while the baseline preferred plan_id $basePlanId (avg $(Format-DurationFromUs $basePlanAvg)). That is a plan flip: SQL Server compiled or chose a slower plan than the one that was working before. Forcing the faster baseline plan is the usual first containment step, then find out why the new plan appeared (stats, sniffing, compatibility level, or an index change)."
        $diagnoses.Add([pscustomobject]@{
            Type        = 'PlanRegression'
            Severity    = 'High'
            Title       = 'Plan regression / plan flip'
            Explanation = $why
            Fixes       = @(
                [pscustomobject]@{ Title = 'Force the faster baseline plan (review first)'; Sql = $forceSql; Rollback = $unforceSql; Notes = 'Forcing is a containment tactic. Monitor duration after forcing and unforce if the workload or schema changes.' }
            )
        })
    }

    # Parameter sniffing / high variance
    $maxMinRatio = Get-SafeRatio $recentMax $recentMin
    $stdevHigh = ($recentAvg -gt 0 -and $recentStdev -ge $recentAvg)
    $samePlan = (-not $planFlipped)
    if ($samePlan -and $recentExec -ge 3 -and $recentMax -ge 100000 -and ($maxMinRatio -ge 10 -or $stdevHigh)) {
        $why = "The same plan_id $recentPlanId shows huge runtime variance: min $(Format-DurationFromUs $recentMin) vs max $(Format-DurationFromUs $recentMax)"
        if ($recentStdev -gt 0) { $why += " (stdev $(Format-DurationFromUs $recentStdev))" }
        $why += ". That pattern is classic parameter sniffing or a highly skewed predicate: one cached plan is excellent for some parameter values and terrible for others. Each execution did not uniformly get slower - some calls are fine, others explode."
        $fixes = @(
            [pscustomobject]@{
                Title = 'Stabilise the plan with OPTIMIZE FOR UNKNOWN (review)'
                Sql = "-- Paste into the module or use a plan guide. Example:`r`n-- OPTION (OPTIMIZE FOR UNKNOWN)"
                Rollback = $null
                Notes = 'OPTIMIZE FOR UNKNOWN uses average density instead of the sniffed value. Good when the sniffed plan is often wrong; bad when one value genuinely needs a special plan.'
            }
            [pscustomobject]@{
                Title = 'Recompile per execution (review)'
                Sql = "-- OPTION (RECOMPILE)`r`n-- or, for a stored procedure:`r`n-- EXEC sys.sp_recompile @objname = N'dbo.YourProcedure';"
                Rollback = $null
                Notes = 'RECOMPILE avoids a bad cached plan at the cost of compile CPU. Use for infrequent, high-impact statements.'
            }
        )
        if ($queryId -gt 0 -and $recentPlanId -gt 0) {
            $fixes += [pscustomobject]@{
                Title = 'Force the current plan only if it is the good one (review)'
                Sql = "EXEC sys.sp_query_store_force_plan @query_id = $queryId, @plan_id = $recentPlanId;"
                Rollback = "EXEC sys.sp_query_store_unforce_plan @query_id = $queryId, @plan_id = $recentPlanId;"
                Notes = 'Only force this plan if you have confirmed it is the fast shape. If sniffing cached the slow shape, forcing it makes the problem permanent.'
            }
        }
        $diagnoses.Add([pscustomobject]@{
            Type        = 'ParameterSniffing'
            Severity    = 'High'
            Title       = 'Parameter sniffing / high runtime variance'
            Explanation = $why
            Fixes       = $fixes
        })
    }

    # Data growth / stale stats
    $statsWarning = $false
    if ($PlanFlags) {
        $warns = @(Get-PropertyValue $PlanFlags 'Warnings' @())
        if ($warns | Where-Object { $_ -match 'statistics' }) { $statsWarning = $true }
    }
    if ($samePlan -and $hasBaseline -and (($readsRatio -ge 1.5 -and $recentReads -ge 1000) -or ($rowsRatio -ge 1.5 -and $recentRows -ge 10) -or $statsWarning) -and ($durationRatio -ge 1.3 -or $readsRatio -ge 1.5)) {
        $tables = @()
        if ($PlanFlags) { $tables = @(Get-PropertyValue $PlanFlags 'Tables' @()) }
        $statSql = Get-UpdateStatisticsSql -Tables $tables
        if (@($statSql).Count -eq 0) {
            $statSql = @("-- Identify tables from the plan, then:`r`nUPDATE STATISTICS [dbo].[YourTable];  -- review first")
        }
        $why = "plan_id $recentPlanId is unchanged, but the work per execution grew"
        if ($hasBaseline) {
            $why += ": average logical reads $(Format-Number $baseReads) -> $(Format-Number $recentReads)"
            $why += ", average rowcount $(Format-Number $baseRows 1) -> $(Format-Number $recentRows 1)"
        }
        $why += ". That usually means the table grew, a predicate became less selective, or statistics went stale so the same plan is now doing more I/O. This is not a plan flip."
        $diagnoses.Add([pscustomobject]@{
            Type        = 'DataGrowthOrStaleStats'
            Severity    = 'Medium'
            Title       = 'Rowcount / data growth or stale statistics'
            Explanation = $why
            Fixes       = @(
                [pscustomobject]@{
                    Title = 'Refresh statistics on tables named in the plan (review)'
                    Sql = ($statSql -join "`r`n")
                    Rollback = $null
                    Notes = 'UPDATE STATISTICS can change plans. Run in a quiet window if the table is large, then re-check Query Store.'
                }
            )
        })
    }

    # Frequency spike vs per-execution slowdown
    if ($hasBaseline -and $freqRatio -ge 3 -and $recentPerHour -ge 10) {
        $eachSlower = ($durationRatio -ge 1.5)
        if ($eachSlower) {
            $why = "Two things changed: each execution got slower (avg $(Format-DurationFromUs $baseAvg) -> $(Format-DurationFromUs $recentAvg)) AND the app called this query about $('{0:N1}' -f $freqRatio)x more often ($(Format-Number $basePerHour 1)/hour -> $(Format-Number $recentPerHour 1)/hour). Treat both: fix the plan/runtime, and check why call volume jumped."
            $sev = 'High'
        } else {
            $why = "Each execution is not meaningfully slower (avg $(Format-DurationFromUs $baseAvg) vs $(Format-DurationFromUs $recentAvg)). The app started calling this query about $('{0:N1}' -f $freqRatio)x more often ($(Format-Number $basePerHour 1)/hour -> $(Format-Number $recentPerHour 1)/hour). The database looks busy because of volume, not because this statement regressed."
            $sev = 'Medium'
        }
        $diagnoses.Add([pscustomobject]@{
            Type        = 'FrequencySpike'
            Severity    = $sev
            Title       = $(if ($eachSlower) { 'Slower executions plus a frequency spike' } else { 'Execution frequency spike' })
            Explanation = $why
            Fixes       = @(
                [pscustomobject]@{
                    Title = 'Confirm call volume from the application side'
                    Sql = @"
-- Query Store volume check (read-only)
SELECT q.query_id, SUM(rs.count_executions) AS executions,
       MIN(i.start_time) AS first_interval, MAX(i.end_time) AS last_interval
FROM sys.query_store_runtime_stats rs
JOIN sys.query_store_runtime_stats_interval i ON rs.runtime_stats_interval_id = i.runtime_stats_interval_id
JOIN sys.query_store_plan p ON rs.plan_id = p.plan_id
JOIN sys.query_store_query q ON p.query_id = q.query_id
WHERE q.query_id = $queryId
GROUP BY q.query_id;
"@
                    Rollback = $null
                    Notes = 'Look for a new app version, a retry storm, a missing cache, or a job that started looping.'
                }
            )
        })
    } elseif ($hasBaseline -and $durationRatio -ge 1.5 -and $recentAvg -ge 50000 -and -not $planFlipped) {
        $already = @($diagnoses | Where-Object { $_.Type -in @('ParameterSniffing', 'DataGrowthOrStaleStats') })
        if ($already.Count -eq 0) {
            $why = "Each execution got slower: average duration $(Format-DurationFromUs $baseAvg) -> $(Format-DurationFromUs $recentAvg) ($('{0:N1}' -f $durationRatio)x). Call volume did not jump enough to explain the incident by itself."
            $diagnoses.Add([pscustomobject]@{
                Type        = 'DurationRegression'
                Severity    = 'High'
                Title       = 'Each execution got slower'
                Explanation = $why
                Fixes       = @()
            })
        }
    }

    # Wait profile shift
    $recentShare = ConvertTo-WaitShareMap $RecentWaits
    $baseShare = ConvertTo-WaitShareMap $BaselineWaits
    $interesting = @('CPU', 'Buffer IO', 'Lock', 'Memory', 'Parallelism', 'Tran Log IO', 'Network IO', 'Buffer Latch')
    $shiftBits = New-Object System.Collections.Generic.List[string]
    foreach ($cat in $interesting) {
        $rShare = 0.0
        $bShare = 0.0
        if ($recentShare.ContainsKey($cat)) { $rShare = [double]$recentShare[$cat] }
        if ($baseShare.ContainsKey($cat)) { $bShare = [double]$baseShare[$cat] }
        $delta = $rShare - $bShare
        if ([Math]::Abs($delta) -ge 0.20) {
            $shiftBits.Add(('{0} {1:P0} -> {2:P0}' -f $cat, $bShare, $rShare))
        }
    }
    $recentDom = Get-DominantWaitCategory $RecentWaits
    $baseDom = Get-DominantWaitCategory $BaselineWaits
    if ($shiftBits.Count -gt 0 -or ($recentDom -and $baseDom -and $recentDom -ne $baseDom -and $hasBaseline)) {
        $why = 'The wait profile moved.'
        if ($baseDom -or $recentDom) { $why += " Dominant wait category: $baseDom -> $recentDom." }
        if ($shiftBits.Count -gt 0) { $why += ' Notable share changes: ' + ($shiftBits -join '; ') + '.' }
        $why += ' Buffer IO / PAGEIOLATCH points at reads and cache; Lock at blocking; Memory at grant waits; Tran Log IO at commit/flush pressure; Parallelism at CX waits; CPU at a plan that simply burns more processor.'
        $diagnoses.Add([pscustomobject]@{
            Type        = 'WaitShift'
            Severity    = 'Medium'
            Title       = 'Wait-profile shift'
            Explanation = $why
            Fixes       = @(
                [pscustomobject]@{
                    Title = 'Inspect current waits for this query hash (read-only)'
                    Sql = @"
SELECT r.session_id, r.wait_type, r.wait_time, r.blocking_session_id, r.cpu_time, r.logical_reads
FROM sys.dm_exec_requests r
WHERE r.query_hash = $(if (Get-PropertyValue $Recent 'QueryHash') { Get-PropertyValue $Recent 'QueryHash' } else { '0x0' })
  AND r.session_id <> @@SPID;
"@
                    Rollback = $null
                    Notes = 'Match the wait to the resource: blocking chain, disk/read latency, memory grants, or log flush.'
                }
            )
        })
    }

    # Aborted / exception
    $abortTotal = $aborted + $exceptions
    $abortRate = 0.0
    if ($recentExec + $abortTotal -gt 0) { $abortRate = $abortTotal / ($recentExec + $abortTotal) }
    if ($abortTotal -ge 3 -or ($abortTotal -gt 0 -and $abortRate -ge 0.05 -and $abortTotal -gt $baseAborted)) {
        $why = "Query Store recorded $([int]$aborted) aborted and $([int]$exceptions) exception execution(s) in the recent window"
        if ($baseAborted -gt 0) { $why += " (baseline aborted count $([int]$baseAborted))" }
        $why += '. Timeouts, client cancels, and attention events often show up here during a slowdown - the query may be slower than the app is willing to wait.'
        $diagnoses.Add([pscustomobject]@{
            Type        = 'AbortedExecutions'
            Severity    = 'High'
            Title       = 'Aborted / timed-out executions'
            Explanation = $why
            Fixes       = @(
                [pscustomobject]@{
                    Title = 'Review aborted Query Store runtime (read-only)'
                    Sql = @"
SELECT execution_type_desc, SUM(count_executions) AS executions,
       AVG(avg_duration) / 1000.0 AS avg_duration_ms
FROM sys.query_store_runtime_stats rs
JOIN sys.query_store_plan p ON rs.plan_id = p.plan_id
WHERE p.query_id = $queryId
GROUP BY execution_type_desc;
"@
                    Rollback = $null
                    Notes = 'execution_type 3 = aborted, 4 = exception. Correlate with app timeout settings.'
                }
            )
        })
    }

    # Forced plan failures
    if ($forceFail -gt 0) {
        $why = "A forced plan is failing (force_failure_count=$([int]$forceFail)"
        if ($forceReason) { $why += ", last reason: $forceReason" }
        $why += '). SQL Server could not use the forced plan, so the engine fell back to whatever it compiled. That often looks like a sudden regression after a schema or index change.'
        $unforce = $null
        if ($queryId -gt 0 -and $recentPlanId -gt 0) {
            $unforce = "EXEC sys.sp_query_store_unforce_plan @query_id = $queryId, @plan_id = $recentPlanId;"
        }
        $diagnoses.Add([pscustomobject]@{
            Type        = 'ForcePlanFailure'
            Severity    = 'High'
            Title       = 'Forced-plan failure'
            Explanation = $why
            Fixes       = @(
                [pscustomobject]@{
                    Title = 'Unforce the failing plan after review'
                    Sql = $(if ($unforce) { $unforce } else { '-- EXEC sys.sp_query_store_unforce_plan @query_id = <id>, @plan_id = <id>;' })
                    Rollback = $(if ($queryId -gt 0 -and $recentPlanId -gt 0) { "EXEC sys.sp_query_store_force_plan @query_id = $queryId, @plan_id = $recentPlanId;" } else { $null })
                    Notes = 'After unforcing, capture the new natural plan and decide whether a rewrite or index is the real fix.'
                }
            )
        })
    }

    # Plan XML red flags
    if ($PlanFlags -and (Get-PropertyValue $PlanFlags 'Parsed' $false)) {
        $flagBits = New-Object System.Collections.Generic.List[string]
        $flagFixes = New-Object System.Collections.Generic.List[object]
        $mi = @(Get-PropertyValue $PlanFlags 'MissingIndexes' @())
        $conv = @(Get-PropertyValue $PlanFlags 'ImplicitConversions' @())
        $spills = @(Get-PropertyValue $PlanFlags 'Spills' @())
        $lookups = @(Get-PropertyValue $PlanFlags 'Lookups' @())
        $scans = @(Get-PropertyValue $PlanFlags 'Scans' @())
        if ($mi.Count -gt 0) {
            $flagBits.Add("$($mi.Count) missing-index suggestion(s)")
            foreach ($m in $mi) {
                $flagFixes.Add([pscustomobject]@{
                    Title = ('Review missing index on {0}.{1}' -f $m.Schema, $m.Table)
                    Sql = [string]$m.CreateSql
                    Rollback = ('DROP INDEX {0} ON {1}.{2};' -f (Get-SqlBracketName ((($m.CreateSql -split '\[')[1] -split '\]')[0])), (Get-SqlBracketName $m.Schema), (Get-SqlBracketName $m.Table))
                    Notes = ('Optimizer impact {0:N1}. Check existing indexes before creating another one.' -f (Get-Numeric $m.Impact 0))
                })
            }
        }
        if ($conv.Count -gt 0) { $flagBits.Add('implicit conversion(s)') }
        if ($spills.Count -gt 0) { $flagBits.Add('tempdb spill(s)') }
        if ($lookups.Count -gt 0) { $flagBits.Add('key/RID lookup(s)') }
        if ($scans.Count -gt 0) { $flagBits.Add('scan(s)') }
        if ($flagBits.Count -gt 0) {
            $why = 'Plan XML red flags: ' + ($flagBits -join ', ') + '.'
            if ($conv.Count -gt 0) { $why += ' Implicit conversions can stop index seeks and skew estimates.' }
            if ($spills.Count -gt 0) { $why += ' Spills mean the memory grant was too small or the rowcount estimate was wrong.' }
            if ($lookups.Count -gt 0) { $why += ' Lookups become expensive when the outer rowcount grows.' }
            if ($scans.Count -gt 0) { $why += ' Scans are not always wrong, but a new scan vs a former seek is a common regression shape.' }
            $diagnoses.Add([pscustomobject]@{
                Type        = 'PlanXmlRedFlags'
                Severity    = $(if ($spills.Count -gt 0 -or $mi.Count -gt 0) { 'Medium' } else { 'Low' })
                Title       = 'Plan XML red flags'
                Explanation = $why
                Fixes       = (ConvertTo-PlainArray $flagFixes)
                Details     = [pscustomobject]@{
                    MissingIndexes = $mi
                    ImplicitConversions = $conv
                    Spills = $spills
                    Lookups = $lookups
                    Scans = $scans
                }
            })
        }
    }

    if ($diagnoses.Count -eq 0 -and $IsLive) {
        $diagnoses.Add([pscustomobject]@{
            Type        = 'HighImpactActive'
            Severity    = 'Medium'
            Title       = 'High-impact active query'
            Explanation = 'This statement is expensive right now (elapsed time, CPU, reads, or waits). Query Store did not show a clear regression vs baseline, so treat it as a live heavy-hitter: check blocking, waits, and the current plan.'
            Fixes       = @()
        })
    }

    return (ConvertTo-PlainArray $diagnoses)
}

function Get-CulpritPriorityBucket {
    param(
        [switch]$IsLive,
        [switch]$IsRegressed,
        [switch]$IsLeadBlocker
    )
    if ($IsLeadBlocker) { return 1 }
    if ($IsLive -and $IsRegressed) { return 2 }
    if ($IsRegressed) { return 3 }
    if ($IsLive) { return 4 }
    return 5
}

function Get-CulpritSeverityScore {
    param($Culprit)
    $score = 0.0
    $bucket = [int](Get-PropertyValue $Culprit 'PriorityBucket' 5)
    $score += (6 - $bucket) * 1000000
    $score += Get-Numeric (Get-PropertyValue $Culprit 'ImpactScore' 0)
    $diags = @(Get-PropertyValue $Culprit 'Diagnoses' @())
    foreach ($d in $diags) {
        switch ([string]$d.Severity) {
            'High'   { $score += 50000 }
            'Medium' { $score += 10000 }
            'Low'    { $score += 1000 }
        }
    }
    return $score
}

function Test-QueryIsRegressed {
    param($Recent, $Baseline)
    if ($null -eq $Recent) { return $false }
    $recentAvg = Get-Numeric (Get-PropertyValue $Recent 'AvgDurationUs' 0)
    $baseAvg = Get-Numeric (Get-PropertyValue $Baseline 'AvgDurationUs' 0)
    $baseExec = Get-Numeric (Get-PropertyValue $Baseline 'Executions' 0)
    $recentPerHour = Get-Numeric (Get-PropertyValue $Recent 'ExecutionsPerHour' 0)
    $basePerHour = Get-Numeric (Get-PropertyValue $Baseline 'ExecutionsPerHour' 0)
    $aborted = (Get-Numeric (Get-PropertyValue $Recent 'AbortedCount' 0)) + (Get-Numeric (Get-PropertyValue $Recent 'ExceptionCount' 0))
    if ($aborted -ge 3) { return $true }
    if ($baseExec -le 0) {
        return ($recentAvg -ge 500000)  # 500 ms with no baseline: still interesting
    }
    if ((Get-SafeRatio $recentAvg $baseAvg) -ge 1.5 -and $recentAvg -ge 50000) { return $true }
    if ((Get-SafeRatio $recentPerHour $basePerHour) -ge 3 -and $recentPerHour -ge 10) { return $true }
    $recentReads = Get-Numeric (Get-PropertyValue $Recent 'AvgLogicalReads' 0)
    $baseReads = Get-Numeric (Get-PropertyValue $Baseline 'AvgLogicalReads' 0)
    if ((Get-SafeRatio $recentReads $baseReads) -ge 1.5 -and $recentReads -ge 1000) { return $true }
    return $false
}

# ---------------------------------------------------------------------------
# Collection SQL
# ---------------------------------------------------------------------------

function Get-LiveActivitySql {
    return @"
SET NOCOUNT ON;
DECLARE @dbid int = DB_ID();
DECLARE @spid int = @@SPID;

;WITH blockers AS (
    SELECT DISTINCT r.blocking_session_id AS session_id
    FROM sys.dm_exec_requests r
    WHERE r.blocking_session_id > 0
      AND r.database_id = @dbid
    UNION
    SELECT DISTINCT wt.blocking_session_id
    FROM sys.dm_os_waiting_tasks wt
    INNER JOIN sys.dm_exec_requests r2 ON r2.session_id = wt.session_id
    WHERE wt.blocking_session_id > 0
      AND r2.database_id = @dbid
)
SELECT
    s.session_id,
    r.request_id,
    s.login_name,
    s.host_name,
    s.program_name,
    s.status AS session_status,
    COALESCE(r.status, s.status) AS status,
    r.command,
    r.start_time,
    COALESCE(r.total_elapsed_time, 0) AS total_elapsed_time,
    COALESCE(r.cpu_time, s.cpu_time) AS cpu_time,
    COALESCE(r.logical_reads, s.logical_reads) AS logical_reads,
    COALESCE(r.reads, s.reads) AS reads,
    COALESCE(r.writes, s.writes) AS writes,
    r.wait_type,
    COALESCE(r.wait_time, 0) AS wait_time,
    r.wait_resource,
    COALESCE(r.blocking_session_id, 0) AS blocking_session_id,
    r.query_hash,
    r.query_plan_hash,
    DB_NAME(COALESCE(r.database_id, s.database_id)) AS database_name,
    COALESCE(t.text, t2.text) AS sql_text,
    qp.query_plan,
    mg.wait_time_ms AS grant_wait_ms,
    mg.requested_memory_kb,
    mg.granted_memory_kb,
    mg.used_memory_kb
FROM sys.dm_exec_sessions s
LEFT JOIN sys.dm_exec_requests r
    ON r.session_id = s.session_id
LEFT JOIN sys.dm_exec_connections c
    ON c.session_id = s.session_id
OUTER APPLY sys.dm_exec_sql_text(COALESCE(r.sql_handle, c.most_recent_sql_handle)) t
OUTER APPLY sys.dm_exec_sql_text(c.most_recent_sql_handle) t2
OUTER APPLY sys.dm_exec_query_plan(r.plan_handle) qp
LEFT JOIN sys.dm_exec_query_memory_grants mg
    ON mg.session_id = s.session_id
   AND mg.request_id = COALESCE(r.request_id, 0)
WHERE s.session_id <> @spid
  AND s.is_user_process = 1
  AND (
        (r.session_id IS NOT NULL AND r.database_id = @dbid)
        OR s.session_id IN (SELECT session_id FROM blockers)
      )
  AND (
        r.session_id IS NOT NULL
        OR s.session_id IN (SELECT session_id FROM blockers)
      );
"@
}

function Get-WaitingTasksSql {
    return @"
SET NOCOUNT ON;
SELECT
    wt.session_id,
    wt.blocking_session_id,
    wt.wait_type,
    wt.wait_duration_ms,
    wt.resource_description
FROM sys.dm_os_waiting_tasks wt
INNER JOIN sys.dm_exec_sessions s ON s.session_id = wt.session_id
WHERE wt.blocking_session_id IS NOT NULL
  AND wt.blocking_session_id <> 0
  AND s.is_user_process = 1
  AND wt.session_id <> @@SPID;
"@
}

function Get-QueryStoreOptionsSql {
    param([int]$ProductMajorVersion)
    if ($ProductMajorVersion -ge 14) {
        return @"
SELECT
    actual_state_desc,
    desired_state_desc,
    readonly_reason,
    current_storage_size_mb,
    max_storage_size_mb,
    query_capture_mode_desc,
    size_based_cleanup_mode_desc,
    wait_stats_capture_mode_desc,
    stale_query_threshold_days,
    interval_length_minutes
FROM sys.database_query_store_options;
"@
    }
    return @"
SELECT
    actual_state_desc,
    desired_state_desc,
    readonly_reason,
    current_storage_size_mb,
    max_storage_size_mb,
    query_capture_mode_desc,
    size_based_cleanup_mode_desc,
    CAST(NULL AS nvarchar(60)) AS wait_stats_capture_mode_desc,
    stale_query_threshold_days,
    interval_length_minutes
FROM sys.database_query_store_options;
"@
}

function Get-QueryStoreWindowSql {
    param(
        [Parameter(Mandatory)][string]$WindowPredicate
    )
    return @"
SET NOCOUNT ON;
;WITH stats AS (
    SELECT
        q.query_id,
        p.plan_id,
        q.query_hash,
        p.query_plan_hash,
        q.object_id,
        rs.execution_type,
        rs.count_executions,
        rs.avg_duration,
        rs.min_duration,
        rs.max_duration,
        rs.stdev_duration,
        rs.avg_cpu_time,
        rs.avg_logical_io_reads,
        rs.avg_rowcount
    FROM sys.query_store_runtime_stats rs
    INNER JOIN sys.query_store_runtime_stats_interval i
        ON rs.runtime_stats_interval_id = i.runtime_stats_interval_id
    INNER JOIN sys.query_store_plan p
        ON rs.plan_id = p.plan_id
    INNER JOIN sys.query_store_query q
        ON p.query_id = q.query_id
    WHERE $WindowPredicate
)
SELECT
    query_id,
    plan_id,
    query_hash,
    query_plan_hash,
    object_id,
    SUM(CASE WHEN execution_type = 0 THEN count_executions ELSE 0 END) AS executions,
    SUM(CASE WHEN execution_type = 3 THEN count_executions ELSE 0 END) AS aborted_count,
    SUM(CASE WHEN execution_type = 4 THEN count_executions ELSE 0 END) AS exception_count,
    CASE WHEN SUM(CASE WHEN execution_type = 0 THEN count_executions ELSE 0 END) = 0 THEN 0
         ELSE SUM(CASE WHEN execution_type = 0 THEN avg_duration * count_executions ELSE 0 END)
              / SUM(CASE WHEN execution_type = 0 THEN count_executions ELSE 0 END)
    END AS avg_duration,
    MIN(CASE WHEN execution_type = 0 THEN min_duration END) AS min_duration,
    MAX(CASE WHEN execution_type = 0 THEN max_duration END) AS max_duration,
    MAX(CASE WHEN execution_type = 0 THEN stdev_duration END) AS stdev_duration,
    CASE WHEN SUM(CASE WHEN execution_type = 0 THEN count_executions ELSE 0 END) = 0 THEN 0
         ELSE SUM(CASE WHEN execution_type = 0 THEN avg_cpu_time * count_executions ELSE 0 END)
              / SUM(CASE WHEN execution_type = 0 THEN count_executions ELSE 0 END)
    END AS avg_cpu_time,
    CASE WHEN SUM(CASE WHEN execution_type = 0 THEN count_executions ELSE 0 END) = 0 THEN 0
         ELSE SUM(CASE WHEN execution_type = 0 THEN avg_logical_io_reads * count_executions ELSE 0 END)
              / SUM(CASE WHEN execution_type = 0 THEN count_executions ELSE 0 END)
    END AS avg_logical_io_reads,
    CASE WHEN SUM(CASE WHEN execution_type = 0 THEN count_executions ELSE 0 END) = 0 THEN 0
         ELSE SUM(CASE WHEN execution_type = 0 THEN avg_rowcount * count_executions ELSE 0 END)
              / SUM(CASE WHEN execution_type = 0 THEN count_executions ELSE 0 END)
    END AS avg_rowcount
FROM stats
GROUP BY query_id, plan_id, query_hash, query_plan_hash, object_id;
"@
}

function Get-QueryStoreTextSql {
    param([int[]]$QueryIds)
    $ids = @($QueryIds | Where-Object { $_ -gt 0 } | Select-Object -Unique)
    if ($ids.Count -eq 0) { return $null }
    $in = ($ids -join ',')
    return @"
SELECT
    q.query_id,
    q.object_id,
    OBJECT_SCHEMA_NAME(q.object_id) AS schema_name,
    OBJECT_NAME(q.object_id) AS object_name,
    qt.query_sql_text
FROM sys.query_store_query q
INNER JOIN sys.query_store_query_text qt
    ON q.query_text_id = qt.query_text_id
WHERE q.query_id IN ($in);
"@
}

function Get-QueryStorePlanSql {
    param([int[]]$PlanIds)
    $ids = @($PlanIds | Where-Object { $_ -gt 0 } | Select-Object -Unique)
    if ($ids.Count -eq 0) { return $null }
    $in = ($ids -join ',')
    return @"
SELECT
    p.plan_id,
    p.query_id,
    p.is_forced_plan,
    p.force_failure_count,
    p.last_force_failure_reason_desc,
    CAST(p.query_plan AS nvarchar(max)) AS query_plan
FROM sys.query_store_plan p
WHERE p.plan_id IN ($in);
"@
}

function Get-QueryStoreWaitSql {
    param([Parameter(Mandatory)][string]$WindowPredicate)
    return @"
SELECT
    p.query_id,
    ws.wait_category_desc,
    SUM(ws.total_query_wait_time_ms) AS wait_ms
FROM sys.query_store_wait_stats ws
INNER JOIN sys.query_store_runtime_stats_interval i
    ON ws.runtime_stats_interval_id = i.runtime_stats_interval_id
INNER JOIN sys.query_store_plan p
    ON ws.plan_id = p.plan_id
WHERE $WindowPredicate
GROUP BY p.query_id, ws.wait_category_desc;
"@
}

function ConvertTo-WindowStatsObject {
    param(
        $Row,
        [double]$WindowHours
    )
    $exec = Get-Numeric (Get-PropertyValue $Row 'executions' 0)
    $perHour = 0
    if ($WindowHours -gt 0) { $perHour = $exec / $WindowHours }
    return [pscustomobject]@{
        QueryId              = [int](Get-Numeric (Get-PropertyValue $Row 'query_id' 0))
        PlanId               = [int](Get-Numeric (Get-PropertyValue $Row 'plan_id' 0))
        DominantPlanId       = [int](Get-Numeric (Get-PropertyValue $Row 'plan_id' 0))
        QueryHash            = ConvertTo-HexHash (Get-PropertyValue $Row 'query_hash')
        QueryPlanHash        = ConvertTo-HexHash (Get-PropertyValue $Row 'query_plan_hash')
        ObjectId             = [int](Get-Numeric (Get-PropertyValue $Row 'object_id' 0))
        Executions           = $exec
        ExecutionsPerHour    = $perHour
        AbortedCount         = Get-Numeric (Get-PropertyValue $Row 'aborted_count' 0)
        ExceptionCount       = Get-Numeric (Get-PropertyValue $Row 'exception_count' 0)
        AvgDurationUs        = Get-Numeric (Get-PropertyValue $Row 'avg_duration' 0)
        MinDurationUs        = Get-Numeric (Get-PropertyValue $Row 'min_duration' 0)
        MaxDurationUs        = Get-Numeric (Get-PropertyValue $Row 'max_duration' 0)
        StdevDurationUs      = Get-Numeric (Get-PropertyValue $Row 'stdev_duration' 0)
        AvgCpuUs             = Get-Numeric (Get-PropertyValue $Row 'avg_cpu_time' 0)
        AvgLogicalReads      = Get-Numeric (Get-PropertyValue $Row 'avg_logical_io_reads' 0)
        AvgRowcount          = Get-Numeric (Get-PropertyValue $Row 'avg_rowcount' 0)
        ForceFailureCount    = 0
        LastForceFailureReason = ''
        IsForcedPlan         = $false
    }
}

function Merge-PlanStatsToQuery {
    param(
        [object[]]$PlanRows,
        [double]$WindowHours
    )
    $byQuery = @{}
    foreach ($row in @($PlanRows)) {
        $qid = [int](Get-Numeric (Get-PropertyValue $row 'query_id' 0))
        if (-not $byQuery.ContainsKey($qid)) { $byQuery[$qid] = New-Object System.Collections.Generic.List[object] }
        $byQuery[$qid].Add((ConvertTo-WindowStatsObject -Row $row -WindowHours $WindowHours))
    }

    $merged = New-Object System.Collections.Generic.List[object]
    foreach ($qid in @($byQuery.Keys)) {
        $plans = @($byQuery[$qid])
        $exec = 0.0; $aborted = 0.0; $exceptions = 0.0
        $durSum = 0.0; $cpuSum = 0.0; $readSum = 0.0; $rowSum = 0.0
        $minD = [double]::MaxValue; $maxD = 0.0; $stdev = 0.0
        foreach ($p in $plans) {
            $e = [double]$p.Executions
            $exec += $e
            $aborted += [double]$p.AbortedCount
            $exceptions += [double]$p.ExceptionCount
            $durSum += ([double]$p.AvgDurationUs * $e)
            $cpuSum += ([double]$p.AvgCpuUs * $e)
            $readSum += ([double]$p.AvgLogicalReads * $e)
            $rowSum += ([double]$p.AvgRowcount * $e)
            if ($p.MinDurationUs -gt 0 -and $p.MinDurationUs -lt $minD) { $minD = $p.MinDurationUs }
            if ($p.MaxDurationUs -gt $maxD) { $maxD = $p.MaxDurationUs }
            if ($p.StdevDurationUs -gt $stdev) { $stdev = $p.StdevDurationUs }
        }
        if ($minD -eq [double]::MaxValue) { $minD = 0 }
        $dominant = @($plans | Sort-Object { $_.AvgDurationUs * $_.Executions } -Descending | Select-Object -First 1)
        $perHour = 0
        if ($WindowHours -gt 0) { $perHour = $exec / $WindowHours }
        $avgDur = 0; $avgCpu = 0; $avgReads = 0; $avgRows = 0
        if ($exec -gt 0) {
            $avgDur = $durSum / $exec
            $avgCpu = $cpuSum / $exec
            $avgReads = $readSum / $exec
            $avgRows = $rowSum / $exec
        }
        $merged.Add([pscustomobject]@{
            QueryId = $qid
            DominantPlanId = $(if ($dominant) { $dominant.PlanId } else { 0 })
            QueryHash = $(if ($dominant) { $dominant.QueryHash } else { $null })
            QueryPlanHash = $(if ($dominant) { $dominant.QueryPlanHash } else { $null })
            ObjectId = $(if ($dominant) { $dominant.ObjectId } else { 0 })
            Executions = $exec
            ExecutionsPerHour = $perHour
            AbortedCount = $aborted
            ExceptionCount = $exceptions
            AvgDurationUs = $avgDur
            MinDurationUs = $minD
            MaxDurationUs = $maxD
            StdevDurationUs = $stdev
            AvgCpuUs = $avgCpu
            AvgLogicalReads = $avgReads
            AvgRowcount = $avgRows
            Plans = $plans
            ForceFailureCount = 0
            LastForceFailureReason = ''
        })
    }
    return (ConvertTo-PlainArray $merged)
}

function ConvertTo-WaitMapByQuery {
    param([object[]]$WaitRows)
    $map = @{}
    foreach ($row in @($WaitRows)) {
        $qid = [int](Get-Numeric (Get-PropertyValue $row 'query_id' 0))
        $cat = [string](Get-PropertyValue $row 'wait_category_desc' 'Unknown')
        $ms = Get-Numeric (Get-PropertyValue $row 'wait_ms' 0)
        if (-not $map.ContainsKey($qid)) { $map[$qid] = @{} }
        if (-not $map[$qid].ContainsKey($cat)) { $map[$qid][$cat] = 0 }
        $map[$qid][$cat] += $ms
    }
    return $map
}

# ---------------------------------------------------------------------------
# HTML report
# ---------------------------------------------------------------------------

function Get-AnalyzerHtmlCss {
    return @'
:root{
  --navy:#0f172a; --panel:#f8fafc; --border:#e2e8f0; --text:#1e293b; --muted:#64748b;
  --high:#dc2626; --medium:#d97706; --low:#2563eb; --ok:#059669; --bg:#f1f5f9;
}
*{box-sizing:border-box;}
body{margin:0;font-family:'Segoe UI',Calibri,Arial,sans-serif;background:var(--bg);color:var(--text);}
header.report-header{background:linear-gradient(135deg,var(--navy),#1e3a5f);color:#fff;padding:28px 40px;}
header.report-header h1{margin:0 0 6px 0;font-size:26px;}
header.report-header .sub{opacity:.88;font-size:14px;}
.container{max-width:1180px;margin:0 auto;padding:24px 20px 56px;}
.card{background:#fff;border:1px solid var(--border);border-radius:10px;padding:20px 22px;margin-bottom:20px;box-shadow:0 1px 2px rgba(0,0,0,.04);}
.card h2{margin:0 0 12px 0;font-size:18px;}
.grid-4{display:grid;grid-template-columns:repeat(4,1fr);gap:12px;margin:12px 0 16px;}
.stat-box{background:var(--panel);border:1px solid var(--border);border-radius:8px;padding:14px;text-align:center;}
.stat-box .num{font-size:28px;font-weight:700;}
.stat-box .lbl{font-size:11px;color:var(--muted);text-transform:uppercase;letter-spacing:.04em;}
.badge{display:inline-block;padding:3px 10px;border-radius:20px;font-size:11px;font-weight:700;color:#fff;}
.sev-high{background:var(--high);} .sev-medium{background:var(--medium);} .sev-low{background:var(--low);} .sev-ok{background:var(--ok);}
.callout{border-radius:8px;padding:14px 16px;margin:12px 0;background:#eff6ff;border:1px solid #bfdbfe;}
.callout strong{color:#1e3a8a;}
.notice{background:#fffbeb;border:1px solid #fde68a;border-radius:8px;padding:12px 14px;color:#92400e;margin:10px 0;}
table{border-collapse:collapse;width:100%;font-size:13px;}
th,td{padding:8px 9px;border-bottom:1px solid var(--border);text-align:left;vertical-align:top;}
th{background:var(--panel);font-size:11px;text-transform:uppercase;letter-spacing:.03em;color:var(--muted);}
.muted{color:var(--muted);font-size:13px;}
.why{background:#f8fafc;border-left:4px solid #1e3a5f;padding:10px 12px;margin:10px 0;}
.fix{border:1px solid var(--border);border-radius:8px;padding:10px 12px;margin:8px 0;background:#fcfcfd;}
.fix h4{margin:0 0 6px 0;font-size:13px;}
pre{background:#0f172a;color:#e2e8f0;padding:10px 12px;border-radius:6px;overflow:auto;font-size:12px;line-height:1.45;white-space:pre-wrap;}
button.copy{border:1px solid var(--border);background:#fff;border-radius:6px;padding:5px 10px;cursor:pointer;font-size:12px;margin:4px 6px 4px 0;}
button.copy:hover{background:#f1f5f9;}
details{margin:8px 0;}
summary{cursor:pointer;font-weight:600;}
.metrics{display:grid;grid-template-columns:repeat(3,1fr);gap:8px;margin:8px 0;}
.metric{background:var(--panel);border:1px solid var(--border);border-radius:6px;padding:8px 10px;font-size:12px;}
.metric b{display:block;font-size:14px;}
.delta-bad{color:var(--high);font-weight:700;}
.delta-good{color:var(--ok);font-weight:700;}
footer{text-align:center;color:var(--muted);font-size:12px;padding:18px;}
@media (max-width:800px){.grid-4,.metrics{grid-template-columns:1fr 1fr;}}
'@
}

function Get-AnalyzerHtmlJs {
    return @'
function copySql(id){
  var el = document.getElementById(id);
  if(!el) return;
  var text = el.innerText;
  function done(){ }
  if(navigator.clipboard && navigator.clipboard.writeText){
    navigator.clipboard.writeText(text).then(done, fallback);
  } else { fallback(); }
  function fallback(){
    var ta = document.createElement('textarea');
    ta.value = text; document.body.appendChild(ta); ta.select();
    try { document.execCommand('copy'); } catch(e) {}
    document.body.removeChild(ta);
  }
}
'@
}

function New-QueryStoreAnalyzerHtml {
    param(
        [Parameter(Mandatory)]$Analysis
    )

    $css = Get-AnalyzerHtmlCss
    $js = Get-AnalyzerHtmlJs
    $health = $Analysis.Health
    $generated = [string]$Analysis.GeneratedAt
    $instance = ConvertTo-HtmlEncoded ([string]$Analysis.SqlInstance)
    $db = ConvertTo-HtmlEncoded ([string]$Analysis.Database)
    $startHere = ConvertTo-HtmlEncoded ([string]$Analysis.StartHere)
    $healthSummary = ConvertTo-HtmlEncoded ([string]$health.Summary)
    $healthBadge = ConvertTo-HtmlEncoded ([string]$health.Badge)
    $healthClass = 'sev-ok'
    if ($health.Severity -eq 'High') { $healthClass = 'sev-high' }
    elseif ($health.Severity -eq 'Medium') { $healthClass = 'sev-medium' }

    $sb = New-Object System.Text.StringBuilder
    [void]$sb.AppendLine('<!DOCTYPE html>')
    [void]$sb.AppendLine('<html lang="en"><head><meta charset="UTF-8" />')
    [void]$sb.AppendLine('<meta name="viewport" content="width=device-width, initial-scale=1.0" />')
    [void]$sb.AppendLine('<title>Query Store Analyzer - ' + $db + '</title>')
    [void]$sb.AppendLine('<style>' + $css + '</style></head><body>')
    [void]$sb.AppendLine('<header class="report-header">')
    [void]$sb.AppendLine('<h1>Query Store Analyzer</h1>')
    [void]$sb.AppendLine('<div class="sub">' + $instance + ' &middot; ' + $db + ' &middot; Generated ' + (ConvertTo-HtmlEncoded $generated) + ' &middot; Recent ' + $Analysis.RecentHours + 'h vs baseline ' + $Analysis.BaselineDays + 'd</div>')
    [void]$sb.AppendLine('</header><div class="container">')

    [void]$sb.AppendLine('<div class="card"><h2>What''s going on</h2>')
    [void]$sb.AppendLine('<div class="grid-4">')
    [void]$sb.AppendLine('<div class="stat-box"><div class="num"><span class="badge ' + $healthClass + '">' + $healthBadge + '</span></div><div class="lbl">Query Store</div></div>')
    [void]$sb.AppendLine('<div class="stat-box"><div class="num">' + @($Analysis.BlockingChains).Count + '</div><div class="lbl">Blocking chains</div></div>')
    [void]$sb.AppendLine('<div class="stat-box"><div class="num">' + @($Analysis.LiveRequests).Count + '</div><div class="lbl">Live requests</div></div>')
    [void]$sb.AppendLine('<div class="stat-box"><div class="num">' + @($Analysis.Culprits).Count + '</div><div class="lbl">Culprits</div></div>')
    [void]$sb.AppendLine('</div>')
    [void]$sb.AppendLine('<p>' + $healthSummary + '</p>')
    [void]$sb.AppendLine('<div class="callout"><strong>Start here.</strong> ' + $startHere + '</div>')

    foreach ($fix in @($health.Fixes)) {
        $fid = 'qs-health-' + [guid]::NewGuid().ToString('N')
        [void]$sb.AppendLine('<div class="fix"><h4>' + (ConvertTo-HtmlEncoded $fix.Title) + '</h4>')
        if ($fix.Notes) { [void]$sb.AppendLine('<p class="muted">' + (ConvertTo-HtmlEncoded $fix.Notes) + '</p>') }
        [void]$sb.AppendLine('<pre id="' + $fid + '">' + (ConvertTo-HtmlEncoded $fix.Sql) + '</pre>')
        [void]$sb.AppendLine('<button class="copy" onclick="copySql(''' + $fid + ''')">Copy T-SQL</button>')
        if ($fix.Rollback) {
            $rid = $fid + '-rb'
            [void]$sb.AppendLine('<pre id="' + $rid + '">' + (ConvertTo-HtmlEncoded $fix.Rollback) + '</pre>')
            [void]$sb.AppendLine('<button class="copy" onclick="copySql(''' + $rid + ''')">Copy rollback</button>')
        }
        [void]$sb.AppendLine('</div>')
    }
    [void]$sb.AppendLine('</div>')

    $rank = 1
    foreach ($c in @($Analysis.Culprits)) {
        $sevClass = 'sev-medium'
        if ($c.Severity -eq 'High') { $sevClass = 'sev-high' }
        elseif ($c.Severity -eq 'Low') { $sevClass = 'sev-low' }
        [void]$sb.AppendLine('<div class="card">')
        [void]$sb.AppendLine('<h2>#' + $rank + ' &middot; ' + (ConvertTo-HtmlEncoded $c.Title) + ' <span class="badge ' + $sevClass + '">' + (ConvertTo-HtmlEncoded $c.Severity) + '</span></h2>')
        [void]$sb.AppendLine('<p class="muted">' + (ConvertTo-HtmlEncoded $c.Category) + $(if ($c.QueryId) { ' &middot; query_id ' + $c.QueryId } else { '' }) + $(if ($c.ObjectName) { ' &middot; ' + (ConvertTo-HtmlEncoded $c.ObjectName) } else { '' }) + '</p>')

        foreach ($d in @($c.Diagnoses)) {
            [void]$sb.AppendLine('<div class="why"><strong>' + (ConvertTo-HtmlEncoded $d.Title) + '.</strong> ' + (ConvertTo-HtmlEncoded $d.Explanation) + '</div>')
        }

        $recent = $c.Recent
        $base = $c.Baseline
        if ($recent -or $base) {
        [void]$sb.AppendLine('<div class="metrics">')
        $rDur = 0; $bDur = 0; $rCpu = 0; $bCpu = 0; $rReads = 0; $bReads = 0; $rEx = 0; $bEx = 0
        if ($recent) {
            $rDur = Get-Numeric $recent.AvgDurationUs 0
            $rCpu = Get-Numeric $recent.AvgCpuUs 0
            $rReads = Get-Numeric $recent.AvgLogicalReads 0
            $rEx = Get-Numeric $recent.Executions 0
        }
        if ($base) {
            $bDur = Get-Numeric $base.AvgDurationUs 0
            $bCpu = Get-Numeric $base.AvgCpuUs 0
            $bReads = Get-Numeric $base.AvgLogicalReads 0
            $bEx = Get-Numeric $base.Executions 0
        }
        $durClass = ''
        if ($bDur -gt 0 -and $rDur -gt ($bDur * 1.5)) { $durClass = 'delta-bad' }
        [void]$sb.AppendLine('<div class="metric">Avg duration<b class="' + $durClass + '">' + (ConvertTo-HtmlEncoded (Format-DurationFromUs $bDur)) + ' &rarr; ' + (ConvertTo-HtmlEncoded (Format-DurationFromUs $rDur)) + '</b>baseline &rarr; recent</div>')
        [void]$sb.AppendLine('<div class="metric">Avg CPU<b>' + (ConvertTo-HtmlEncoded (Format-DurationFromUs $bCpu)) + ' &rarr; ' + (ConvertTo-HtmlEncoded (Format-DurationFromUs $rCpu)) + '</b>baseline &rarr; recent</div>')
        [void]$sb.AppendLine('<div class="metric">Avg logical reads<b>' + (ConvertTo-HtmlEncoded (Format-Number $bReads)) + ' &rarr; ' + (ConvertTo-HtmlEncoded (Format-Number $rReads)) + '</b>baseline &rarr; recent</div>')
        [void]$sb.AppendLine('<div class="metric">Executions<b>' + (ConvertTo-HtmlEncoded (Format-Number $bEx)) + ' &rarr; ' + (ConvertTo-HtmlEncoded (Format-Number $rEx)) + '</b>baseline &rarr; recent</div>')
        $planText = ''
        if ($base) { $planText += 'baseline plan ' + $base.DominantPlanId }
        if ($recent) { $planText += ' -> recent plan ' + $recent.DominantPlanId }
        [void]$sb.AppendLine('<div class="metric">Plan IDs<b>' + (ConvertTo-HtmlEncoded $planText) + '</b></div>')
        $waitText = [string]$c.WaitShiftSummary
        if ([string]::IsNullOrWhiteSpace($waitText)) { $waitText = 'n/a' }
        [void]$sb.AppendLine('<div class="metric">Wait shift<b>' + (ConvertTo-HtmlEncoded $waitText) + '</b></div>')
        [void]$sb.AppendLine('</div>')
        } elseif ($c.WaitShiftSummary) {
            [void]$sb.AppendLine('<p class="muted">Waits: ' + (ConvertTo-HtmlEncoded ([string]$c.WaitShiftSummary)) + '</p>')
        }

        if ($c.SqlText) {
            [void]$sb.AppendLine('<details><summary>SQL text</summary><pre>' + (ConvertTo-HtmlEncoded $c.SqlText) + '</pre></details>')
        }

        if ($c.PlanFlags) {
            $pf = $c.PlanFlags
            $bits = @()
            if (@($pf.MissingIndexes).Count) { $bits += ('missing indexes: ' + @($pf.MissingIndexes).Count) }
            if (@($pf.ImplicitConversions).Count) { $bits += 'implicit conversions' }
            if (@($pf.Spills).Count) { $bits += 'tempdb spills' }
            if (@($pf.Lookups).Count) { $bits += 'lookups' }
            if (@($pf.Scans).Count) { $bits += 'scans' }
            if ($bits.Count -gt 0) {
                [void]$sb.AppendLine('<p><strong>Plan red flags:</strong> ' + (ConvertTo-HtmlEncoded ($bits -join ', ')) + '</p>')
            }
        }

        $fixIndex = 0
        $allFixes = New-Object System.Collections.Generic.List[object]
        foreach ($d in @($c.Diagnoses)) { foreach ($f in @($d.Fixes)) { if ($f) { $allFixes.Add($f) } } }
        if ($c.PlanFlags) {
            foreach ($m in @(Get-PropertyValue $c.PlanFlags 'MissingIndexes' @())) {
                if (-not $m -or -not $m.CreateSql) { continue }
                $already = $false
                foreach ($existing in $allFixes) {
                    if ([string]$existing.Sql -eq [string]$m.CreateSql) { $already = $true; break }
                }
                if ($already) { continue }
                $ixName = 'IX_QsAnalyzer'
                if ($m.CreateSql -match 'CREATE INDEX \[([^\]]+)\]') { $ixName = $Matches[1] }
                $allFixes.Add([pscustomobject]@{
                    Title = ('Review missing index on {0}.{1}' -f $m.Schema, $m.Table)
                    Sql = [string]$m.CreateSql
                    Rollback = ('DROP INDEX {0} ON {1}.{2};' -f (Get-SqlBracketName $ixName), (Get-SqlBracketName $m.Schema), (Get-SqlBracketName $m.Table))
                    Notes = 'Optimizer missing-index suggestion from the plan XML. Check existing indexes before creating another one.'
                })
            }
        }
        if ($allFixes.Count -gt 0) {
            [void]$sb.AppendLine('<h3>Recommended fixes</h3>')
            [void]$sb.AppendLine('<p class="muted">Review every statement. This tool never applies changes.</p>')
            foreach ($f in $allFixes) {
                $fixIndex++
                $fid = 'fix-' + $rank + '-' + $fixIndex
                [void]$sb.AppendLine('<div class="fix"><h4>' + (ConvertTo-HtmlEncoded $f.Title) + '</h4>')
                if ($f.Notes) { [void]$sb.AppendLine('<p class="muted">' + (ConvertTo-HtmlEncoded $f.Notes) + '</p>') }
                [void]$sb.AppendLine('<pre id="' + $fid + '">' + (ConvertTo-HtmlEncoded $f.Sql) + '</pre>')
                [void]$sb.AppendLine('<button class="copy" onclick="copySql(''' + $fid + ''')">Copy T-SQL</button>')
                if ($f.Rollback) {
                    $rid = $fid + '-rb'
                    [void]$sb.AppendLine('<pre id="' + $rid + '">' + (ConvertTo-HtmlEncoded $f.Rollback) + '</pre>')
                    [void]$sb.AppendLine('<button class="copy" onclick="copySql(''' + $rid + ''')">Copy rollback</button>')
                }
                [void]$sb.AppendLine('</div>')
            }
        }

        [void]$sb.AppendLine('</div>')
        $rank++
    }

    [void]$sb.AppendLine('<div class="card"><h2>Live activity and blocking</h2>')
    if (@($Analysis.BlockingChains).Count -gt 0) {
        [void]$sb.AppendLine('<h3>Blocking chains</h3><table><thead><tr><th>Lead SPID</th><th>Login</th><th>Victims</th><th>Wait types</th><th>Longest wait</th><th>Lead SQL</th></tr></thead><tbody>')
        foreach ($ch in @($Analysis.BlockingChains)) {
            $sqlSnip = [string]$ch.LeadSqlText
            if ($sqlSnip.Length -gt 180) { $sqlSnip = $sqlSnip.Substring(0, 180) + '...' }
            [void]$sb.AppendLine('<tr><td>' + $ch.LeadSessionId + '</td><td>' + (ConvertTo-HtmlEncoded $ch.LeadLogin) + '</td><td>' + $ch.VictimCount + ' (' + (ConvertTo-HtmlEncoded (($ch.VictimSessionIds | ForEach-Object { $_ }) -join ', ')) + ')</td><td>' + (ConvertTo-HtmlEncoded (@($ch.WaitTypes) -join ', ')) + '</td><td>' + ('{0:N0} ms' -f $ch.MaxBlockedMs) + '</td><td>' + (ConvertTo-HtmlEncoded $sqlSnip) + '</td></tr>')
        }
        [void]$sb.AppendLine('</tbody></table>')
    } else {
        [void]$sb.AppendLine('<p class="muted">No blocking chains were visible at capture time.</p>')
    }

    [void]$sb.AppendLine('<h3>Active requests</h3>')
    if (@($Analysis.LiveRequests).Count -eq 0) {
        [void]$sb.AppendLine('<p class="muted">No user requests were running in this database at capture time. Short bursts may already have finished - check the culprit cards for recent Query Store regressions.</p>')
    } else {
        [void]$sb.AppendLine('<table><thead><tr><th>SPID</th><th>Login</th><th>Status</th><th>Elapsed</th><th>CPU</th><th>Reads</th><th>Wait</th><th>Blocked by</th><th>SQL</th></tr></thead><tbody>')
        foreach ($r in @($Analysis.LiveRequests)) {
            $sqlSnip = [string](Get-PropertyValue $r 'sql_text' '')
            if ($sqlSnip.Length -gt 140) { $sqlSnip = $sqlSnip.Substring(0, 140) + '...' }
            [void]$sb.AppendLine('<tr><td>' + (Get-PropertyValue $r 'session_id') + '</td><td>' + (ConvertTo-HtmlEncoded ([string](Get-PropertyValue $r 'login_name'))) + '</td><td>' + (ConvertTo-HtmlEncoded ([string](Get-PropertyValue $r 'status'))) + '</td><td>' + ('{0:N0} ms' -f (Get-Numeric (Get-PropertyValue $r 'total_elapsed_time') 0)) + '</td><td>' + ('{0:N0} ms' -f (Get-Numeric (Get-PropertyValue $r 'cpu_time') 0)) + '</td><td>' + (Format-Number (Get-Numeric (Get-PropertyValue $r 'logical_reads') 0)) + '</td><td>' + (ConvertTo-HtmlEncoded ([string](Get-PropertyValue $r 'wait_type'))) + '</td><td>' + (Get-PropertyValue $r 'blocking_session_id') + '</td><td>' + (ConvertTo-HtmlEncoded $sqlSnip) + '</td></tr>')
        }
        [void]$sb.AppendLine('</tbody></table>')
    }
    [void]$sb.AppendLine('</div>')

    [void]$sb.AppendLine('<div class="card"><h2>How to read this report</h2>')
    [void]$sb.AppendLine('<p class="muted">Live + regressed queries and lead blockers are listed first, then recent Query Store regressions, then high-impact active queries. Baseline is the older window; recent is the last few hours (or the lab window you chose). Every fix is T-SQL to review and run yourself.</p>')
    [void]$sb.AppendLine('</div></div>')
    [void]$sb.AppendLine('<footer>Generated by Invoke-QueryStoreAnalyzer.ps1 &middot; read-only &middot; MIT</footer>')
    [void]$sb.AppendLine('<script>' + $js + '</script></body></html>')
    return $sb.ToString()
}

function Write-AnalyzerConsoleSummary {
    param([Parameter(Mandatory)]$Analysis, [string]$HtmlPath)

    Write-Host ''
    Write-Host '=================================================================' -ForegroundColor Cyan
    Write-Host ' QUERY STORE ANALYZER' -ForegroundColor White
    Write-Host (" {0}  |  {1}" -f $Analysis.SqlInstance, $Analysis.Database) -ForegroundColor White
    Write-Host '=================================================================' -ForegroundColor Cyan
    Write-Host (" Query Store : {0}" -f $Analysis.Health.Badge)
    Write-Host (" Live        : {0} request(s), {1} blocking chain(s)" -f @($Analysis.LiveRequests).Count, @($Analysis.BlockingChains).Count)
    Write-Host (" Culprits    : {0}" -f @($Analysis.Culprits).Count)
    Write-Host ''
    Write-Host ' START HERE' -ForegroundColor Yellow
    Write-Host ('  ' + $Analysis.StartHere)
    Write-Host ''

    $i = 1
    foreach ($c in @($Analysis.Culprits | Select-Object -First 8)) {
        $color = 'White'
        if ($c.Severity -eq 'High') { $color = 'Red' }
        elseif ($c.Severity -eq 'Medium') { $color = 'Yellow' }
        Write-Host (" {0}. [{1}] {2}" -f $i, $c.Category, $c.Title) -ForegroundColor $color
        $first = @($c.Diagnoses | Select-Object -First 1)
        if ($first) { Write-Host ('    Why: ' + $first.Explanation) -ForegroundColor DarkGray }
        $fix = $null
        foreach ($d in @($c.Diagnoses)) {
            $fix = @($d.Fixes | Select-Object -First 1)
            if ($fix) { break }
        }
        if ($fix) { Write-Host ('    Fix: ' + (($fix.Sql -split "`n")[0])) -ForegroundColor DarkCyan }
        $i++
    }

    if ($HtmlPath) {
        Write-Host ''
        Write-Host (" HTML report: {0}" -f $HtmlPath) -ForegroundColor Green
    }
    Write-Host '=================================================================' -ForegroundColor Cyan
}

function Get-StartHereText {
    param($Analysis)
    $chains = @($Analysis.BlockingChains)
    if ($chains.Count -gt 0) {
        $lead = $chains[0]
        return ("Session {0} is blocking {1} other session(s) ({2}, longest wait {3:N0} ms). Clear or inspect that lead blocker first, then review the culprit cards." -f $lead.LeadSessionId, $lead.VictimCount, ((@($lead.WaitTypes) -join ', ')), $lead.MaxBlockedMs)
    }
    $liveReg = @($Analysis.Culprits | Where-Object { $_.Category -eq 'Live + Regressed' } | Select-Object -First 1)
    if ($liveReg) {
        $why = ''
        $d = @($liveReg.Diagnoses | Select-Object -First 1)
        if ($d) { $why = ' ' + $d.Explanation }
        return ("Query {0} is running now and is worse than baseline.{1}" -f $liveReg.QueryId, $why)
    }
    $reg = @($Analysis.Culprits | Where-Object { $_.Category -eq 'Recent Regression' } | Select-Object -First 1)
    if ($reg) {
        $why = ''
        $d = @($reg.Diagnoses | Select-Object -First 1)
        if ($d) { $why = ' ' + $d.Explanation }
        return ("No blocking stood out. Start with query {0}, which regressed in the recent window.{1}" -f $reg.QueryId, $why)
    }
    $live = @($Analysis.Culprits | Where-Object { $_.Category -eq 'High-Impact Active' } | Select-Object -First 1)
    if ($live) {
        return 'No Query Store regression stood out. Start with the heaviest live query in the culprit list and the live activity table.'
    }
    if ($Analysis.Health.Status -ne 'Healthy') {
        return $Analysis.Health.Summary
    }
    return 'Nothing dramatic stood out in this window. Check the live activity table and widen -RecentHours if the complaint was earlier.'
}

# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

if ($FunctionsOnly) { return }

if ([string]::IsNullOrWhiteSpace($SqlInstance) -or [string]::IsNullOrWhiteSpace($Database)) {
    throw 'SqlInstance and Database are required unless -FunctionsOnly is specified.'
}
if ($RecentHours -le 0) { throw 'RecentHours must be greater than 0.' }
if ($BaselineDays -le 0) { throw 'BaselineDays must be greater than 0.' }
if ($Top -le 0) { $Top = 10 }

if ([string]::IsNullOrWhiteSpace($OutputPath)) {
    $stamp = Get-Date -Format 'yyyyMMdd_HHmmss'
    $safeDb = ($Database -replace '[^\w\-]', '_')
    $OutputPath = Join-Path (Get-Location) ("QueryStoreAnalyzer_{0}_{1}.html" -f $safeDb, $stamp)
}

$recentHoursSafe = [Math]::Max(0.01, $RecentHours)
$baselineDaysSafe = [Math]::Max(1, $BaselineDays)
$recentPredicate = "i.start_time >= DATEADD(MINUTE, -$([int][Math]::Ceiling($recentHoursSafe * 60)), SYSUTCDATETIME())"
$baselinePredicate = "i.start_time >= DATEADD(DAY, -$baselineDaysSafe, SYSUTCDATETIME()) AND i.end_time < DATEADD(MINUTE, -$([int][Math]::Ceiling($recentHoursSafe * 60)), SYSUTCDATETIME())"
$baselineHours = [Math]::Max(1.0, ($baselineDaysSafe * 24.0) - $recentHoursSafe)

Write-Host "[*] Connecting to $SqlInstance / $Database ..." -ForegroundColor Yellow
$conn = New-AnalyzerSqlConnection -Instance $SqlInstance -DatabaseName $Database -Credential $SqlCredential -TrustCert:$TrustServerCertificate

try {
    $verRows = Invoke-AnalyzerQuery -Connection $conn -Timeout $CommandTimeout -Sql @"
SELECT
    CAST(SERVERPROPERTY('ProductMajorVersion') AS int) AS ProductMajorVersion,
    CAST(SERVERPROPERTY('ProductVersion') AS nvarchar(128)) AS ProductVersion,
    CAST(SERVERPROPERTY('Edition') AS nvarchar(128)) AS Edition;
"@
    $productMajor = 13
    if ($verRows -and $verRows[0].ProductMajorVersion) { $productMajor = [int]$verRows[0].ProductMajorVersion }

    Write-Host '[*] Scanning live requests, waits, and blocking...' -ForegroundColor Yellow
    $liveRequests = @()
    $waitingTasks = @()
    try {
        $liveRequests = @(Invoke-AnalyzerQuery -Connection $conn -Timeout $CommandTimeout -Sql (Get-LiveActivitySql))
    } catch {
        Write-Warning ("Live request scan failed: {0}" -f $_.Exception.Message)
    }
    try {
        $waitingTasks = @(Invoke-AnalyzerQuery -Connection $conn -Timeout $CommandTimeout -Sql (Get-WaitingTasksSql))
    } catch {
        Write-Warning ("Waiting-task scan failed: {0}" -f $_.Exception.Message)
    }

    $blockingChains = @(Get-BlockingChains -LiveRequests $liveRequests -WaitingTasks $waitingTasks)
    $heavy = @(Get-LiveHeavyHitters -LiveRequests $liveRequests -TopN $Top)

    Write-Host '[*] Checking Query Store health...' -ForegroundColor Yellow
    $qsOptions = $null
    $qsReadable = $true
    try {
        $optRows = @(Invoke-AnalyzerQuery -Connection $conn -Timeout $CommandTimeout -Sql (Get-QueryStoreOptionsSql -ProductMajorVersion $productMajor))
        if ($optRows.Count -gt 0) { $qsOptions = $optRows[0] }
    } catch {
        $qsReadable = $false
        Write-Warning ("Query Store options could not be read: {0}" -f $_.Exception.Message)
    }

    $recentPlanRows = @()
    $baselinePlanRows = @()
    $recentWaitRows = @()
    $baselineWaitRows = @()
    $actualState = ''
    if ($qsOptions) { $actualState = [string]$qsOptions.actual_state_desc }

    if ($qsReadable -and $qsOptions -and $actualState -ne 'OFF') {
        Write-Host '[*] Reading Query Store runtime stats...' -ForegroundColor Yellow
        try {
            $recentPlanRows = @(Invoke-AnalyzerQuery -Connection $conn -Timeout $CommandTimeout -Sql (Get-QueryStoreWindowSql -WindowPredicate $recentPredicate))
            $baselinePlanRows = @(Invoke-AnalyzerQuery -Connection $conn -Timeout $CommandTimeout -Sql (Get-QueryStoreWindowSql -WindowPredicate $baselinePredicate))
        } catch {
            Write-Warning ("Query Store runtime stats could not be read: {0}" -f $_.Exception.Message)
        }

        if ($productMajor -ge 14) {
            try {
                $recentWaitRows = @(Invoke-AnalyzerQuery -Connection $conn -Timeout $CommandTimeout -Sql (Get-QueryStoreWaitSql -WindowPredicate $recentPredicate))
                $baselineWaitRows = @(Invoke-AnalyzerQuery -Connection $conn -Timeout $CommandTimeout -Sql (Get-QueryStoreWaitSql -WindowPredicate $baselinePredicate))
            } catch {
                Write-Warning 'Query Store wait stats are unavailable on this instance; wait-shift diagnosis will be skipped.'
            }
        }
    }

    $recentQueries = @(Merge-PlanStatsToQuery -PlanRows $recentPlanRows -WindowHours $recentHoursSafe)
    $baselineQueries = @(Merge-PlanStatsToQuery -PlanRows $baselinePlanRows -WindowHours $baselineHours)
    $baselineById = @{}
    foreach ($b in $baselineQueries) { $baselineById[$b.QueryId] = $b }
    $recentById = @{}
    foreach ($r in $recentQueries) { $recentById[$r.QueryId] = $r }
    $recentWaitsById = ConvertTo-WaitMapByQuery $recentWaitRows
    $baselineWaitsById = ConvertTo-WaitMapByQuery $baselineWaitRows

    $health = Get-QueryStoreHealthAssessment -Options $qsOptions -ProductMajorVersion $productMajor -BaselineQueryCount $baselineQueries.Count -RecentQueryCount $recentQueries.Count -DatabaseName $Database

    $queryIdsNeeded = New-Object System.Collections.Generic.List[int]
    $planIdsNeeded = New-Object System.Collections.Generic.List[int]

    $liveHashToQuery = @{}
    foreach ($rq in $recentQueries) {
        if ($rq.QueryHash) { $liveHashToQuery[$rq.QueryHash] = $rq.QueryId }
        if ($rq.QueryPlanHash) { $liveHashToQuery['plan:' + $rq.QueryPlanHash] = $rq.QueryId }
    }
    foreach ($bq in $baselineQueries) {
        if ($bq.QueryHash -and -not $liveHashToQuery.ContainsKey($bq.QueryHash)) { $liveHashToQuery[$bq.QueryHash] = $bq.QueryId }
    }

    $liveMatches = @{}
    foreach ($req in $liveRequests) {
        $qh = ConvertTo-HexHash (Get-PropertyValue $req 'query_hash')
        $ph = ConvertTo-HexHash (Get-PropertyValue $req 'query_plan_hash')
        $qid = $null
        if ($qh -and $liveHashToQuery.ContainsKey($qh)) { $qid = $liveHashToQuery[$qh] }
        elseif ($ph -and $liveHashToQuery.ContainsKey('plan:' + $ph)) { $qid = $liveHashToQuery['plan:' + $ph] }
        if ($qid) {
            if (-not $liveMatches.ContainsKey($qid)) { $liveMatches[$qid] = New-Object System.Collections.Generic.List[object] }
            $liveMatches[$qid].Add($req)
        }
    }

    $candidateIds = New-Object System.Collections.Generic.List[int]
    foreach ($rq in $recentQueries) {
        $base = $null
        if ($baselineById.ContainsKey($rq.QueryId)) { $base = $baselineById[$rq.QueryId] }
        $isLive = $liveMatches.ContainsKey($rq.QueryId)
        $isReg = Test-QueryIsRegressed -Recent $rq -Baseline $base
        if ($isReg -or $isLive) { $candidateIds.Add([int]$rq.QueryId) }
    }
    foreach ($h in $heavy) {
        $qh = ConvertTo-HexHash (Get-PropertyValue $h.Request 'query_hash')
        if ($qh -and $liveHashToQuery.ContainsKey($qh)) { $candidateIds.Add([int]$liveHashToQuery[$qh]) }
    }

    $rankedRecent = @($recentQueries | Sort-Object { $_.AvgDurationUs * $_.Executions } -Descending)
    foreach ($rq in $rankedRecent) {
        $base = $null
        if ($baselineById.ContainsKey($rq.QueryId)) { $base = $baselineById[$rq.QueryId] }
        if (Test-QueryIsRegressed -Recent $rq -Baseline $base) { $candidateIds.Add([int]$rq.QueryId) }
        if ($candidateIds.Count -ge ($Top * 4)) { break }
    }

    $uniqueCandidates = @($candidateIds | Select-Object -Unique)
    foreach ($qid in $uniqueCandidates) {
        $queryIdsNeeded.Add([int]$qid)
        $src = $null
        if ($recentById.ContainsKey($qid)) { $src = $recentById[$qid] }
        elseif ($baselineById.ContainsKey($qid)) { $src = $baselineById[$qid] }
        if ($src) {
            $planIdsNeeded.Add([int]$src.DominantPlanId)
            foreach ($p in @($src.Plans)) { $planIdsNeeded.Add([int]$p.PlanId) }
            if ($baselineById.ContainsKey($qid)) { $planIdsNeeded.Add([int]$baselineById[$qid].DominantPlanId) }
        }
    }

    $textById = @{}
    $planXmlById = @{}
    $planMetaById = @{}
    if ($queryIdsNeeded.Count -gt 0 -and $actualState -ne 'OFF') {
        $textSql = Get-QueryStoreTextSql -QueryIds (ConvertTo-PlainArray $queryIdsNeeded)
        if ($textSql) {
            try {
                foreach ($t in @(Invoke-AnalyzerQuery -Connection $conn -Timeout $CommandTimeout -Sql $textSql)) {
                    $textById[[int]$t.query_id] = $t
                }
            } catch {
                Write-Warning ("Query text lookup failed: {0}" -f $_.Exception.Message)
            }
        }
        $planSql = Get-QueryStorePlanSql -PlanIds (ConvertTo-PlainArray $planIdsNeeded)
        if ($planSql) {
            try {
                foreach ($p in @(Invoke-AnalyzerQuery -Connection $conn -Timeout $CommandTimeout -Sql $planSql)) {
                    $planXmlById[[int]$p.plan_id] = [string]$p.query_plan
                    $planMetaById[[int]$p.plan_id] = $p
                }
            } catch {
                Write-Warning ("Query plan lookup failed: {0}" -f $_.Exception.Message)
            }
        }
    }

    $culprits = New-Object System.Collections.Generic.List[object]

    foreach ($chain in $blockingChains) {
        $culprits.Add([pscustomobject]@{
            Title = ('Lead blocker SPID {0} ({1} victim(s))' -f $chain.LeadSessionId, $chain.VictimCount)
            Category = 'Lead Blocker'
            Severity = 'High'
            QueryId = $null
            ObjectName = $null
            SqlText = $chain.LeadSqlText
            Recent = $null
            Baseline = $null
            PlanFlags = $null
            WaitShiftSummary = (@($chain.WaitTypes) -join ', ')
            Diagnoses = @(
                [pscustomobject]@{
                    Type = 'LeadBlocker'
                    Severity = 'High'
                    Title = 'Lead blocker'
                    Explanation = ("Session {0} ({1}) is blocking {2} session(s). Wait types: {3}. Longest blocked wait: {4:N0} ms. Status: {5}. A sleeping lead blocker often means an open transaction that the application never committed." -f $chain.LeadSessionId, $chain.LeadLogin, $chain.VictimCount, ((@($chain.WaitTypes) -join ', ')), $chain.MaxBlockedMs, $chain.LeadStatus)
                    Fixes = @(
                        [pscustomobject]@{
                            Title = 'Inspect the lead blocker (read-only)'
                            Sql = @"
SELECT s.session_id, s.status, s.login_name, s.open_transaction_count, r.wait_type, r.blocking_session_id, t.text
FROM sys.dm_exec_sessions s
LEFT JOIN sys.dm_exec_requests r ON r.session_id = s.session_id
LEFT JOIN sys.dm_exec_connections c ON c.session_id = s.session_id
OUTER APPLY sys.dm_exec_sql_text(COALESCE(r.sql_handle, c.most_recent_sql_handle)) t
WHERE s.session_id = $($chain.LeadSessionId);
"@
                            Rollback = $null
                            Notes = 'KILL is a last resort and is not generated automatically. Confirm the session is safe to terminate.'
                        }
                    )
                }
            )
            PriorityBucket = 1
            ImpactScore = ($chain.VictimCount * 100000) + $chain.MaxBlockedMs
            IsLive = $true
            IsRegressed = $false
        })
    }

    foreach ($qid in $uniqueCandidates) {
        $recent = $null
        $base = $null
        if ($recentById.ContainsKey($qid)) { $recent = $recentById[$qid] }
        if ($baselineById.ContainsKey($qid)) { $base = $baselineById[$qid] }
        if ($null -eq $recent) { continue }

        $isLive = $liveMatches.ContainsKey($qid)
        $isReg = Test-QueryIsRegressed -Recent $recent -Baseline $base
        if (-not $isLive -and -not $isReg) { continue }

        $planId = [int]$recent.DominantPlanId
        $planXml = $null
        if ($planXmlById.ContainsKey($planId)) { $planXml = $planXmlById[$planId] }
        $flags = Get-PlanXmlRedFlags -PlanXml $planXml -DatabaseName $Database
        if ($planMetaById.ContainsKey($planId)) {
            $meta = $planMetaById[$planId]
            $recent.ForceFailureCount = Get-Numeric $meta.force_failure_count 0
            $recent.LastForceFailureReason = [string]$meta.last_force_failure_reason_desc
        }

        $rWaits = $null; $bWaits = $null
        if ($recentWaitsById.ContainsKey($qid)) { $rWaits = $recentWaitsById[$qid] }
        if ($baselineWaitsById.ContainsKey($qid)) { $bWaits = $baselineWaitsById[$qid] }

        $diags = @(Compare-QueryWindowStats -Recent $recent -Baseline $base -RecentPlans @($recent.Plans) -BaselinePlans $(if ($base) { @($base.Plans) } else { @() }) -RecentWaits $rWaits -BaselineWaits $bWaits -PlanFlags $flags -DatabaseName $Database -IsLive:$isLive)

        $sqlText = $null
        $objectName = $null
        if ($textById.ContainsKey($qid)) {
            $sqlText = [string]$textById[$qid].query_sql_text
            $schema = [string]$textById[$qid].schema_name
            $obj = [string]$textById[$qid].object_name
            if ($obj) {
                if ($schema) { $objectName = $schema + '.' + $obj } else { $objectName = $obj }
            }
        }
        if (-not $sqlText -and $isLive) {
            $sqlText = [string](Get-PropertyValue $liveMatches[$qid][0] 'sql_text' '')
        }

        $bucket = Get-CulpritPriorityBucket -IsLive:$isLive -IsRegressed:$isReg
        $category = 'High-Impact Active'
        if ($isLive -and $isReg) { $category = 'Live + Regressed' }
        elseif ($isReg) { $category = 'Recent Regression' }

        $sev = 'Medium'
        if (@($diags | Where-Object { $_.Severity -eq 'High' }).Count -gt 0) { $sev = 'High' }
        elseif (@($diags | Where-Object { $_.Severity -eq 'Low' }).Count -eq @($diags).Count -and @($diags).Count -gt 0) { $sev = 'Low' }

        $waitSummary = 'n/a'
        $rd = Get-DominantWaitCategory $rWaits
        $bd = Get-DominantWaitCategory $bWaits
        if ($rd -or $bd) { $waitSummary = "$bd -> $rd" }

        $impact = ($recent.AvgDurationUs * [Math]::Max(1, $recent.Executions)) / 1000.0
        $title = "Query $qid"
        if ($objectName) { $title = "$objectName (query $qid)" }

        $culprits.Add([pscustomobject]@{
            Title = $title
            Category = $category
            Severity = $sev
            QueryId = $qid
            ObjectName = $objectName
            SqlText = $sqlText
            Recent = $recent
            Baseline = $base
            PlanFlags = $flags
            WaitShiftSummary = $waitSummary
            Diagnoses = $diags
            PriorityBucket = $bucket
            ImpactScore = $impact
            IsLive = $isLive
            IsRegressed = $isReg
        })
    }

    # Live heavy hitters that did not match Query Store
    foreach ($h in $heavy) {
        $req = $h.Request
        $qh = ConvertTo-HexHash (Get-PropertyValue $req 'query_hash')
        $matched = $false
        if ($qh -and $liveHashToQuery.ContainsKey($qh)) {
            $qid = $liveHashToQuery[$qh]
            if (@($culprits | Where-Object { $_.QueryId -eq $qid }).Count -gt 0) { $matched = $true }
        }
        if ($matched) { continue }
        $sid = Get-PropertyValue $req 'session_id'
        $planXml = ConvertTo-PlainText (Get-PropertyValue $req 'query_plan')
        $flags = Get-PlanXmlRedFlags -PlanXml $planXml -DatabaseName $Database
        $diags = @(
            [pscustomobject]@{
                Type = 'HighImpactActive'
                Severity = 'Medium'
                Title = 'High-impact active query'
                Explanation = ("SPID {0} has been running for {1:N0} ms, CPU {2:N0} ms, logical reads {3:N0}, wait {4}." -f $sid, $h.ElapsedMs, $h.CpuMs, $h.LogicalReads, (Get-PropertyValue $req 'wait_type'))
                Fixes = @()
            }
        )
        if ($flags.Parsed) {
            $extra = Compare-QueryWindowStats -Recent ([pscustomobject]@{ QueryId = 0; DominantPlanId = 0; Executions = 1; AvgDurationUs = ($h.ElapsedMs * 1000); MinDurationUs = 0; MaxDurationUs = ($h.ElapsedMs * 1000); StdevDurationUs = 0; AvgCpuUs = ($h.CpuMs * 1000); AvgLogicalReads = $h.LogicalReads; AvgRowcount = 0; AbortedCount = 0; ExceptionCount = 0; ExecutionsPerHour = 0; ForceFailureCount = 0; LastForceFailureReason = ''; QueryHash = $qh }) -PlanFlags $flags -IsLive
            $diags += @($extra | Where-Object { $_.Type -eq 'PlanXmlRedFlags' })
        }
        $culprits.Add([pscustomobject]@{
            Title = ('Active SPID {0}' -f $sid)
            Category = 'High-Impact Active'
            Severity = 'Medium'
            QueryId = $null
            ObjectName = $null
            SqlText = [string](Get-PropertyValue $req 'sql_text' '')
            Recent = $null
            Baseline = $null
            PlanFlags = $flags
            WaitShiftSummary = [string](Get-PropertyValue $req 'wait_type' '')
            Diagnoses = $diags
            PriorityBucket = 4
            ImpactScore = $h.Score
            IsLive = $true
            IsRegressed = $false
        })
    }

    $ordered = @($culprits | Sort-Object @{ Expression = { Get-CulpritSeverityScore $_ }; Descending = $true })
    $ordered = @($ordered | Select-Object -First $Top)

    $analysis = [pscustomobject]@{
        SqlInstance     = $SqlInstance
        Database        = $Database
        RecentHours     = $RecentHours
        BaselineDays    = $BaselineDays
        GeneratedAt     = (Get-Date).ToString('dd MMMM yyyy, HH:mm')
        ProductVersion  = $(if ($verRows) { $verRows[0].ProductVersion } else { $null })
        Health          = $health
        LiveRequests    = $liveRequests
        BlockingChains  = $blockingChains
        Culprits        = $ordered
        StartHere       = ''
    }
    $analysis.StartHere = Get-StartHereText -Analysis $analysis

    $html = New-QueryStoreAnalyzerHtml -Analysis $analysis
    $outDir = Split-Path -Parent $OutputPath
    if ($outDir -and -not (Test-Path $outDir)) { New-Item -ItemType Directory -Path $outDir | Out-Null }
    $utf8 = New-Object System.Text.UTF8Encoding $false
    [System.IO.File]::WriteAllText($OutputPath, $html, $utf8)

    if ($JsonPath) {
        $jsonDir = Split-Path -Parent $JsonPath
        if ($jsonDir -and -not (Test-Path $jsonDir)) { New-Item -ItemType Directory -Path $jsonDir | Out-Null }
        $analysis | ConvertTo-Json -Depth 8 | Out-File -FilePath $JsonPath -Encoding UTF8
    }

    Write-AnalyzerConsoleSummary -Analysis $analysis -HtmlPath $OutputPath
}
finally {
    if ($conn) { $conn.Close(); $conn.Dispose() }
}
