#Requires -Version 5.1
<#
.SYNOPSIS
    Optional lab demo that creates a real Query Store regression on a test database.

.DESCRIPTION
    Tailored for StackOverflow2013, but works on any test database. The script:

      1. Verifies (and optionally enables) Query Store.
      2. Creates a small skewed demo table and procedure.
      3. Runs a fast baseline (selective parameter).
      4. Waits so the baseline can fall outside a short recent window.
      5. Runs the slow parameter-sniffed shape and leaves one query active.

    Then run Invoke-QueryStoreAnalyzer.ps1 with the -RecentHours value printed
    at the end. This demo writes to the target database. Do not run it on production.

.PARAMETER SqlInstance
    Target instance, e.g. sql1.

.PARAMETER Database
    Test database. Default: StackOverflow2013.

.PARAMETER SqlCredential
    Optional SQL authentication credential. Omit for Windows authentication.

.PARAMETER TrustServerCertificate
    Trust a self-signed server certificate.

.PARAMETER EnableQueryStore
    If Query Store is OFF, turn it on (READ_WRITE, 1-minute intervals).

.PARAMETER Cleanup
    Drop the demo procedure and table, then exit.

.PARAMETER SkipWait
    Skip the baseline wait. Use only if you will analyse with a wider recent window.

.EXAMPLE
    .\Invoke-QueryStoreLabDemo.ps1 -SqlInstance sql1 -Database StackOverflow2013 -TrustServerCertificate -EnableQueryStore
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$SqlInstance,
    [string]$Database = 'StackOverflow2013',
    [pscredential]$SqlCredential,
    [switch]$TrustServerCertificate,
    [switch]$EnableQueryStore,
    [switch]$Cleanup,
    [switch]$SkipWait
)

$ErrorActionPreference = 'Stop'

function Get-DemoSqlClientNamespace {
    foreach ($ns in @('Microsoft.Data.SqlClient', 'System.Data.SqlClient')) {
        try {
            Add-Type -AssemblyName $ns -ErrorAction Stop
            return $ns
        } catch { }
        try {
            $asm = [System.Reflection.Assembly]::LoadWithPartialName($ns)
            if ($asm) { return $ns }
        } catch { }
    }
    Add-Type -AssemblyName System.Data -ErrorAction Stop
    return 'System.Data.SqlClient'
}

function New-DemoConnection {
    $ns = Get-DemoSqlClientNamespace
    $builder = New-Object ($ns + '.SqlConnectionStringBuilder')
    $builder['Data Source'] = $SqlInstance
    $builder['Initial Catalog'] = $Database
    $builder['Application Name'] = 'QueryStoreAnalyzerDemo'
    try { $builder['TrustServerCertificate'] = [bool]$TrustServerCertificate } catch { }
    if ($SqlCredential) {
        $builder['Integrated Security'] = $false
        $builder['User ID'] = $SqlCredential.UserName
        $builder['Password'] = $SqlCredential.GetNetworkCredential().Password
    } else {
        $builder['Integrated Security'] = $true
    }
    $conn = New-Object ($ns + '.SqlConnection') ($builder.ConnectionString)
    $conn.Open()
    return $conn
}

function Invoke-DemoSql {
    param($Connection, [string]$Sql, [int]$Timeout = 120)
    $cmd = $Connection.CreateCommand()
    $cmd.CommandText = $Sql
    $cmd.CommandTimeout = $Timeout
    return $cmd.ExecuteNonQuery()
}

function Invoke-DemoScalar {
    param($Connection, [string]$Sql)
    $cmd = $Connection.CreateCommand()
    $cmd.CommandText = $Sql
    $cmd.CommandTimeout = 60
    return $cmd.ExecuteScalar()
}

function Invoke-DemoTable {
    param($Connection, [string]$Sql)
    $cmd = $Connection.CreateCommand()
    $cmd.CommandText = $Sql
    $ns = Get-DemoSqlClientNamespace
    $adapter = New-Object ($ns + '.SqlDataAdapter') $cmd
    $table = New-Object System.Data.DataTable
    [void]$adapter.Fill($table)
    return $table
}

Write-Host "Connecting to $SqlInstance / $Database ..." -ForegroundColor Yellow
$conn = New-DemoConnection

try {
    $dbName = Invoke-DemoScalar $conn "SELECT DB_NAME();"
    Write-Host "Connected to database $dbName" -ForegroundColor Green

    if ($Cleanup) {
        Write-Host 'Dropping demo objects...' -ForegroundColor Yellow
        [void](Invoke-DemoSql $conn @"
IF OBJECT_ID(N'dbo.usp_QsAnalyzerSniffDemo', N'P') IS NOT NULL DROP PROCEDURE dbo.usp_QsAnalyzerSniffDemo;
IF OBJECT_ID(N'dbo.QsAnalyzerSniffDemo', N'U') IS NOT NULL DROP TABLE dbo.QsAnalyzerSniffDemo;
"@)
        Write-Host 'Cleanup complete.' -ForegroundColor Green
        return
    }

    $qs = Invoke-DemoTable $conn "SELECT actual_state_desc, desired_state_desc, interval_length_minutes FROM sys.database_query_store_options;"
    $state = [string]$qs.Rows[0]['actual_state_desc']
    Write-Host "Query Store state: $state" -ForegroundColor Cyan

    if ($state -eq 'OFF') {
        if (-not $EnableQueryStore) {
            throw "Query Store is OFF on $Database. Re-run with -EnableQueryStore, or enable it yourself before the demo."
        }
        Write-Host 'Enabling Query Store (READ_WRITE, 1-minute intervals)...' -ForegroundColor Yellow
        $dbBracket = '[' + ($Database -replace ']', ']]') + ']'
        [void](Invoke-DemoSql $conn @"
ALTER DATABASE $dbBracket SET QUERY_STORE = ON;
ALTER DATABASE $dbBracket SET QUERY_STORE
(
    OPERATION_MODE = READ_WRITE,
    QUERY_CAPTURE_MODE = ALL,
    INTERVAL_LENGTH_MINUTES = 1,
    MAX_STORAGE_SIZE_MB = 1024
);
"@)
        $state = [string](Invoke-DemoScalar $conn "SELECT actual_state_desc FROM sys.database_query_store_options;")
        Write-Host "Query Store state is now $state" -ForegroundColor Green
    } elseif ($state -eq 'READ_ONLY') {
        throw "Query Store is READ_ONLY on $Database. Raise MAX_STORAGE_SIZE_MB and set OPERATION_MODE = READ_WRITE before running the demo."
    }

    Write-Host 'Creating skewed demo table and procedure...' -ForegroundColor Yellow
    [void](Invoke-DemoSql $conn @"
IF OBJECT_ID(N'dbo.usp_QsAnalyzerSniffDemo', N'P') IS NOT NULL DROP PROCEDURE dbo.usp_QsAnalyzerSniffDemo;
IF OBJECT_ID(N'dbo.QsAnalyzerSniffDemo', N'U') IS NOT NULL DROP TABLE dbo.QsAnalyzerSniffDemo;

CREATE TABLE dbo.QsAnalyzerSniffDemo
(
    Id int IDENTITY(1,1) NOT NULL PRIMARY KEY,
    Bucket int NOT NULL,
    Payload char(200) NOT NULL
);

-- Bucket 1 is rare (fast seek). Bucket 2 is almost the whole table (slow scan after sniffing).
INSERT INTO dbo.QsAnalyzerSniffDemo (Bucket, Payload)
SELECT TOP (200)
    1,
    REPLICATE('A', 200)
FROM sys.all_objects a CROSS JOIN sys.all_objects b;

INSERT INTO dbo.QsAnalyzerSniffDemo (Bucket, Payload)
SELECT TOP (80000)
    2,
    REPLICATE('B', 200)
FROM sys.all_objects a CROSS JOIN sys.all_objects b;

CREATE INDEX IX_QsAnalyzerSniffDemo_Bucket ON dbo.QsAnalyzerSniffDemo (Bucket) INCLUDE (Payload);
UPDATE STATISTICS dbo.QsAnalyzerSniffDemo WITH FULLSCAN;
"@)

    [void](Invoke-DemoSql $conn @"
CREATE PROCEDURE dbo.usp_QsAnalyzerSniffDemo
    @Bucket int
AS
BEGIN
    SET NOCOUNT ON;
    SELECT Id, Bucket, Payload
    FROM dbo.QsAnalyzerSniffDemo
    WHERE Bucket = @Bucket;
END
"@)

    Write-Host 'Flushing Query Store and capturing a FAST baseline (Bucket = 1)...' -ForegroundColor Yellow
    [void](Invoke-DemoSql $conn 'EXEC sys.sp_query_store_flush_db;')

    # Compile / sniff the fast selective value first.
    1..40 | ForEach-Object {
        [void](Invoke-DemoSql $conn 'EXEC dbo.usp_QsAnalyzerSniffDemo @Bucket = 1;')
    }
    [void](Invoke-DemoSql $conn 'EXEC sys.sp_query_store_flush_db;')
    Write-Host 'Fast baseline executions completed.' -ForegroundColor Green

    $waitSeconds = 75
    if (-not $SkipWait) {
        Write-Host "Waiting $waitSeconds seconds so the baseline can fall outside a short recent window..." -ForegroundColor Yellow
        Start-Sleep -Seconds $waitSeconds
    }

    Write-Host 'Triggering the SLOW sniffed shape (Bucket = 2) and leaving one query running...' -ForegroundColor Yellow
    1..25 | ForEach-Object {
        [void](Invoke-DemoSql $conn 'EXEC dbo.usp_QsAnalyzerSniffDemo @Bucket = 2;')
    }

    # Leave a longer-running scan so the live section of the analyzer has something to see.
    $slowSql = @"
SET NOCOUNT ON;
DECLARE @i int = 0;
WHILE @i < 40
BEGIN
    EXEC dbo.usp_QsAnalyzerSniffDemo @Bucket = 2;
    SET @i += 1;
END
"@
    # Use a second connection so this session can keep working.
    $conn2 = New-DemoConnection
    $cmd2 = $conn2.CreateCommand()
    $cmd2.CommandText = $slowSql
    $cmd2.CommandTimeout = 0
    $asyncResult = $cmd2.BeginExecuteNonQuery()

    Start-Sleep -Seconds 2
    [void](Invoke-DemoSql $conn 'EXEC sys.sp_query_store_flush_db;')

    $analyzer = Join-Path $PSScriptRoot '..\Invoke-QueryStoreAnalyzer.ps1'
    if (-not (Test-Path $analyzer)) { $analyzer = Join-Path $PSScriptRoot '../Invoke-QueryStoreAnalyzer.ps1' }

    Write-Host ''
    Write-Host 'Demo workload is ready. Open a second PowerShell window and run the analyzer now:' -ForegroundColor Cyan
    Write-Host ''
    Write-Host ("  .\Invoke-QueryStoreAnalyzer.ps1 -SqlInstance {0} -Database {1} -RecentHours 0.02 -BaselineDays 1 -TrustServerCertificate -OutputPath .\qs-demo.html" -f $SqlInstance, $Database) -ForegroundColor White
    Write-Host ''
    Write-Host 'Expected diagnosis: parameter sniffing / high runtime variance on dbo.usp_QsAnalyzerSniffDemo,' -ForegroundColor DarkGray
    Write-Host 'plus a live heavy hitter while this window keeps the slow loop running.' -ForegroundColor DarkGray
    Write-Host 'This window will keep the slow loop alive for about 90 seconds...' -ForegroundColor DarkGray
    Write-Host ''
    Write-Host 'When finished:' -ForegroundColor DarkGray
    Write-Host ("  .\demo\Invoke-QueryStoreLabDemo.ps1 -SqlInstance {0} -Database {1} -Cleanup" -f $SqlInstance, $Database) -ForegroundColor DarkGray

    $deadline = (Get-Date).AddSeconds(90)
    while (-not $asyncResult.IsCompleted -and (Get-Date) -lt $deadline) {
        Start-Sleep -Seconds 2
    }
    if (-not $asyncResult.IsCompleted) {
        try { $cmd2.Cancel() } catch { }
    }
    try { $null = $cmd2.EndExecuteNonQuery($asyncResult) } catch { }
    $conn2.Close()
    $conn2.Dispose()
}
finally {
    if ($conn) { $conn.Close(); $conn.Dispose() }
}
