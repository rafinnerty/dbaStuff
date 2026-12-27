#Requires -Version 5.1
#Requires -Modules @{ ModuleName = 'Pester'; ModuleVersion = '5.0.0' }

BeforeAll {
    $script:AnalyzerPath = Join-Path $PSScriptRoot '..\Invoke-QueryStoreAnalyzer.ps1'
    if (-not (Test-Path $script:AnalyzerPath)) {
        $script:AnalyzerPath = Join-Path $PSScriptRoot '../Invoke-QueryStoreAnalyzer.ps1'
    }
    . $script:AnalyzerPath -FunctionsOnly

    function New-WindowStats {
        param(
            [int]$QueryId = 42,
            [int]$PlanId = 7,
            [double]$Executions = 100,
            [double]$ExecutionsPerHour = 50,
            [double]$AvgDurationUs = 10000,
            [double]$MinDurationUs = 8000,
            [double]$MaxDurationUs = 15000,
            [double]$StdevDurationUs = 1000,
            [double]$AvgCpuUs = 8000,
            [double]$AvgLogicalReads = 200,
            [double]$AvgRowcount = 10,
            [double]$AbortedCount = 0,
            [double]$ExceptionCount = 0,
            [double]$ForceFailureCount = 0,
            [string]$LastForceFailureReason = '',
            [string]$QueryHash = '0xABC'
        )
        [pscustomobject]@{
            QueryId                 = $QueryId
            PlanId                  = $PlanId
            DominantPlanId          = $PlanId
            QueryHash               = $QueryHash
            QueryPlanHash           = '0xDEF'
            ObjectId                = 0
            Executions              = $Executions
            ExecutionsPerHour       = $ExecutionsPerHour
            AbortedCount            = $AbortedCount
            ExceptionCount          = $ExceptionCount
            AvgDurationUs           = $AvgDurationUs
            MinDurationUs           = $MinDurationUs
            MaxDurationUs           = $MaxDurationUs
            StdevDurationUs         = $StdevDurationUs
            AvgCpuUs                = $AvgCpuUs
            AvgLogicalReads         = $AvgLogicalReads
            AvgRowcount             = $AvgRowcount
            ForceFailureCount       = $ForceFailureCount
            LastForceFailureReason  = $LastForceFailureReason
            Plans                   = @(
                [pscustomobject]@{
                    PlanId         = $PlanId
                    Executions     = $Executions
                    AvgDurationUs  = $AvgDurationUs
                }
            )
        }
    }

    $script:SamplePlanXml = @'
<?xml version="1.0" encoding="utf-8"?>
<ShowPlanXML xmlns="http://schemas.microsoft.com/sqlserver/2004/07/showplan" Version="1.539" Build="16.0.1000.6">
  <BatchSequence>
    <Batch>
      <Statements>
        <StmtSimple StatementText="SELECT * FROM dbo.Posts WHERE OwnerUserId = @id" StatementType="SELECT">
          <QueryPlan>
            <MissingIndexes>
              <MissingIndexGroup Impact="87.5">
                <MissingIndex Database="[StackOverflow2013]" Schema="[dbo]" Table="[Posts]">
                  <ColumnGroup Usage="EQUALITY">
                    <Column Name="[OwnerUserId]" ColumnId="5" />
                  </ColumnGroup>
                  <ColumnGroup Usage="INCLUDE">
                    <Column Name="[Title]" ColumnId="10" />
                  </ColumnGroup>
                </MissingIndex>
              </MissingIndexGroup>
            </MissingIndexes>
            <Warnings>
              <PlanAffectingConvert ConvertIssue="Seek Plan" Expression="CONVERT_IMPLICIT(int,[dbo].[Posts].[ViewCount],0)" />
              <SpillToTempDb SpillLevel="1" />
              <ColumnsWithNoStatistics>
                <ColumnReference Database="[StackOverflow2013]" Schema="[dbo]" Table="[Posts]" Column="OwnerUserId" />
              </ColumnsWithNoStatistics>
            </Warnings>
            <RelOp NodeId="0" PhysicalOp="Clustered Index Scan" LogicalOp="Clustered Index Scan" EstimateRows="100">
              <OutputList />
              <IndexScan Ordered="false">
                <Object Database="[StackOverflow2013]" Schema="[dbo]" Table="[Posts]" Index="[PK_Posts_Id]" />
              </IndexScan>
            </RelOp>
            <RelOp NodeId="1" PhysicalOp="Key Lookup" LogicalOp="Key Lookup" EstimateRows="10">
              <OutputList />
              <IndexScan Lookup="true" Ordered="true">
                <Object Database="[StackOverflow2013]" Schema="[dbo]" Table="[Posts]" Index="[PK_Posts_Id]" />
              </IndexScan>
            </RelOp>
          </QueryPlan>
        </StmtSimple>
      </Statements>
    </Batch>
  </BatchSequence>
</ShowPlanXML>
'@
}

Describe 'HTML encoding' {
    It 'escapes markup so query text cannot break the report' {
        $encoded = ConvertTo-HtmlEncoded '<script>alert("x")</script> & more'
        $encoded | Should -Not -Match '<script>'
        $encoded | Should -Match '&lt;script&gt;'
        $encoded | Should -Match '&amp;'
    }
}

Describe 'Query Store health handling' {
    It 'explains OFF in plain English and still offers an enable script' {
        $opts = [pscustomobject]@{
            actual_state_desc = 'OFF'
            desired_state_desc = 'OFF'
            readonly_reason = 0
            current_storage_size_mb = 0
            max_storage_size_mb = 100
            query_capture_mode_desc = 'AUTO'
        }
        $health = Get-QueryStoreHealthAssessment -Options $opts -DatabaseName 'StackOverflow2013'
        $health.Status | Should -Be 'OFF'
        $health.CanCompareHistory | Should -BeFalse
        $health.Summary | Should -Match 'OFF'
        $health.Summary | Should -Match 'live activity'
        ($health.Fixes | Select-Object -First 1).Sql | Should -Match 'QUERY_STORE = ON'
        ($health.Fixes | Select-Object -First 1).Rollback | Should -Match 'QUERY_STORE = OFF'
    }

    It 'explains READ_ONLY when max storage is reached' {
        $opts = [pscustomobject]@{
            actual_state_desc = 'READ_ONLY'
            desired_state_desc = 'READ_WRITE'
            readonly_reason = 2
            current_storage_size_mb = 1024
            max_storage_size_mb = 1024
            query_capture_mode_desc = 'AUTO'
        }
        $health = Get-QueryStoreHealthAssessment -Options $opts -BaselineQueryCount 12 -RecentQueryCount 4 -DatabaseName 'Sales'
        $health.Status | Should -Be 'READ_ONLY'
        $health.CanCompareHistory | Should -BeTrue
        $health.Summary | Should -Match 'READ_ONLY'
        ($health.Fixes | Select-Object -First 1).Sql | Should -Match 'READ_WRITE'
        ($health.Fixes | Select-Object -First 1).Sql | Should -Match 'MAX_STORAGE_SIZE_MB'
    }

    It 'reports missing baseline history without failing' {
        $opts = [pscustomobject]@{
            actual_state_desc = 'READ_WRITE'
            desired_state_desc = 'READ_WRITE'
            readonly_reason = 0
            current_storage_size_mb = 12
            max_storage_size_mb = 1024
            query_capture_mode_desc = 'AUTO'
        }
        $health = Get-QueryStoreHealthAssessment -Options $opts -BaselineQueryCount 0 -RecentQueryCount 3 -DatabaseName 'Sales'
        $health.Status | Should -Be 'NoBaseline'
        $health.CanCompareHistory | Should -BeFalse
        $health.Summary | Should -Match 'no baseline history'
    }
}

Describe 'Plan XML parsing' {
    It 'extracts missing indexes, conversions, spills, lookups, scans, and tables' {
        $flags = Get-PlanXmlRedFlags -PlanXml $script:SamplePlanXml -DatabaseName 'StackOverflow2013'
        $flags.Parsed | Should -BeTrue
        @($flags.MissingIndexes).Count | Should -BeGreaterThan 0
        $flags.MissingIndexes[0].Table | Should -Be 'Posts'
        $flags.MissingIndexes[0].CreateSql | Should -Match 'CREATE INDEX'
        $flags.MissingIndexes[0].CreateSql | Should -Match 'OwnerUserId'
        $flags.MissingIndexes[0].CreateSql | Should -Match 'INCLUDE'
        @($flags.ImplicitConversions).Count | Should -BeGreaterThan 0
        @($flags.Spills).Count | Should -BeGreaterThan 0
        @($flags.Lookups).Count | Should -BeGreaterThan 0
        @($flags.Scans).Count | Should -BeGreaterThan 0
        @($flags.Tables) | Should -Contain 'dbo.Posts'
        @($flags.Warnings | Where-Object { $_ -match 'statistics' }).Count | Should -BeGreaterThan 0
    }

    It 'returns an unparsed result for empty or invalid XML' {
        $empty = Get-PlanXmlRedFlags -PlanXml ''
        $empty.Parsed | Should -BeFalse
        $bad = Get-PlanXmlRedFlags -PlanXml '<not-a-plan'
        $bad.Parsed | Should -BeFalse
        $bad.ParseError | Should -Not -BeNullOrEmpty
    }
}

Describe 'Diagnosis classification' {
    It 'detects a plan regression and emits force/unforce T-SQL' {
        $recent = New-WindowStats -PlanId 22 -AvgDurationUs 800000 -Executions 40 -ExecutionsPerHour 20
        $recent.Plans = @(
            [pscustomobject]@{ PlanId = 22; Executions = 40; AvgDurationUs = 800000 }
        )
        $baseline = New-WindowStats -PlanId 7 -AvgDurationUs 20000 -Executions 400 -ExecutionsPerHour 20
        $baseline.Plans = @(
            [pscustomobject]@{ PlanId = 7; Executions = 400; AvgDurationUs = 20000 }
        )
        $diags = @(Compare-QueryWindowStats -Recent $recent -Baseline $baseline -RecentPlans $recent.Plans -BaselinePlans $baseline.Plans)
        $plan = @($diags | Where-Object { $_.Type -eq 'PlanRegression' })
        $plan.Count | Should -Be 1
        $plan[0].Explanation | Should -Match 'plan_id 22'
        $plan[0].Explanation | Should -Match 'plan_id 7'
        $plan[0].Fixes[0].Sql | Should -Match 'sp_query_store_force_plan @query_id = 42, @plan_id = 7'
        $plan[0].Fixes[0].Rollback | Should -Match 'sp_query_store_unforce_plan @query_id = 42, @plan_id = 7'
    }

    It 'detects parameter sniffing from max/min variance on the same plan' {
        $recent = New-WindowStats -PlanId 7 -AvgDurationUs 250000 -MinDurationUs 5000 -MaxDurationUs 2000000 -StdevDurationUs 400000 -Executions 30
        $baseline = New-WindowStats -PlanId 7 -AvgDurationUs 20000 -MinDurationUs 8000 -MaxDurationUs 30000 -StdevDurationUs 2000 -Executions 300
        $diags = @(Compare-QueryWindowStats -Recent $recent -Baseline $baseline -RecentPlans $recent.Plans -BaselinePlans $baseline.Plans)
        $sniff = @($diags | Where-Object { $_.Type -eq 'ParameterSniffing' })
        $sniff.Count | Should -Be 1
        $sniff[0].Explanation | Should -Match 'parameter sniffing'
        ($sniff[0].Fixes.Sql -join ' ') | Should -Match 'OPTIMIZE FOR UNKNOWN'
        ($sniff[0].Fixes.Sql -join ' ') | Should -Match 'RECOMPILE'
    }

    It 'distinguishes a frequency spike from slower executions' {
        $recent = New-WindowStats -AvgDurationUs 12000 -Executions 900 -ExecutionsPerHour 450
        $baseline = New-WindowStats -AvgDurationUs 11000 -Executions 200 -ExecutionsPerHour 30
        $diags = @(Compare-QueryWindowStats -Recent $recent -Baseline $baseline -RecentPlans $recent.Plans -BaselinePlans $baseline.Plans)
        $freq = @($diags | Where-Object { $_.Type -eq 'FrequencySpike' })
        $freq.Count | Should -Be 1
        $freq[0].Title | Should -Match 'frequency spike'
        $freq[0].Explanation | Should -Match 'not meaningfully slower'
        $freq[0].Explanation | Should -Match 'more often'
    }

    It 'flags data growth or stale statistics when reads climb on the same plan' {
        $recent = New-WindowStats -AvgDurationUs 180000 -AvgLogicalReads 80000 -AvgRowcount 4000 -MinDurationUs 150000 -MaxDurationUs 200000 -StdevDurationUs 10000
        $baseline = New-WindowStats -AvgDurationUs 40000 -AvgLogicalReads 10000 -AvgRowcount 500 -MinDurationUs 30000 -MaxDurationUs 50000 -StdevDurationUs 2000
        $flags = [pscustomobject]@{
            Parsed = $true
            MissingIndexes = @()
            ImplicitConversions = @()
            Spills = @()
            Lookups = @()
            Scans = @()
            Warnings = @('Plan warning: columns with no statistics.')
            Tables = @('dbo.Posts')
        }
        $diags = @(Compare-QueryWindowStats -Recent $recent -Baseline $baseline -RecentPlans $recent.Plans -BaselinePlans $baseline.Plans -PlanFlags $flags)
        $growth = @($diags | Where-Object { $_.Type -eq 'DataGrowthOrStaleStats' })
        $growth.Count | Should -Be 1
        $growth[0].Explanation | Should -Match 'same plan|plan_id 7 is unchanged'
        $growth[0].Fixes[0].Sql | Should -Match 'UPDATE STATISTICS \[dbo\]\.\[Posts\]'
    }

    It 'detects a wait-profile shift toward Buffer IO' {
        $recent = New-WindowStats -AvgDurationUs 90000
        $baseline = New-WindowStats -AvgDurationUs 20000
        $recentWaits = @{ 'Buffer IO' = 8000; 'CPU' = 500 }
        $baselineWaits = @{ 'CPU' = 4000; 'Buffer IO' = 200 }
        $diags = @(Compare-QueryWindowStats -Recent $recent -Baseline $baseline -RecentPlans $recent.Plans -BaselinePlans $baseline.Plans -RecentWaits $recentWaits -BaselineWaits $baselineWaits)
        $wait = @($diags | Where-Object { $_.Type -eq 'WaitShift' })
        $wait.Count | Should -Be 1
        $wait[0].Explanation | Should -Match 'Buffer IO'
    }

    It 'flags aborted and exception executions' {
        $recent = New-WindowStats -AbortedCount 6 -ExceptionCount 2 -Executions 40
        $baseline = New-WindowStats -AbortedCount 0 -ExceptionCount 0 -Executions 400
        $diags = @(Compare-QueryWindowStats -Recent $recent -Baseline $baseline -RecentPlans $recent.Plans -BaselinePlans $baseline.Plans)
        $abort = @($diags | Where-Object { $_.Type -eq 'AbortedExecutions' })
        $abort.Count | Should -Be 1
        $abort[0].Explanation | Should -Match 'aborted'
        $abort[0].Explanation | Should -Match 'exception'
    }

    It 'flags forced-plan failures' {
        $recent = New-WindowStats -ForceFailureCount 4 -LastForceFailureReason 'NO_PLAN'
        $baseline = New-WindowStats
        $diags = @(Compare-QueryWindowStats -Recent $recent -Baseline $baseline -RecentPlans $recent.Plans -BaselinePlans $baseline.Plans)
        $force = @($diags | Where-Object { $_.Type -eq 'ForcePlanFailure' })
        $force.Count | Should -Be 1
        $force[0].Fixes[0].Sql | Should -Match 'sp_query_store_unforce_plan'
    }
}

Describe 'Blocking and live ranking' {
    It 'identifies the lead blocker, victim count, and wait types' {
        $live = @(
            [pscustomobject]@{ session_id = 51; blocking_session_id = 0; wait_type = $null; wait_time = 0; sql_text = 'UPDATE dbo.Posts SET Score = 1'; login_name = 'app'; status = 'sleeping' }
            [pscustomobject]@{ session_id = 72; blocking_session_id = 51; wait_type = 'LCK_M_S'; wait_time = 18000; sql_text = 'SELECT * FROM dbo.Posts'; login_name = 'app'; status = 'suspended' }
            [pscustomobject]@{ session_id = 73; blocking_session_id = 51; wait_type = 'LCK_M_S'; wait_time = 9000; sql_text = 'SELECT Id FROM dbo.Posts'; login_name = 'app'; status = 'suspended' }
        )
        $waits = @(
            [pscustomobject]@{ session_id = 72; blocking_session_id = 51; wait_type = 'LCK_M_S'; wait_duration_ms = 18000 }
        )
        $chains = @(Get-BlockingChains -LiveRequests $live -WaitingTasks $waits)
        $chains.Count | Should -Be 1
        $chains[0].LeadSessionId | Should -Be 51
        $chains[0].VictimCount | Should -Be 2
        $chains[0].WaitTypes | Should -Contain 'LCK_M_S'
        $chains[0].MaxBlockedMs | Should -Be 18000
        $chains[0].LeadSqlText | Should -Match 'UPDATE'
    }

    It 'ranks live heavy hitters by elapsed time, CPU, reads, and waits' {
        $live = @(
            [pscustomobject]@{ session_id = 60; total_elapsed_time = 100; cpu_time = 50; logical_reads = 10; wait_time = 0; grant_wait_ms = 0 }
            [pscustomobject]@{ session_id = 61; total_elapsed_time = 20000; cpu_time = 15000; logical_reads = 900000; wait_time = 4000; grant_wait_ms = 2500 }
        )
        $ranked = @(Get-LiveHeavyHitters -LiveRequests $live -TopN 2)
        $ranked[0].Request.session_id | Should -Be 61
    }
}

Describe 'HTML report generation' {
    It 'writes a self-contained report with escaped SQL, copy buttons, and a start-here banner' {
        $recent = New-WindowStats -AvgDurationUs 800000 -PlanId 22
        $baseline = New-WindowStats -AvgDurationUs 20000 -PlanId 7
        $analysis = [pscustomobject]@{
            SqlInstance    = 'sql1'
            Database       = 'StackOverflow2013'
            RecentHours    = 2
            BaselineDays   = 7
            GeneratedAt    = '27 December 2026, 10:00'
            Health         = [pscustomobject]@{
                Status = 'Healthy'; Badge = 'READ_WRITE'; Severity = 'OK'
                Summary = 'Query Store is READ_WRITE.'
                Fixes = @()
            }
            LiveRequests   = @(
                [pscustomobject]@{
                    session_id = 80; login_name = 'app'; status = 'running'
                    total_elapsed_time = 12000; cpu_time = 8000; logical_reads = 50000
                    wait_type = 'PAGEIOLATCH_SH'; blocking_session_id = 0
                    sql_text = 'SELECT * FROM dbo.Posts WHERE Title LIKE ''%<script>alert(1)</script>%'''
                }
            )
            BlockingChains = @()
            Culprits       = @(
                [pscustomobject]@{
                    Title = 'dbo.usp_Slow <script>'
                    Category = 'Recent Regression'
                    Severity = 'High'
                    QueryId = 42
                    ObjectName = 'dbo.usp_Slow'
                    SqlText = 'SELECT * FROM dbo.Posts WHERE Title = ''<b>x</b>'''
                    Recent = $recent
                    Baseline = $baseline
                    PlanFlags = (Get-PlanXmlRedFlags -PlanXml $script:SamplePlanXml)
                    WaitShiftSummary = 'CPU -> Buffer IO'
                    Diagnoses = @(
                        [pscustomobject]@{
                            Type = 'PlanRegression'
                            Severity = 'High'
                            Title = 'Plan regression / plan flip'
                            Explanation = 'Recent plan is slower than baseline.'
                            Fixes = @(
                                [pscustomobject]@{
                                    Title = 'Force the faster baseline plan (review first)'
                                    Sql = 'EXEC sys.sp_query_store_force_plan @query_id = 42, @plan_id = 7;'
                                    Rollback = 'EXEC sys.sp_query_store_unforce_plan @query_id = 42, @plan_id = 7;'
                                    Notes = 'Review first.'
                                }
                            )
                        }
                    )
                }
            )
            StartHere = 'Start with query 42.'
        }

        $html = New-QueryStoreAnalyzerHtml -Analysis $analysis
        $html | Should -Match '<!DOCTYPE html>'
        $html | Should -Match 'What''s going on'
        $html | Should -Match 'Start here'
        $html | Should -Match 'Copy T-SQL'
        $html | Should -Match 'sp_query_store_force_plan'
        $html | Should -Match 'sp_query_store_unforce_plan'
        $html | Should -Not -Match 'cdn\.'
        $html | Should -Not -Match 'https://'
        $html | Should -Match '&lt;script&gt;'
        $html | Should -Not -Match '<script>alert'
        $html | Should -Match 'Live activity and blocking'
        $html | Should -Match 'CREATE INDEX'
    }
}

Describe 'Script syntax' {
    It 'parses with zero PowerShell syntax errors' {
        $root = Join-Path $PSScriptRoot '..'
        $files = @(Get-ChildItem -Path $root -Filter '*.ps1' -Recurse -File)
        $files.Count | Should -BeGreaterThan 0
        foreach ($file in $files) {
            $tokens = $null
            $errors = $null
            [void][System.Management.Automation.Language.Parser]::ParseFile($file.FullName, [ref]$tokens, [ref]$errors)
            $errors | Should -BeNullOrEmpty -Because "$($file.FullName) must parse cleanly"
        }
    }

    It 'keeps every .ps1 file ASCII-only so Windows PowerShell 5.1 can parse without a BOM' {
        $root = Join-Path $PSScriptRoot '..'
        $files = @(Get-ChildItem -Path $root -Filter '*.ps1' -Recurse -File)
        $files.Count | Should -BeGreaterThan 0
        foreach ($file in $files) {
            $bytes = [System.IO.File]::ReadAllBytes($file.FullName)
            $nonAscii = New-Object System.Collections.Generic.List[int]
            for ($i = 0; $i -lt $bytes.Length; $i++) {
                if ($bytes[$i] -gt 127) { [void]$nonAscii.Add($i) }
            }
            $nonAscii.Count | Should -Be 0 -Because "$($file.Name) must contain only ASCII bytes (<= 127); first bad offset(s): $($nonAscii -join ',')"
        }
    }
}
