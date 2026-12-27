#Requires -Version 5.1
# Pester v5 unit tests for shrinkDbObjects.ps1 pure helpers.
# These tests never connect to SQL Server.

BeforeAll {
    $script:ShrinkScript = Join-Path (Split-Path -Parent $PSScriptRoot) 'shrinkDbObjects.ps1'
    if (-not (Test-Path -LiteralPath $script:ShrinkScript)) {
        throw "Could not find shrinkDbObjects.ps1 at $script:ShrinkScript"
    }
    . $script:ShrinkScript -FunctionsOnly -TargetFileGroup 'DATA_FG2'

    function script:New-TestColumn {
        param(
            [string]$TypeName,
            [string]$BaseTypeName = $TypeName,
            [int]$MaxLength = 4,
            [int]$Precision = 0,
            [int]$Scale = 0,
            [int]$ColumnId = 1,
            [string]$ColumnName = 'Col1',
            [bool]$IsComputed = $false,
            [bool]$IsUserDefined = $false,
            [bool]$IsAssemblyType = $false,
            [bool]$IsSparse = $false,
            [bool]$IsColumnSet = $false,
            [bool]$IsNullable = $true
        )
        [pscustomobject]@{
            TypeName       = $TypeName
            BaseTypeName   = $BaseTypeName
            MaxLength      = $MaxLength
            Precision      = $Precision
            Scale          = $Scale
            ColumnId       = $ColumnId
            ColumnName     = $ColumnName
            IsComputed     = $IsComputed
            IsUserDefined  = $IsUserDefined
            IsAssemblyType = $IsAssemblyType
            IsSparse       = $IsSparse
            IsColumnSet    = $IsColumnSet
            IsNullable     = $IsNullable
        }
    }

    function script:New-IndexMeta {
        param(
            [int]$FillFactor = 0,
            [bool]$IsPadded = $false,
            [bool]$IsUnique = $false,
            [bool]$IgnoreDupKey = $false,
            [bool]$AllowRowLocks = $true,
            [bool]$AllowPageLocks = $true,
            [bool]$NoRecompute = $false
        )
        [pscustomobject]@{
            FillFactor     = $FillFactor
            IsPadded       = $IsPadded
            IsUnique       = $IsUnique
            IgnoreDupKey   = $IgnoreDupKey
            AllowRowLocks  = $AllowRowLocks
            AllowPageLocks = $AllowPageLocks
            NoRecompute    = $NoRecompute
        }
    }
}

Describe 'Quote-Name' {
    It 'brackets a normal identifier' {
        Quote-Name 'Orders' | Should -Be '[Orders]'
    }

    It 'escapes a closing bracket by doubling it' {
        Quote-Name 'Odd]Name' | Should -Be '[Odd]]Name]'
    }

    It 'preserves spaces inside the brackets' {
        Quote-Name 'Order Details' | Should -Be '[Order Details]'
    }
}

Describe 'Get-SqlTypeSpec' {
    It 'expands bare nvarchar using max_length bytes' {
        $col = New-TestColumn -TypeName 'nvarchar' -MaxLength 100
        Get-SqlTypeSpec $col | Should -Be 'nvarchar(50)'
    }

    It 'expands bare varchar using max_length' {
        $col = New-TestColumn -TypeName 'varchar' -MaxLength 25
        Get-SqlTypeSpec $col | Should -Be 'varchar(25)'
    }

    It 'emits decimal(p,s)' {
        $col = New-TestColumn -TypeName 'decimal' -Precision 12 -Scale 4 -MaxLength 9
        Get-SqlTypeSpec $col | Should -Be 'decimal(12,4)'
    }

    It 'emits datetime2(n) from scale' {
        $col = New-TestColumn -TypeName 'datetime2' -Scale 3 -MaxLength 7
        Get-SqlTypeSpec $col | Should -Be 'datetime2(3)'
    }

    It 'emits varbinary(max) when max_length is -1' {
        $col = New-TestColumn -TypeName 'varbinary' -MaxLength -1
        Get-SqlTypeSpec $col | Should -Be 'varbinary(max)'
    }

    It 'emits nvarchar(max) when max_length is -1' {
        $col = New-TestColumn -TypeName 'nvarchar' -MaxLength -1
        Get-SqlTypeSpec $col | Should -Be 'nvarchar(max)'
    }

    It 'uses the base type of an alias column' {
        $col = New-TestColumn -TypeName 'sysname' -BaseTypeName 'nvarchar' -MaxLength 256
        Get-SqlTypeSpec $col | Should -Be 'nvarchar(128)'
    }
}

Describe 'Get-BoundaryLiteral' {
    It 'returns an unambiguous datetimeoffset literal' {
        Get-BoundaryLiteral 'datetimeoffset' | Should -Be "'20000101 00:00:00 +00:00'"
    }

    It 'returns 0 for numeric types' {
        Get-BoundaryLiteral 'int' | Should -Be '0'
        Get-BoundaryLiteral 'decimal' | Should -Be '0'
        Get-BoundaryLiteral 'bigint' | Should -Be '0'
    }

    It 'returns a date literal for date/datetime types' {
        Get-BoundaryLiteral 'date' | Should -Be "'20000101'"
        Get-BoundaryLiteral 'datetime2' | Should -Be "'20000101'"
        Get-BoundaryLiteral 'datetime' | Should -Be "'20000101'"
    }

    It 'returns empty-string literals for character types' {
        Get-BoundaryLiteral 'varchar' | Should -Be "''"
        Get-BoundaryLiteral 'nvarchar' | Should -Be "N''"
    }

    It 'returns the nil uniqueidentifier literal' {
        Get-BoundaryLiteral 'uniqueidentifier' | Should -Be "'00000000-0000-0000-0000-000000000000'"
    }

    It 'returns a time literal' {
        Get-BoundaryLiteral 'time' | Should -Be "'00:00:00'"
    }

    It 'returns $null for unsupported types' {
        Get-BoundaryLiteral 'xml' | Should -BeNullOrEmpty
    }
}

Describe 'Get-IndexKeyBytes' {
    It 'returns fixed widths for integer and uniqueidentifier keys' {
        Get-IndexKeyBytes (New-TestColumn -TypeName 'int' -MaxLength 4) | Should -Be 4
        Get-IndexKeyBytes (New-TestColumn -TypeName 'bigint' -MaxLength 8) | Should -Be 8
        Get-IndexKeyBytes (New-TestColumn -TypeName 'uniqueidentifier' -MaxLength 16) | Should -Be 16
    }

    It 'returns variable widths from max_length' {
        Get-IndexKeyBytes (New-TestColumn -TypeName 'varchar' -MaxLength 40) | Should -Be 40
        Get-IndexKeyBytes (New-TestColumn -TypeName 'nvarchar' -MaxLength 80) | Should -Be 80
    }

    It 'returns decimal storage widths by precision' {
        Get-IndexKeyBytes (New-TestColumn -TypeName 'decimal' -Precision 9 -MaxLength 5) | Should -Be 5
        Get-IndexKeyBytes (New-TestColumn -TypeName 'decimal' -Precision 19 -MaxLength 9) | Should -Be 9
        Get-IndexKeyBytes (New-TestColumn -TypeName 'decimal' -Precision 28 -MaxLength 13) | Should -Be 13
        Get-IndexKeyBytes (New-TestColumn -TypeName 'decimal' -Precision 38 -MaxLength 17) | Should -Be 17
    }

    It 'returns time and datetime2 widths by scale' {
        Get-IndexKeyBytes (New-TestColumn -TypeName 'time' -Scale 0) | Should -Be 3
        Get-IndexKeyBytes (New-TestColumn -TypeName 'time' -Scale 3) | Should -Be 4
        Get-IndexKeyBytes (New-TestColumn -TypeName 'time' -Scale 7) | Should -Be 5
        Get-IndexKeyBytes (New-TestColumn -TypeName 'datetime2' -Scale 2) | Should -Be 6
        Get-IndexKeyBytes (New-TestColumn -TypeName 'datetime2' -Scale 4) | Should -Be 7
        Get-IndexKeyBytes (New-TestColumn -TypeName 'datetime2' -Scale 7) | Should -Be 8
    }

    It 'treats the 900-byte clustered key limit as the legal boundary' {
        $atLimit = New-TestColumn -TypeName 'nvarchar' -MaxLength 900 -ColumnName 'AtLimit'
        $over    = New-TestColumn -TypeName 'nvarchar' -MaxLength 902 -ColumnName 'Over'
        Get-IndexKeyBytes $atLimit | Should -Be 900
        Get-IndexKeyBytes $over | Should -Be 902
        Test-ClusteredKeyLegal $atLimit | Should -BeTrue
        Test-ClusteredKeyLegal $over | Should -BeFalse
    }

    It 'returns 901 for max types so they fail the key-length check' {
        Get-IndexKeyBytes (New-TestColumn -TypeName 'varchar' -MaxLength -1) | Should -Be 901
    }
}

Describe 'Add-PreservedIndexOptions and WITH clauses' {
    BeforeEach {
        $Online = $false
        $MaxDop = 0
        $LowPriorityAbortAfterMinutes = 0
        $LowPriorityAbortAfterWait = 'SELF'
        $script:Online = $false
        $script:MaxDop = 0
        $script:LowPriorityAbortAfterMinutes = 0
        $script:LowPriorityAbortAfterWait = 'SELF'
    }

    It 'preserves FILLFACTOR, PAD_INDEX, IGNORE_DUP_KEY, lock, and stats options' {
        $opts = [System.Collections.Generic.List[string]]::new()
        $meta = New-IndexMeta -FillFactor 80 -IsPadded $true -IsUnique $true -IgnoreDupKey $true `
            -AllowRowLocks $false -AllowPageLocks $false -NoRecompute $true
        Add-PreservedIndexOptions -Opts $opts -IndexMeta $meta
        $opts | Should -Contain 'FILLFACTOR = 80'
        $opts | Should -Contain 'PAD_INDEX = ON'
        $opts | Should -Contain 'IGNORE_DUP_KEY = ON'
        $opts | Should -Contain 'ALLOW_ROW_LOCKS = OFF'
        $opts | Should -Contain 'ALLOW_PAGE_LOCKS = OFF'
        $opts | Should -Contain 'STATISTICS_NORECOMPUTE = ON'
    }

    It 'emits ONLINE = ON when -Online is set' {
        $Online = $true
        $script:Online = $true
        $sql = Get-WithOptions -DropExisting -Compression 'PAGE'
        $sql | Should -Match 'ONLINE = ON'
        $sql | Should -Match 'DROP_EXISTING = ON'
        $sql | Should -Match 'SORT_IN_TEMPDB = ON'
        $sql | Should -Match 'DATA_COMPRESSION = PAGE'
    }

    It 'emits WAIT_AT_LOW_PRIORITY when requested' {
        $Online = $true
        $script:Online = $true
        $LowPriorityAbortAfterMinutes = 5
        $script:LowPriorityAbortAfterMinutes = 5
        $LowPriorityAbortAfterWait = 'SELF'
        $script:LowPriorityAbortAfterWait = 'SELF'
        $sql = Get-WithOptions -DropExisting -Compression 'NONE'
        $sql | Should -Match 'WAIT_AT_LOW_PRIORITY \(MAX_DURATION = 5 MINUTES, ABORT_AFTER_WAIT = SELF\)'
    }

    It 'honours -SuppressOnline even when -Online is set' {
        $Online = $true
        $script:Online = $true
        $sql = Get-WithOptions -DropExisting -Compression 'NONE' -SuppressOnline
        $sql | Should -Not -Match 'ONLINE'
    }

    It 'preserves fill factor on DROP_EXISTING rebuilds' {
        $meta = New-IndexMeta -FillFactor 90 -IsPadded $true
        $sql = Get-WithOptions -DropExisting -Compression 'NONE' -IndexMeta $meta
        $sql | Should -Match 'FILLFACTOR = 90'
        $sql | Should -Match 'PAD_INDEX = ON'
    }

    It 'omits SORT_IN_TEMPDB for columnstore and preserves archive compression' {
        $sql = Get-ColumnstoreWithOptions -CurrentCompression 'COLUMNSTORE_ARCHIVE'
        $sql | Should -Match 'DROP_EXISTING = ON'
        $sql | Should -Not -Match 'SORT_IN_TEMPDB'
        $sql | Should -Match 'DATA_COMPRESSION = COLUMNSTORE_ARCHIVE'
    }

    It 'does not emit rowstore DATA_COMPRESSION for ordinary columnstore' {
        $sql = Get-ColumnstoreWithOptions -CurrentCompression 'COLUMNSTORE'
        $sql | Should -Not -Match 'DATA_COMPRESSION'
        $sql | Should -Not -Match 'SORT_IN_TEMPDB'
    }
}

Describe 'Get-PartitionSetupSql' {
    It 'returns DROP and CREATE in distinct batches' {
        $batches = @(Get-PartitionSetupSql -PartitionFunction 'ZZ_MoveFG_pf_1' -PartitionScheme 'ZZ_MoveFG_ps_1' -TypeSpec 'int' -Literal '0')
        $batches.Count | Should -Be 4

        $dropScheme = $batches[0]
        $dropFunc   = $batches[1]
        $createFunc = $batches[2]
        $createScheme = $batches[3]

        $dropScheme | Should -Match 'DROP PARTITION SCHEME'
        $dropScheme | Should -Not -Match 'CREATE PARTITION'
        $dropFunc | Should -Match 'DROP PARTITION FUNCTION'
        $dropFunc | Should -Not -Match 'CREATE PARTITION'
        $createFunc | Should -Match 'CREATE PARTITION FUNCTION'
        $createFunc | Should -Not -Match 'DROP PARTITION'
        $createScheme | Should -Match 'CREATE PARTITION SCHEME'
        $createScheme | Should -Match '\[DATA_FG2\]'
        $createScheme | Should -Not -Match 'DROP PARTITION'
    }

    It 'guards DROP PARTITION SCHEME when an index is still bound to the temp scheme' {
        $batches = @(Get-PartitionSetupSql -PartitionFunction 'ZZ_MoveFG_pf_9' -PartitionScheme 'ZZ_MoveFG_ps_9' -TypeSpec 'datetimeoffset(7)' -Literal "'20000101 00:00:00 +00:00'")
        $batches[0] | Should -Match 'sys.partition_schemes'
        $batches[0] | Should -Match 'RAISERROR'
        $batches[2] | Should -Match "VALUES \('20000101 00:00:00 \+00:00'\)"
    }
}

Describe 'Get-PartitionTeardownSql' {
    It 'drops the scheme and function in separate batches' {
        $batches = @(Get-PartitionTeardownSql -PartitionFunction 'ZZ_MoveFG_pf_1' -PartitionScheme 'ZZ_MoveFG_ps_1')
        $batches.Count | Should -Be 2
        $batches[0] | Should -Match 'DROP PARTITION SCHEME'
        $batches[0] | Should -Not -Match 'DROP PARTITION FUNCTION'
        $batches[1] | Should -Match 'DROP PARTITION FUNCTION'
        $batches[1] | Should -Not -Match 'DROP PARTITION SCHEME'
    }
}

Describe 'Test-AliasOrClrType and Test-PartitionLegal' {
    It 'treats sysname and declared/base mismatches as aliases' {
        Test-AliasOrClrType (New-TestColumn -TypeName 'sysname' -BaseTypeName 'nvarchar' -MaxLength 256) | Should -BeTrue
        Test-AliasOrClrType (New-TestColumn -TypeName 'MyInt' -BaseTypeName 'int' -IsUserDefined $true) | Should -BeTrue
        Test-AliasOrClrType (New-TestColumn -TypeName 'int' -BaseTypeName 'int') | Should -BeFalse
    }

    It 'rejects CLR / assembly types' {
        Test-AliasOrClrType (New-TestColumn -TypeName 'geography' -BaseTypeName 'geography' -IsAssemblyType $true) | Should -BeTrue
    }

    It 'accepts a legal int partitioning column' {
        Test-PartitionLegal (New-TestColumn -TypeName 'int' -MaxLength 4) | Should -BeTrue
    }

    It 'rejects computed, alias, LOB, and max columns as partition keys' {
        Test-PartitionLegal (New-TestColumn -TypeName 'int' -IsComputed $true) | Should -BeFalse
        Test-PartitionLegal (New-TestColumn -TypeName 'sysname' -BaseTypeName 'nvarchar' -MaxLength 256) | Should -BeFalse
        Test-PartitionLegal (New-TestColumn -TypeName 'xml' -MaxLength -1) | Should -BeFalse
        Test-PartitionLegal (New-TestColumn -TypeName 'nvarchar' -MaxLength -1) | Should -BeFalse
    }
}

Describe 'Select-HeapKeyColumn' {
    BeforeEach {
        $colsByObject = @{}
        $script:colsByObject = @{}
    }

    It 'prefers the narrowest fixed-width legal column' {
        $list = [System.Collections.Generic.List[object]]::new()
        $list.Add((New-TestColumn -TypeName 'varchar' -MaxLength 20 -ColumnId 1 -ColumnName 'Code'))
        $list.Add((New-TestColumn -TypeName 'bigint' -MaxLength 8 -ColumnId 2 -ColumnName 'BigId'))
        $list.Add((New-TestColumn -TypeName 'int' -MaxLength 4 -ColumnId 3 -ColumnName 'Id'))
        $colsByObject[42] = $list
        $script:colsByObject[42] = $list

        $picked = Select-HeapKeyColumn -ObjectId 42
        $picked.ColumnName | Should -Be 'Id'
    }

    It 'falls back to a variable-width column that still fits 900 bytes' {
        $list = [System.Collections.Generic.List[object]]::new()
        $list.Add((New-TestColumn -TypeName 'nvarchar' -MaxLength 100 -ColumnId 1 -ColumnName 'Name'))
        $list.Add((New-TestColumn -TypeName 'xml' -MaxLength -1 -ColumnId 2 -ColumnName 'Doc'))
        $colsByObject[7] = $list
        $script:colsByObject[7] = $list

        $picked = Select-HeapKeyColumn -ObjectId 7
        $picked.ColumnName | Should -Be 'Name'
    }

    It 'requires a partition-legal column when -RequirePartitionLegal is set' {
        $list = [System.Collections.Generic.List[object]]::new()
        $list.Add((New-TestColumn -TypeName 'sysname' -BaseTypeName 'nvarchar' -MaxLength 256 -ColumnId 1 -ColumnName 'AliasCol' -IsUserDefined $false))
        $colsByObject[8] = $list
        $script:colsByObject[8] = $list

        Select-HeapKeyColumn -ObjectId 8 -RequirePartitionLegal | Should -BeNullOrEmpty
        (Select-HeapKeyColumn -ObjectId 8).ColumnName | Should -Be 'AliasCol'
    }

    It 'returns $null when the object has no columns' {
        Select-HeapKeyColumn -ObjectId 999 | Should -BeNullOrEmpty
    }
}

Describe 'Test-OnlineIndexSupported' {
    It 'allows Enterprise, Azure SQL DB, and Managed Instance' {
        Test-OnlineIndexSupported -EngineEdition 3 | Should -BeTrue
        Test-OnlineIndexSupported -EngineEdition 5 | Should -BeTrue
        Test-OnlineIndexSupported -EngineEdition 8 | Should -BeTrue
    }

    It 'rejects Standard, Express, and Edge' {
        Test-OnlineIndexSupported -EngineEdition 2 | Should -BeFalse
        Test-OnlineIndexSupported -EngineEdition 4 | Should -BeFalse
        Test-OnlineIndexSupported -EngineEdition 9 | Should -BeFalse
    }
}

Describe 'Test-AvailabilityGroupDatabase' {
    It 'treats a null group_database_id as a standalone database' {
        Test-AvailabilityGroupDatabase -GroupDatabaseId $null | Should -BeFalse
    }

    It 'treats DBNull as a standalone database' {
        Test-AvailabilityGroupDatabase -GroupDatabaseId ([DBNull]::Value) | Should -BeFalse
    }

    It 'treats an empty GUID as not in an AG' {
        Test-AvailabilityGroupDatabase -GroupDatabaseId ([guid]::Empty) | Should -BeFalse
        Test-AvailabilityGroupDatabase -GroupDatabaseId '00000000-0000-0000-0000-000000000000' | Should -BeFalse
    }

    It 'treats a real group_database_id as AG membership' {
        Test-AvailabilityGroupDatabase -GroupDatabaseId 'aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee' | Should -BeTrue
    }
}

Describe 'Test-CommentOnlyBatch' {
    It 'detects separator and header comment batches' {
        Test-CommentOnlyBatch -Sql '-- ===== dbo.Orders =====  (heap=False, lob=False, cci=False, compression=NONE)' | Should -BeTrue
        Test-CommentOnlyBatch -Sql '-- ===== Ensure target filegroup [DATA_FG2] exists =====' | Should -BeTrue
        Test-CommentOnlyBatch -Sql "  -- comment with leading space" | Should -BeTrue
    }

    It 'does not treat real DDL as comment-only' {
        Test-CommentOnlyBatch -Sql 'CREATE UNIQUE CLUSTERED INDEX [PK_Orders] ON [dbo].[Orders] ([Id] ASC) ON [DATA_FG2];' | Should -BeFalse
        Test-CommentOnlyBatch -Sql 'ALTER DATABASE [Sales] ADD FILEGROUP [DATA_FG2];' | Should -BeFalse
    }
}
