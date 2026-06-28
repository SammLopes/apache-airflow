USE master;
GO

DECLARE @bak NVARCHAR(500) = N'/var/opt/mssql/backup/AdventureWorks2025.bak';
DECLARE @LogicalData NVARCHAR(200);
DECLARE @LogicalLog  NVARCHAR(200);
DECLARE @sql NVARCHAR(MAX);

DECLARE @FileList TABLE (
    LogicalName NVARCHAR(128),
    PhysicalName NVARCHAR(260),
    Type CHAR(1),
    FileGroupName NVARCHAR(128) NULL,
    Size NUMERIC(20,0),
    MaxSize NUMERIC(20,0),
    FileId BIGINT,
    CreateLSN NUMERIC(25,0),
    DropLSN NUMERIC(25,0) NULL,
    UniqueId UNIQUEIDENTIFIER,
    ReadOnlyLSN NUMERIC(25,0) NULL,
    ReadWriteLSN NUMERIC(25,0) NULL,
    BackupSizeInBytes BIGINT,
    SourceBlockSize INT,
    FileGroupId INT,
    LogGroupGUID UNIQUEIDENTIFIER NULL,
    DifferentialBaseLSN NUMERIC(25,0) NULL,
    DifferentialBaseGUID UNIQUEIDENTIFIER NULL,
    IsReadOnly BIT,
    IsPresent BIT,
    TDEThumbprint VARBINARY(32) NULL,
    SnapshotURL NVARCHAR(360) NULL
);

INSERT INTO @FileList
EXEC ('RESTORE FILELISTONLY FROM DISK = ''' + @bak + '''');

SELECT @LogicalData = LogicalName FROM @FileList WHERE Type = 'D';
SELECT @LogicalLog  = LogicalName FROM @FileList WHERE Type = 'L';

PRINT 'LogicalData: ' + ISNULL(@LogicalData, 'NULL');
PRINT 'LogicalLog:  ' + ISNULL(@LogicalLog,  'NULL');

SET @sql = N'
RESTORE DATABASE AdventureWorks2025
FROM DISK = ''' + @bak + '''
WITH 
    MOVE ''' + @LogicalData + ''' TO ''/var/opt/mssql/data/AdventureWorks2025.mdf'',
    MOVE ''' + @LogicalLog  + ''' TO ''/var/opt/mssql/data/AdventureWorks2025_log.ldf'',
    REPLACE, RECOVERY, STATS = 10;';

PRINT @sql;
EXEC sp_executesql @sql;
GO

SELECT name, state_desc, create_date 
FROM sys.databases 
WHERE name = 'AdventureWorks2025';
GO
