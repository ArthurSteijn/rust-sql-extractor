-- Seed script for GitHub Actions MSSQL integration test container.
IF DB_ID('TestDb') IS NULL
BEGIN
    CREATE DATABASE TestDb;
END
GO

ALTER DATABASE TestDb SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 2 DAYS, AUTO_CLEANUP = ON);
GO

USE TestDb;
GO

IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'SalesLT')
    EXEC('CREATE SCHEMA SalesLT');
GO

IF OBJECT_ID('SalesLT.Address', 'U') IS NULL
BEGIN
    CREATE TABLE SalesLT.Address (
        AddressID INT IDENTITY(1,1) PRIMARY KEY,
        AddressLine1 NVARCHAR(120) NOT NULL,
        City NVARCHAR(60) NOT NULL,
        ModifiedDate DATETIME2(7) NOT NULL DEFAULT SYSUTCDATETIME()
    );
    INSERT INTO SalesLT.Address (AddressLine1, City) VALUES
        ('100 Main St', 'Seattle'),
        ('200 Pine Ave', 'Portland');
END
GO

IF OBJECT_ID('SalesLT.Customer', 'U') IS NULL
BEGIN
    CREATE TABLE SalesLT.Customer (
        CustomerID INT IDENTITY(1,1) PRIMARY KEY,
        FirstName NVARCHAR(50) NOT NULL,
        LastName NVARCHAR(50) NOT NULL,
        CreditLimit DECIMAL(18, 4) NULL,
        RowHashBinary VARBINARY(32) NULL,
        ModifiedDate DATETIME2(7) NOT NULL DEFAULT SYSUTCDATETIME()
    );
    INSERT INTO SalesLT.Customer (FirstName, LastName, CreditLimit, RowHashBinary) VALUES
        ('Ada', 'Lovelace', 12500.5000, 0xDEADBEEF),
        ('Grace', 'Hopper', 99999.1234, 0xCAFEBABE);
END
GO

IF OBJECT_ID('SalesLT.SalesOrderHeader', 'U') IS NULL
BEGIN
    CREATE TABLE SalesLT.SalesOrderHeader (
        SalesOrderID INT IDENTITY(1,1) PRIMARY KEY,
        CustomerID INT NOT NULL REFERENCES SalesLT.Customer(CustomerID),
        OrderDate DATETIME2(7) NOT NULL DEFAULT SYSUTCDATETIME(),
        TotalDue DECIMAL(18, 4) NOT NULL
    );
    INSERT INTO SalesLT.SalesOrderHeader (CustomerID, TotalDue) VALUES
        (1, 250.7500),
        (2, 1024.0000);
END
GO

IF OBJECT_ID('SalesLT.SalesOrderHeaderEnlarged', 'U') IS NULL
BEGIN
    CREATE TABLE SalesLT.SalesOrderHeaderEnlarged (
        SalesOrderID INT IDENTITY(1,1) PRIMARY KEY,
        CustomerID INT NOT NULL,
        OrderDate DATETIME2(7) NOT NULL DEFAULT SYSUTCDATETIME(),
        TotalDue DECIMAL(18, 4) NOT NULL
    );
    ALTER TABLE SalesLT.SalesOrderHeaderEnlarged ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = ON);
    INSERT INTO SalesLT.SalesOrderHeaderEnlarged (CustomerID, TotalDue) VALUES
        (1, 500.0000),
        (2, 750.2500);
END
GO

IF OBJECT_ID('SalesLT.ProductDescription', 'U') IS NULL
BEGIN
    CREATE TABLE SalesLT.ProductDescription (
        ProductDescriptionID INT IDENTITY(1,1) PRIMARY KEY,
        Description NVARCHAR(400) NOT NULL
    );
    INSERT INTO SalesLT.ProductDescription (Description) VALUES ('Sample Product');
END
GO

-- Enable CDC on TestDb and SalesLT.SalesOrderHeaderEnlarged if SQL Server Agent is running.
BEGIN TRY
    IF EXISTS (SELECT 1 FROM sys.databases WHERE name = 'TestDb' AND is_cdc_enabled = 0)
        EXEC sys.sp_cdc_enable_db;

    IF NOT EXISTS (
        SELECT 1 FROM cdc.change_tables ct
        JOIN sys.tables t ON ct.source_object_id = t.object_id
        WHERE t.name = 'SalesOrderHeaderEnlarged'
    )
        EXEC sys.sp_cdc_enable_table
            @source_schema = N'SalesLT',
            @source_name = N'SalesOrderHeaderEnlarged',
            @role_name = NULL;
END TRY
BEGIN CATCH
    PRINT 'CDC setup skipped or unsupported in container edition: ' + ERROR_MESSAGE();
END CATCH
GO
