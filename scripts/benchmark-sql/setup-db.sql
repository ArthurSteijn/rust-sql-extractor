-- Benchmark database setup for large-scale SalesOrderDetailEnlarged (200M) + Customer (1M)
-- Invoked via sqlcmd:
--   sqlcmd -S localhost -U sa -P ... -C -b -v BenchDb="BenchDb" MaxMemMb=6144 Reseed=0 -i setup-db.sql

SET NOCOUNT ON;

-- 1. Cap SQL Server memory so MSSQL + sql-extractor + Airflow coexist cleanly on host
EXEC sp_configure 'show advanced options', 1;
RECONFIGURE WITH OVERRIDE;
EXEC sp_configure 'max server memory (MB)', $(MaxMemMb);
RECONFIGURE WITH OVERRIDE;
GO

-- 2. Optional clean drop when Reseed=1
IF $(Reseed) = 1 AND DB_ID(N'$(BenchDb)') IS NOT NULL
BEGIN
    PRINT 'Reseed=1: dropping existing database [$(BenchDb)]...';
    ALTER DATABASE [$(BenchDb)] SET SINGLE_USER WITH ROLLBACK IMMEDIATE;
    DROP DATABASE [$(BenchDb)];
END
GO

-- 3. Create database if missing
IF DB_ID(N'$(BenchDb)') IS NULL
BEGIN
    PRINT 'Creating database [$(BenchDb)]...';
    CREATE DATABASE [$(BenchDb)];
END
GO

ALTER DATABASE [$(BenchDb)] SET RECOVERY SIMPLE;
GO

USE [$(BenchDb)];
GO

-- 4. Configure large autogrowth increments to avoid frequent stalls during 200M-row loads
DECLARE @DataLogical SYSNAME;
DECLARE @LogLogical SYSNAME;
SELECT TOP (1) @DataLogical = name FROM sys.database_files WHERE type = 0 ORDER BY file_id;
SELECT TOP (1) @LogLogical  = name FROM sys.database_files WHERE type = 1 ORDER BY file_id;

IF @DataLogical IS NOT NULL
BEGIN
    DECLARE @SqlData NVARCHAR(400) =
        N'ALTER DATABASE [$(BenchDb)] MODIFY FILE (NAME = N''' + REPLACE(@DataLogical, N'''', N'''''') + N''', FILEGROWTH = 512MB);';
    EXEC (@SqlData);
END

IF @LogLogical IS NOT NULL
BEGIN
    DECLARE @SqlLog NVARCHAR(400) =
        N'ALTER DATABASE [$(BenchDb)] MODIFY FILE (NAME = N''' + REPLACE(@LogLogical, N'''', N'''''') + N''', FILEGROWTH = 256MB);';
    EXEC (@SqlLog);
END
GO

-- 5. Schemas: SalesLT holds benchmark target tables; bench holds lookup dictionaries
IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'SalesLT')
    EXEC(N'CREATE SCHEMA [SalesLT]');
GO
IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'bench')
    EXEC(N'CREATE SCHEMA [bench]');
GO

-- 6. Lookup tables for rich AdventureWorks-style differentiation
IF OBJECT_ID(N'bench.Products', N'U') IS NULL
BEGIN
    CREATE TABLE bench.Products (
        Seq         INT          NOT NULL PRIMARY KEY,
        ProductID   INT          NOT NULL,
        ProductName NVARCHAR(60) NOT NULL,
        BasePrice   MONEY        NOT NULL,
        WeightTier  TINYINT      NOT NULL
    );

    ;WITH
    Lines AS (
        SELECT 0 AS L, N'Road' AS LineName, 1450.00 AS BaseAmt UNION ALL
        SELECT 1, N'Mountain', 1780.00 UNION ALL
        SELECT 2, N'Touring', 1290.00 UNION ALL
        SELECT 3, N'Gravel', 1620.00 UNION ALL
        SELECT 4, N'Wheelset', 420.00 UNION ALL
        SELECT 5, N'Frame', 895.00 UNION ALL
        SELECT 6, N'Helmet', 64.99 UNION ALL
        SELECT 7, N'Jersey', 49.99 UNION ALL
        SELECT 8, N'Gloves', 24.49 UNION ALL
        SELECT 9, N'Drivetrain', 189.50 UNION ALL
        SELECT 10, N'Hydration', 19.99 UNION ALL
        SELECT 11, N'Pedals', 78.25 UNION ALL
        SELECT 12, N'Tires', 38.75 UNION ALL
        SELECT 13, N'Brakes', 112.40 UNION ALL
        SELECT 14, N'Saddle', 84.90 UNION ALL
        SELECT 15, N'Rack', 54.00
    ),
    Mods AS (
        SELECT 0 AS M, N'100' AS ModName, 0.25 AS Mult UNION ALL
        SELECT 1, N'150', 0.38 UNION ALL
        SELECT 2, N'200', 0.52 UNION ALL
        SELECT 3, N'250', 0.67 UNION ALL
        SELECT 4, N'300', 0.81 UNION ALL
        SELECT 5, N'400', 0.95 UNION ALL
        SELECT 6, N'500', 1.12 UNION ALL
        SELECT 7, N'650', 1.28 UNION ALL
        SELECT 8, N'750', 1.44 UNION ALL
        SELECT 9, N'1000', 1.62 UNION ALL
        SELECT 10, N'Pro', 1.75 UNION ALL
        SELECT 11, N'Elite', 1.88 UNION ALL
        SELECT 12, N'Comp', 1.05 UNION ALL
        SELECT 13, N'Sport', 0.74 UNION ALL
        SELECT 14, N'Carbon', 2.01 UNION ALL
        SELECT 15, N'SLX', 1.35
    )
    INSERT INTO bench.Products (Seq, ProductID, ProductName, BasePrice, WeightTier)
    SELECT
        (l.L * 16) + m.M AS Seq,
        680 + (l.L * 16) + m.M AS ProductID,
        l.LineName + N' ' + m.ModName + N' - ' +
            CASE ((l.L + m.M) % 4)
                WHEN 0 THEN N'Black'
                WHEN 1 THEN N'Red'
                WHEN 2 THEN N'Silver'
                ELSE N'Blue'
            END AS ProductName,
        CAST(
            CASE
                WHEN ROUND(l.BaseAmt * m.Mult, 2) < 2.29 THEN 2.29
                WHEN ROUND(l.BaseAmt * m.Mult, 2) > 3578.27 THEN 3578.27
                ELSE ROUND(l.BaseAmt * m.Mult, 2)
            END AS MONEY
        ) AS BasePrice,
        CAST(1 + (((l.L * 16) + m.M) % 5) AS TINYINT) AS WeightTier
    FROM Lines l
    CROSS JOIN Mods m;
END
GO

IF OBJECT_ID(N'bench.Carriers', N'U') IS NULL
BEGIN
    CREATE TABLE bench.Carriers (
        Seq    INT         NOT NULL PRIMARY KEY,
        Prefix NVARCHAR(6) NOT NULL
    );
    INSERT INTO bench.Carriers (Seq, Prefix) VALUES
        (0, N'UPS'), (1, N'FDX'), (2, N'DHL'), (3, N'TNT'),
        (4, N'USPS'), (5, N'DPD'), (6, N'GLS'), (7, N'XPO'),
        (8, N'POST'), (9, N'RDL'), (10, N'EST'), (11, N'ODFL'),
        (12, N'SAIA'), (13, N'ABFS'), (14, N'ONTR'), (15, N'LSO');
END
GO

IF OBJECT_ID(N'bench.FirstNames', N'U') IS NULL
BEGIN
    CREATE TABLE bench.FirstNames (
        Seq  INT          NOT NULL PRIMARY KEY,
        Name NVARCHAR(30) NOT NULL
    );
    INSERT INTO bench.FirstNames (Seq, Name) VALUES
        (0, N'Orlando'), (1, N'Keith'), (2, N'Donna'), (3, N'Janet'),
        (4, N'Lucy'), (5, N'Rosmarie'), (6, N'Dominic'), (7, N'Kathleen'),
        (8, N'Johnny'), (9, N'Christopher'), (10, N'David'), (11, N'John'),
        (12, N'Jean'), (13, N'Brian'), (14, N'Jeffrey'), (15, N'Jackie'),
        (16, N'Takiko'), (17, N'Jauna'), (18, N'William'), (19, N'Robert'),
        (20, N'Michael'), (21, N'Sarah'), (22, N'Emma'), (23, N'Olivia'),
        (24, N'Liam'), (25, N'Noah'), (26, N'Sophia'), (27, N'Lucas'),
        (28, N'Mason'), (29, N'Amelia'), (30, N'Ethan'), (31, N'Harper'),
        (32, N'Elena'), (33, N'Mateo'), (34, N'Chloe'), (35, N'Daniel'),
        (36, N'Hannah'), (37, N'Samuel'), (38, N'Grace'), (39, N'Benjamin'),
        (40, N'Victoria'), (41, N'Alexander'), (42, N'Natalie'), (43, N'Andrew'),
        (44, N'Clara'), (45, N'Julian'), (46, N'Nora'), (47, N'Sebastian'),
        (48, N'Zoe'), (49, N'Henrik'), (50, N'Sander'), (51, N'Anouk'),
        (52, N'Lotte'), (53, N'Thijs'), (54, N'Mila'), (55, N'Bram'),
        (56, N'Freya'), (57, N'Aiden'), (58, N'Isabella'), (59, N'Caleb'),
        (60, N'Maya'), (61, N'Owen'), (62, N'Eva'), (63, N'Arthur');
END
GO

IF OBJECT_ID(N'bench.LastNames', N'U') IS NULL
BEGIN
    CREATE TABLE bench.LastNames (
        Seq  INT          NOT NULL PRIMARY KEY,
        Name NVARCHAR(30) NOT NULL
    );
    INSERT INTO bench.LastNames (Seq, Name) VALUES
        (0, N'Gee'), (1, N'Harris'), (2, N'Carreras'), (3, N'Gates'),
        (4, N'Harrington'), (5, N'Carroll'), (6, N'Gash'), (7, N'Garza'),
        (8, N'Caprio'), (9, N'Beck'), (10, N'Liu'), (11, N'Beaver'),
        (12, N'Trenary'), (13, N'Goldstein'), (14, N'Krasinski'), (15, N'MacDonald'),
        (16, N'Collins'), (17, N'Stewart'), (18, N'Sanchez'), (19, N'Morris'),
        (20, N'Rogers'), (21, N'Reed'), (22, N'Cook'), (23, N'Morgan'),
        (24, N'Bell'), (25, N'Murphy'), (26, N'Bailey'), (27, N'Rivera'),
        (28, N'Cooper'), (29, N'Richardson'), (30, N'Cox'), (31, N'Howard'),
        (32, N'Ward'), (33, N'Torres'), (34, N'Peterson'), (35, N'Gray'),
        (36, N'Ramirez'), (37, N'James'), (38, N'Watson'), (39, N'Brooks'),
        (40, N'Kelly'), (41, N'Sanders'), (42, N'Price'), (43, N'Bennett'),
        (44, N'Wood'), (45, N'Barnes'), (46, N'Ross'), (47, N'Henderson'),
        (48, N'Coleman'), (49, N'Jenkins'), (50, N'Perry'), (51, N'Powell'),
        (52, N'Long'), (53, N'Patterson'), (54, N'Hughes'), (55, N'Flores'),
        (56, N'Washington'), (57, N'Butler'), (58, N'Simmons'), (59, N'Foster'),
        (60, N'Gonzales'), (61, N'Bryant'), (62, N'Alexander'), (63, N'DeVries');
END
GO

IF OBJECT_ID(N'bench.CompanyAdj', N'U') IS NULL
BEGIN
    CREATE TABLE bench.CompanyAdj (
        Seq  INT          NOT NULL PRIMARY KEY,
        Word NVARCHAR(30) NOT NULL
    );
    INSERT INTO bench.CompanyAdj (Seq, Word) VALUES
        (0, N'Alpine'), (1, N'Apex'), (2, N'Atlantic'), (3, N'BlueRidge'),
        (4, N'Cascade'), (5, N'Central'), (6, N'Coastal'), (7, N'Continental'),
        (8, N'Summit'), (9, N'Emerald'), (10, N'Frontier'), (11, N'Granite'),
        (12, N'Harbor'), (13, N'Highland'), (14, N'Horizon'), (15, N'Ironwood'),
        (16, N'Lakeside'), (17, N'Metro'), (18, N'Nordic'), (19, N'Northern'),
        (20, N'Olympic'), (21, N'Pacific'), (22, N'Pioneer'), (23, N'Prairie'),
        (24, N'Redwood'), (25, N'Riverbend'), (26, N'Sierra'), (27, N'Skyline'),
        (28, N'Timberline'), (29, N'Urban'), (30, N'Valley'), (31, N'Vanguard');
END
GO

IF OBJECT_ID(N'bench.CompanyNoun', N'U') IS NULL
BEGIN
    CREATE TABLE bench.CompanyNoun (
        Seq  INT          NOT NULL PRIMARY KEY,
        Word NVARCHAR(30) NOT NULL
    );
    INSERT INTO bench.CompanyNoun (Seq, Word) VALUES
        (0, N'Bike'), (1, N'Cycle'), (2, N'Pedal'), (3, N'Trail'),
        (4, N'Wheel'), (5, N'Gear'), (6, N'Summit'), (7, N'Endurance'),
        (8, N'Velocity'), (9, N'Cadence'), (10, N'Ridge'), (11, N'Canyon'),
        (12, N'Trek'), (13, N'Sprint'), (14, N'Touring'), (15, N'Gravel'),
        (16, N'Compass'), (17, N'Pathfinder'), (18, N'Peloton'), (19, N'Crankset'),
        (20, N'Chainring'), (21, N'Dynamo'), (22, N'Voyager'), (23, N'Expedition'),
        (24, N'Outfitter'), (25, N'Athletic'), (26, N'Sport'), (27, N'Mobility'),
        (28, N'Commuter'), (29, N'Track'), (30, N'Downhill'), (31, N'Crossroad');
END
GO

IF OBJECT_ID(N'bench.CompanySuffix', N'U') IS NULL
BEGIN
    CREATE TABLE bench.CompanySuffix (
        Seq    INT          NOT NULL PRIMARY KEY,
        Suffix NVARCHAR(20) NOT NULL
    );
    INSERT INTO bench.CompanySuffix (Seq, Suffix) VALUES
        (0, N'Bikes'), (1, N'Cycles'), (2, N'Outdoors'), (3, N'Sports LLC'),
        (4, N'Supply Co.'), (5, N'Trading GmbH'), (6, N'Distribution'), (7, N'Retail Group');
END
GO

IF OBJECT_ID(N'bench.Domains', N'U') IS NULL
BEGIN
    CREATE TABLE bench.Domains (
        Seq    INT          NOT NULL PRIMARY KEY,
        Domain NVARCHAR(40) NOT NULL
    );
    INSERT INTO bench.Domains (Seq, Domain) VALUES
        (0, N'adventure-works.com'), (1, N'alpinecycles.io'), (2, N'trailhead.net'), (3, N'velosupply.com'),
        (4, N'pacificbikes.org'), (5, N'nordicgear.eu'), (6, N'ridgeoutdoors.com'), (7, N'cascadebikes.co'),
        (8, N'summitcycling.com'), (9, N'urbanpedals.net'), (10, N'gravelworks.io'), (11, N'pelotonhub.com'),
        (12, N'coastalcycles.org'), (13, N'ironwoodsport.com'), (14, N'vanguardbikes.de'), (15, N'olympictrail.nl');
END
GO

IF OBJECT_ID(N'bench.SalesReps', N'U') IS NULL
BEGIN
    CREATE TABLE bench.SalesReps (
        Seq INT          NOT NULL PRIMARY KEY,
        Rep NVARCHAR(60) NOT NULL
    );
    INSERT INTO bench.SalesReps (Seq, Rep) VALUES
        (0, N'adventure-works\pamela0'), (1, N'adventure-works\david8'),
        (2, N'adventure-works\jillian0'), (3, N'adventure-works\shu0'),
        (4, N'adventure-works\josé1'), (5, N'adventure-works\michael9'),
        (6, N'adventure-works\garrett1'), (7, N'adventure-works\linda3'),
        (8, N'adventure-works\jae0'), (9, N'adventure-works\tete0'),
        (10, N'adventure-works\ranjit0'), (11, N'adventure-works\lynn0'),
        (12, N'adventure-works\amy0'), (13, N'adventure-works\stephen0'),
        (14, N'adventure-works\syed0'), (15, N'adventure-works\rachel0');
END
GO

-- 7. Target benchmark tables in SalesLT
IF OBJECT_ID(N'SalesLT.SalesOrderDetailEnlarged', N'U') IS NULL
BEGIN
    CREATE TABLE SalesLT.SalesOrderDetailEnlarged (
        SalesOrderDetailID    INT              NOT NULL,
        SalesOrderID          INT              NOT NULL,
        OrderDate             DATETIME2(3)     NOT NULL,
        CustomerID            INT              NOT NULL,
        TerritoryID           TINYINT          NOT NULL,
        OrderStatus           TINYINT          NOT NULL,
        OnlineOrderFlag       BIT              NOT NULL,
        CarrierTrackingNumber NVARCHAR(25)     NULL,
        OrderQty              SMALLINT         NOT NULL,
        ProductID             INT              NOT NULL,
        SpecialOfferID        INT              NOT NULL,
        UnitPrice             MONEY            NOT NULL,
        UnitPriceDiscount     MONEY            NOT NULL,
        LineTotal             DECIMAL(18, 4)   NOT NULL,
        PurchaseOrderNumber   NVARCHAR(25)     NULL,
        rowguid               UNIQUEIDENTIFIER NOT NULL,
        ModifiedDate          DATETIME2(3)     NOT NULL,
        CONSTRAINT PK_SalesOrderDetailEnlarged PRIMARY KEY CLUSTERED (SalesOrderDetailID)
    );
END
GO

IF OBJECT_ID(N'SalesLT.Customer', N'U') IS NULL
BEGIN
    CREATE TABLE SalesLT.Customer (
        CustomerID   INT              NOT NULL,
        NameStyle    BIT              NOT NULL,
        Title        NVARCHAR(8)      NULL,
        FirstName    NVARCHAR(50)     NOT NULL,
        MiddleName   NVARCHAR(50)     NULL,
        LastName     NVARCHAR(50)     NOT NULL,
        Suffix       NVARCHAR(10)     NULL,
        CompanyName  NVARCHAR(128)    NULL,
        SalesPerson  NVARCHAR(256)    NULL,
        EmailAddress NVARCHAR(50)     NULL,
        Phone        NVARCHAR(25)     NULL,
        PasswordHash VARCHAR(128)     NOT NULL,
        PasswordSalt VARCHAR(10)      NOT NULL,
        rowguid      UNIQUEIDENTIFIER NOT NULL,
        ModifiedDate DATETIME2(3)     NOT NULL,
        CONSTRAINT PK_Customer PRIMARY KEY CLUSTERED (CustomerID)
    );
END
GO

PRINT 'Benchmark database [$(BenchDb)] setup complete.';
GO
