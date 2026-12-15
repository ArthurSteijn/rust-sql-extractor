-- Seeds a single batch of richly differentiated rows into SalesLT.SalesOrderDetailEnlarged.
-- Uses a zero-temp-table tally CTE + TABLOCK for minimal logging into the clustered PK.
-- Invoked via sqlcmd:
--   sqlcmd -S localhost -U sa -P ... -C -b -v BenchDb="BenchDb" StartId=1 BatchRows=2000000 CustomerMaxId=1000000 -i seed-orders-batch.sql

SET NOCOUNT ON;
SET XACT_ABORT ON;

USE [$(BenchDb)];

DECLARE @StartId       BIGINT = $(StartId);
DECLARE @BatchRows     BIGINT = $(BatchRows);
DECLARE @CustomerMaxId INT    = $(CustomerMaxId);
IF @CustomerMaxId < 1 SET @CustomerMaxId = 1;

;WITH
e1(n) AS (
    SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 1 UNION ALL
    SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 1 UNION ALL
    SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 1 UNION ALL
    SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 1
),                                       -- 16
e2(n) AS (SELECT 1 FROM e1 a, e1 b),     -- 256
e3(n) AS (SELECT 1 FROM e2 a, e2 b),     -- 65,536
e4(n) AS (SELECT 1 FROM e3 a, e2 b),     -- 16,777,216
Nums AS (
    SELECT TOP (@BatchRows)
        @StartId + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) - 1 AS n
    FROM e4
),
Hashes AS (
    SELECT
        n,
        (n - 1) / 4 AS og,
        ((n % CAST(1000000007 AS BIGINT)) * CAST(2654435761 AS BIGINT) + CAST(1013904223 AS BIGINT)) & CAST(2147483647 AS BIGINT) AS h1,
        ((n % CAST(1000000007 AS BIGINT)) * CAST(2246822519 AS BIGINT) + CAST(668265263 AS BIGINT))  & CAST(2147483647 AS BIGINT) AS h2,
        ((n % CAST(1000000007 AS BIGINT)) * CAST(1103515245 AS BIGINT) + CAST(374761393 AS BIGINT))  & CAST(2147483647 AS BIGINT) AS h3,
        ((((n - 1) / 4) % CAST(1000000007 AS BIGINT)) * CAST(1597334677 AS BIGINT) + CAST(2246822519 AS BIGINT)) & CAST(2147483647 AS BIGINT) AS oh
    FROM Nums
),
Prepared AS (
    SELECT
        CAST(h.n AS INT) AS SalesOrderDetailID,
        CAST(43659 + h.og AS INT) AS SalesOrderID,
        DATEADD(
            MINUTE,
            CAST((h.oh * 7 + (h.og % 1000)) % 4160000 AS INT),
            CAST('2019-01-01T00:00:00.000' AS DATETIME2(3))
        ) AS OrderDate,
        1 + CAST(h.oh % @CustomerMaxId AS INT) AS CustomerID,
        CAST(1 + (h.oh % 10) AS TINYINT) AS TerritoryID,
        CAST(
            CASE
                WHEN (h.oh % 100) < 88 THEN 5
                WHEN (h.oh % 100) < 95 THEN 2
                WHEN (h.oh % 100) < 98 THEN 4
                ELSE 6
            END AS TINYINT
        ) AS OrderStatus,
        CAST(CASE WHEN (h.oh % 100) < 62 THEN 1 ELSE 0 END AS BIT) AS OnlineOrderFlag,
        CASE
            WHEN (h.h1 % 20) = 0 THEN NULL
            ELSE c.Prefix + N'-'
                 + RIGHT(CONVERT(NVARCHAR(8), CONVERT(BINARY(4), CAST(h.h2 AS INT)), 2), 4)
                 + N'-'
                 + CONVERT(NVARCHAR(8), CONVERT(BINARY(4), CAST(h.h3 AS INT)), 2)
        END AS CarrierTrackingNumber,
        CAST(
            CASE
                WHEN (h.h2 % 100) < 50 THEN 1
                WHEN (h.h2 % 100) < 82 THEN 2 + (h.h2 % 4)
                WHEN (h.h2 % 100) < 96 THEN 6 + (h.h2 % 10)
                ELSE 16 + (h.h2 % 29)
            END AS SMALLINT
        ) AS OrderQty,
        p.ProductID,
        CASE
            WHEN (h.h3 % 100) < 82 THEN 1
            ELSE 2 + CAST(h.h3 % 15 AS INT)
        END AS SpecialOfferID,
        CAST(ROUND(p.BasePrice * (0.88 + ((h.h2 % 2401) / 10000.0)), 2) AS MONEY) AS UnitPrice,
        CAST(
            CASE
                WHEN (h.h3 % 100) < 82 THEN 0.00
                WHEN (h.h3 % 100) < 88 THEN 0.02
                WHEN (h.h3 % 100) < 93 THEN 0.05
                WHEN (h.h3 % 100) < 96 THEN 0.10
                WHEN (h.h3 % 100) < 98 THEN 0.15
                WHEN (h.h3 % 100) < 99 THEN 0.25
                ELSE 0.40
            END AS MONEY
        ) AS UnitPriceDiscount,
        h.oh,
        h.h1,
        h.h2,
        h.h3,
        h.n
    FROM Hashes h
    INNER JOIN bench.Products p
        ON p.Seq = CASE
            WHEN (h.h1 % 100) < 55 THEN CAST(h.h1 % 52 AS INT)
            WHEN (h.h1 % 100) < 85 THEN CAST(52 + (h.h1 % 100) AS INT)
            ELSE CAST(152 + (h.h1 % 104) AS INT)
        END
    INNER JOIN bench.Carriers c
        ON c.Seq = CAST(h.h1 % 16 AS INT)
)
INSERT INTO SalesLT.SalesOrderDetailEnlarged WITH (TABLOCK) (
    SalesOrderDetailID,
    SalesOrderID,
    OrderDate,
    CustomerID,
    TerritoryID,
    OrderStatus,
    OnlineOrderFlag,
    CarrierTrackingNumber,
    OrderQty,
    ProductID,
    SpecialOfferID,
    UnitPrice,
    UnitPriceDiscount,
    LineTotal,
    PurchaseOrderNumber,
    rowguid,
    ModifiedDate
)
SELECT
    p.SalesOrderDetailID,
    p.SalesOrderID,
    p.OrderDate,
    p.CustomerID,
    p.TerritoryID,
    p.OrderStatus,
    p.OnlineOrderFlag,
    p.CarrierTrackingNumber,
    p.OrderQty,
    p.ProductID,
    p.SpecialOfferID,
    p.UnitPrice,
    p.UnitPriceDiscount,
    CAST(p.UnitPrice * (1.0 - p.UnitPriceDiscount) * p.OrderQty AS DECIMAL(18, 4)) AS LineTotal,
    CASE
        WHEN p.OnlineOrderFlag = 1 THEN NULL
        ELSE N'PO-' + CAST(YEAR(p.OrderDate) AS NVARCHAR(4)) + N'-'
             + CONVERT(NVARCHAR(8), CONVERT(BINARY(4), CAST(p.oh AS INT)), 2)
    END AS PurchaseOrderNumber,
    CAST(
        CONVERT(BINARY(4), CAST(p.n AS INT))
        + CONVERT(BINARY(4), CAST(p.h1 AS INT))
        + CONVERT(BINARY(4), CAST(p.h2 AS INT))
        + CONVERT(BINARY(4), CAST(p.h3 AS INT))
        AS UNIQUEIDENTIFIER
    ) AS rowguid,
    DATEADD(
        MILLISECOND,
        CAST(p.h3 % 86400000 AS INT),
        DATEADD(DAY, CAST(p.h2 % 14 AS INT), p.OrderDate)
    ) AS ModifiedDate
FROM Prepared p
ORDER BY p.SalesOrderDetailID;

CHECKPOINT;
