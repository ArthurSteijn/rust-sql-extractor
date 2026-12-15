-- Applies a small incremental delta batch (UPDATE + INSERT) to SalesLT.SalesOrderDetailEnlarged
-- with ModifiedDate strictly greater than the current MAX(ModifiedDate).
-- Invoked via sqlcmd:
--   sqlcmd -S localhost -U sa -P ... -C -b -v BenchDb="BenchDb" InsertCount=1000 UpdateCount=1000 -i mutate-orders.sql

SET NOCOUNT ON;
SET XACT_ABORT ON;

USE [$(BenchDb)];

DECLARE @InsertCount INT = $(InsertCount);
DECLARE @UpdateCount INT = $(UpdateCount);

DECLARE @MaxBefore DATETIME2(3) = (
    SELECT ISNULL(MAX(ModifiedDate), CAST('2019-01-01T00:00:00.000' AS DATETIME2(3)))
    FROM SalesLT.SalesOrderDetailEnlarged
);
DECLARE @Now DATETIME2(3) = SYSUTCDATETIME();
DECLARE @DeltaTs DATETIME2(3) = CASE
    WHEN @Now > @MaxBefore THEN @Now
    ELSE DATEADD(SECOND, 60, @MaxBefore)
END;

DECLARE @Updated INT = 0;
DECLARE @Inserted INT = 0;

BEGIN TRANSACTION;

IF @UpdateCount > 0
BEGIN
    UPDATE SalesLT.SalesOrderDetailEnlarged
    SET
        OrderQty     = OrderQty + 1,
        LineTotal    = CAST(UnitPrice * (1.0 - UnitPriceDiscount) * (OrderQty + 1) AS DECIMAL(18, 4)),
        ModifiedDate = @DeltaTs
    WHERE SalesOrderDetailID BETWEEN 1 AND @UpdateCount;

    SET @Updated = @@ROWCOUNT;
END

IF @InsertCount > 0
BEGIN
    DECLARE @NextId BIGINT = ISNULL((SELECT MAX(CAST(SalesOrderDetailID AS BIGINT)) FROM SalesLT.SalesOrderDetailEnlarged), 0) + 1;

    ;WITH
    e1(n) AS (
        SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 1 UNION ALL
        SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 1 UNION ALL
        SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 1 UNION ALL
        SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 1
    ),
    e2(n) AS (SELECT 1 FROM e1 a, e1 b),
    e3(n) AS (SELECT 1 FROM e2 a, e2 b),
    Nums AS (
        SELECT TOP (@InsertCount)
            @NextId + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) - 1 AS n
        FROM e3
    ),
    Hashes AS (
        SELECT
            n,
            (n - 1) / 4 AS og,
            ((n % CAST(1000000007 AS BIGINT)) * CAST(2654435761 AS BIGINT) + CAST(1013904223 AS BIGINT)) & CAST(2147483647 AS BIGINT) AS h1,
            ((n % CAST(1000000007 AS BIGINT)) * CAST(2246822519 AS BIGINT) + CAST(668265263 AS BIGINT))  & CAST(2147483647 AS BIGINT) AS h2,
            ((n % CAST(1000000007 AS BIGINT)) * CAST(1103515245 AS BIGINT) + CAST(374761393 AS BIGINT))  & CAST(2147483647 AS BIGINT) AS h3
        FROM Nums
    )
    INSERT INTO SalesLT.SalesOrderDetailEnlarged (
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
        CAST(h.n AS INT),
        CAST(43659 + h.og AS INT),
        @DeltaTs,
        1 + CAST(h.h1 % 1000000 AS INT),
        CAST(1 + (h.h2 % 10) AS TINYINT),
        CAST(5 AS TINYINT),
        CAST(1 AS BIT),
        c.Prefix + N'-'
            + RIGHT(CONVERT(NVARCHAR(8), CONVERT(BINARY(4), CAST(h.h2 AS INT)), 2), 4)
            + N'-'
            + CONVERT(NVARCHAR(8), CONVERT(BINARY(4), CAST(h.h3 AS INT)), 2),
        CAST(1 + (h.h2 % 5) AS SMALLINT),
        p.ProductID,
        1,
        p.BasePrice,
        CAST(0.00 AS MONEY),
        CAST(p.BasePrice * (1 + (h.h2 % 5)) AS DECIMAL(18, 4)),
        NULL,
        CAST(
            CONVERT(BINARY(4), CAST(h.n AS INT))
            + CONVERT(BINARY(4), CAST(h.h1 AS INT))
            + CONVERT(BINARY(4), CAST(h.h2 AS INT))
            + CONVERT(BINARY(4), CAST(h.h3 AS INT))
            AS UNIQUEIDENTIFIER
        ),
        @DeltaTs
    FROM Hashes h
    INNER JOIN bench.Products p ON p.Seq = CAST(h.h1 % 256 AS INT)
    INNER JOIN bench.Carriers c ON c.Seq = CAST(h.h2 % 16 AS INT);

    SET @Inserted = @@ROWCOUNT;
END

COMMIT TRANSACTION;

SELECT
    CONVERT(VARCHAR(30), @MaxBefore, 126) AS MaxBefore,
    CONVERT(VARCHAR(30), @DeltaTs, 126)   AS DeltaTs,
    @Updated                              AS UpdatedRows,
    @Inserted                             AS InsertedRows;
