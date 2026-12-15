-- Seeds a single batch of richly differentiated rows into SalesLT.Customer.
-- Invoked via sqlcmd:
--   sqlcmd -S localhost -U sa -P ... -C -b -v BenchDb="BenchDb" StartId=1 BatchRows=250000 -i seed-customers-batch.sql

SET NOCOUNT ON;
SET XACT_ABORT ON;

USE [$(BenchDb)];

DECLARE @StartId   BIGINT = $(StartId);
DECLARE @BatchRows BIGINT = $(BatchRows);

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
        ((n % CAST(1000000007 AS BIGINT)) * CAST(2654435761 AS BIGINT) + CAST(1013904223 AS BIGINT)) & CAST(2147483647 AS BIGINT) AS h1,
        ((n % CAST(1000000007 AS BIGINT)) * CAST(2246822519 AS BIGINT) + CAST(668265263 AS BIGINT))  & CAST(2147483647 AS BIGINT) AS h2,
        ((n % CAST(1000000007 AS BIGINT)) * CAST(1103515245 AS BIGINT) + CAST(374761393 AS BIGINT))  & CAST(2147483647 AS BIGINT) AS h3
    FROM Nums
)
INSERT INTO SalesLT.Customer WITH (TABLOCK) (
    CustomerID,
    NameStyle,
    Title,
    FirstName,
    MiddleName,
    LastName,
    Suffix,
    CompanyName,
    SalesPerson,
    EmailAddress,
    Phone,
    PasswordHash,
    PasswordSalt,
    rowguid,
    ModifiedDate
)
SELECT
    CAST(h.n AS INT) AS CustomerID,
    CAST(CASE WHEN (h.h1 % 20) = 0 THEN 1 ELSE 0 END AS BIT) AS NameStyle,
    CASE
        WHEN (h.h1 % 10) = 0 THEN N'Ms.'
        WHEN (h.h1 % 10) = 1 THEN N'Mr.'
        WHEN (h.h1 % 10) = 2 THEN N'Mrs.'
        WHEN (h.h1 % 20) = 3 THEN N'Dr.'
        ELSE NULL
    END AS Title,
    fn.Name AS FirstName,
    CASE
        WHEN (h.h2 % 3) = 0 THEN CHAR(65 + CAST(h.h2 % 26 AS INT)) + N'.'
        ELSE NULL
    END AS MiddleName,
    ln.Name AS LastName,
    CASE
        WHEN (h.h3 % 25) = 0 THEN N'Jr.'
        WHEN (h.h3 % 25) = 1 THEN N'Sr.'
        WHEN (h.h3 % 25) = 2 THEN N'III'
        ELSE NULL
    END AS Suffix,
    CASE
        WHEN (h.h1 % 15) = 0 THEN NULL
        ELSE ca.Word + N' ' + cn.Word + N' ' + cs.Suffix
    END AS CompanyName,
    sr.Rep AS SalesPerson,
    LEFT(LOWER(fn.Name) + N'.' + LOWER(ln.Name) + CAST(h.n AS NVARCHAR(12)) + N'@' + d.Domain, 50) AS EmailAddress,
    N'1 (' + CAST(200 + (h.h1 % 799) AS NVARCHAR(3)) + N') 555-' + RIGHT(N'0000' + CAST(h.h2 % 10000 AS NVARCHAR(4)), 4) AS Phone,
    CONVERT(VARCHAR(8), CONVERT(BINARY(4), CAST(h.h1 AS INT)), 2)
        + CONVERT(VARCHAR(8), CONVERT(BINARY(4), CAST(h.h2 AS INT)), 2)
        + CONVERT(VARCHAR(8), CONVERT(BINARY(4), CAST(h.h3 AS INT)), 2)
        + CONVERT(VARCHAR(8), CONVERT(BINARY(4), CAST(h.n AS INT)), 2)
        + '=' AS PasswordHash,
    CONVERT(VARCHAR(8), CONVERT(BINARY(4), CAST((h.h1 ^ h.h2) AS INT)), 2) + '=' AS PasswordSalt,
    CAST(
        CONVERT(BINARY(4), CAST(h.n AS INT))
        + CONVERT(BINARY(4), CAST(h.h1 AS INT))
        + CONVERT(BINARY(4), CAST(h.h2 AS INT))
        + CONVERT(BINARY(4), CAST(h.h3 AS INT))
        AS UNIQUEIDENTIFIER
    ) AS rowguid,
    DATEADD(
        MILLISECOND,
        CAST(h.h3 % 86400000 AS INT),
        DATEADD(DAY, CAST(h.h1 % 2190 AS INT), CAST('2020-01-01T00:00:00.000' AS DATETIME2(3)))
    ) AS ModifiedDate
FROM Hashes h
INNER JOIN bench.FirstNames fn    ON fn.Seq = CAST(h.h1 % 64 AS INT)
INNER JOIN bench.LastNames ln     ON ln.Seq = CAST(h.h2 % 64 AS INT)
INNER JOIN bench.CompanyAdj ca    ON ca.Seq = CAST(h.h3 % 32 AS INT)
INNER JOIN bench.CompanyNoun cn   ON cn.Seq = CAST((h.h1 / 64) % 32 AS INT)
INNER JOIN bench.CompanySuffix cs ON cs.Seq = CAST((h.h2 / 64) % 8 AS INT)
INNER JOIN bench.Domains d        ON d.Seq  = CAST(h.h3 % 16 AS INT)
INNER JOIN bench.SalesReps sr     ON sr.Seq = CAST((h.h1 / 16) % 16 AS INT)
ORDER BY h.n;

CHECKPOINT;
