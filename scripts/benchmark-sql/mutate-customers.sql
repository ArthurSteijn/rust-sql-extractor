-- Applies distributed UPDATE, INSERT, and DELETE changes to SalesLT.Customer
-- between Hash Full Run 1 and Hash Full Run 2.
-- Invoked via sqlcmd:
--   sqlcmd -S localhost -U sa -P ... -C -b -v BenchDb="BenchDb" UpdateCount=5000 InsertCount=1000 DeleteCount=500 -i mutate-customers.sql

SET NOCOUNT ON;
SET XACT_ABORT ON;

USE [$(BenchDb)];

DECLARE @UpdateCount INT = $(UpdateCount);
DECLARE @InsertCount INT = $(InsertCount);
DECLARE @DeleteCount INT = $(DeleteCount);

DECLARE @BeforeRows INT = (SELECT COUNT(*) FROM SalesLT.Customer);
DECLARE @Updated    INT = 0;
DECLARE @Inserted   INT = 0;
DECLARE @Deleted    INT = 0;
DECLARE @Now        DATETIME2(3) = SYSUTCDATETIME();

BEGIN TRANSACTION;

-- 1. UPDATE evenly spread rows (avoiding stride % 200 == 100 reserved for deletes)
IF @UpdateCount > 0
BEGIN
    DECLARE @MinId INT = (SELECT ISNULL(MIN(CustomerID), 1) FROM SalesLT.Customer);
    DECLARE @MaxId INT = (SELECT ISNULL(MAX(CustomerID), 1) FROM SalesLT.Customer);
    DECLARE @Total INT = @MaxId - @MinId + 1;
    DECLARE @UpdStep INT = CASE WHEN @Total / @UpdateCount > 1 THEN @Total / @UpdateCount ELSE 1 END;

    ;WITH Targets AS (
        SELECT TOP (@UpdateCount) CustomerID
        FROM SalesLT.Customer
        WHERE (@UpdStep = 1 OR (CustomerID % @UpdStep) = 1)
          AND (CustomerID % 200) <> 100
        ORDER BY CustomerID
    )
    UPDATE c
    SET
        c.CompanyName  = LEFT(ISNULL(c.CompanyName, N'Independent') + N' [Updated]', 128),
        c.EmailAddress = LEFT(N'upd.' + CAST(c.CustomerID AS NVARCHAR(12)) + N'@adventure-works.com', 50),
        c.Phone        = N'1 (800) 555-' + RIGHT(N'0000' + CAST((c.CustomerID * 7) % 10000 AS NVARCHAR(4)), 4),
        c.SalesPerson  = N'adventure-works\updated0',
        c.ModifiedDate = @Now
    FROM SalesLT.Customer c
    INNER JOIN Targets t ON t.CustomerID = c.CustomerID;

    SET @Updated = @@ROWCOUNT;

    -- Fallback if sparse IDs caused fewer updates than requested
    IF @Updated < @UpdateCount
    BEGIN
        DECLARE @RemUpd INT = @UpdateCount - @Updated;
        ;WITH MoreTargets AS (
            SELECT TOP (@RemUpd) CustomerID
            FROM SalesLT.Customer
            WHERE ModifiedDate < @Now
              AND (CustomerID % 200) <> 100
            ORDER BY CustomerID
        )
        UPDATE c
        SET
            c.CompanyName  = LEFT(ISNULL(c.CompanyName, N'Independent') + N' [Updated]', 128),
            c.EmailAddress = LEFT(N'upd.' + CAST(c.CustomerID AS NVARCHAR(12)) + N'@adventure-works.com', 50),
            c.Phone        = N'1 (800) 555-' + RIGHT(N'0000' + CAST((c.CustomerID * 7) % 10000 AS NVARCHAR(4)), 4),
            c.SalesPerson  = N'adventure-works\updated0',
            c.ModifiedDate = @Now
        FROM SalesLT.Customer c
        INNER JOIN MoreTargets t ON t.CustomerID = c.CustomerID;

        SET @Updated = @Updated + @@ROWCOUNT;
    END
END

-- 2. INSERT new customers above current MAX(CustomerID)
IF @InsertCount > 0
BEGIN
    DECLARE @NextCustId BIGINT = ISNULL((SELECT MAX(CAST(CustomerID AS BIGINT)) FROM SalesLT.Customer), 0) + 1;

    ;WITH
    e1(n) AS (
        SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 1 UNION ALL
        SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 1 UNION ALL
        SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 1 UNION ALL
        SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 1 UNION ALL SELECT 1
    ),
    e2(n) AS (SELECT 1 FROM e1 a, e1 b),
    e3(n) AS (SELECT 1 FROM e2 a, e2 b),
    e4(n) AS (SELECT 1 FROM e3 a, e2 b),
    Nums AS (
        SELECT TOP (@InsertCount)
            @NextCustId + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) - 1 AS n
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
    INSERT INTO SalesLT.Customer (
        CustomerID, NameStyle, Title, FirstName, MiddleName, LastName, Suffix,
        CompanyName, SalesPerson, EmailAddress, Phone, PasswordHash, PasswordSalt, rowguid, ModifiedDate
    )
    SELECT
        CAST(h.n AS INT),
        CAST(0 AS BIT),
        N'Mx.',
        fn.Name,
        N'N.',
        ln.Name,
        NULL,
        ca.Word + N' ' + cn.Word + N' ' + cs.Suffix + N' [New]',
        sr.Rep,
        LEFT(N'new.' + LOWER(fn.Name) + N'.' + CAST(h.n AS NVARCHAR(12)) + N'@' + d.Domain, 50),
        N'1 (888) 555-' + RIGHT(N'0000' + CAST(h.h2 % 10000 AS NVARCHAR(4)), 4),
        CONVERT(VARCHAR(8), CONVERT(BINARY(4), CAST(h.h1 AS INT)), 2)
            + CONVERT(VARCHAR(8), CONVERT(BINARY(4), CAST(h.h2 AS INT)), 2)
            + CONVERT(VARCHAR(8), CONVERT(BINARY(4), CAST(h.h3 AS INT)), 2)
            + CONVERT(VARCHAR(8), CONVERT(BINARY(4), CAST(h.n AS INT)), 2)
            + '=',
        CONVERT(VARCHAR(8), CONVERT(BINARY(4), CAST((h.h1 ^ h.h2) AS INT)), 2) + '=',
        CAST(
            CONVERT(BINARY(4), CAST(h.n AS INT))
            + CONVERT(BINARY(4), CAST(h.h1 AS INT))
            + CONVERT(BINARY(4), CAST(h.h2 AS INT))
            + CONVERT(BINARY(4), CAST(h.h3 AS INT))
            AS UNIQUEIDENTIFIER
        ),
        @Now
    FROM Hashes h
    INNER JOIN bench.FirstNames fn    ON fn.Seq = CAST(h.h1 % 64 AS INT)
    INNER JOIN bench.LastNames ln     ON ln.Seq = CAST(h.h2 % 64 AS INT)
    INNER JOIN bench.CompanyAdj ca    ON ca.Seq = CAST(h.h3 % 32 AS INT)
    INNER JOIN bench.CompanyNoun cn   ON cn.Seq = CAST((h.h1 / 64) % 32 AS INT)
    INNER JOIN bench.CompanySuffix cs ON cs.Seq = CAST((h.h2 / 64) % 8 AS INT)
    INNER JOIN bench.Domains d        ON d.Seq  = CAST(h.h3 % 16 AS INT)
    INNER JOIN bench.SalesReps sr     ON sr.Seq = CAST((h.h1 / 16) % 16 AS INT);

    SET @Inserted = @@ROWCOUNT;
END

-- 3. DELETE disjoint rows (never overlapping updated or newly inserted rows)
IF @DeleteCount > 0
BEGIN
    ;WITH DelTargets AS (
        SELECT TOP (@DeleteCount) CustomerID
        FROM SalesLT.Customer
        WHERE ModifiedDate < @Now
          AND (CustomerID % 200) = 100
        ORDER BY CustomerID
    )
    DELETE c
    FROM SalesLT.Customer c
    INNER JOIN DelTargets d ON d.CustomerID = c.CustomerID;

    SET @Deleted = @@ROWCOUNT;

    IF @Deleted < @DeleteCount
    BEGIN
        DECLARE @RemDel INT = @DeleteCount - @Deleted;
        ;WITH MoreDelTargets AS (
            SELECT TOP (@RemDel) CustomerID
            FROM SalesLT.Customer
            WHERE ModifiedDate < @Now
            ORDER BY CustomerID DESC
        )
        DELETE c
        FROM SalesLT.Customer c
        INNER JOIN MoreDelTargets d ON d.CustomerID = c.CustomerID;

        SET @Deleted = @Deleted + @@ROWCOUNT;
    END
END

COMMIT TRANSACTION;

DECLARE @AfterRows INT = (SELECT COUNT(*) FROM SalesLT.Customer);
SELECT
    @BeforeRows AS BeforeRows,
    @Updated    AS UpdatedRows,
    @Inserted   AS InsertedRows,
    @Deleted    AS DeletedRows,
    @AfterRows  AS AfterRows;
