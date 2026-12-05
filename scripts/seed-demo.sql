-- Demo DML seeding script (INSERT + UPDATE + DELETE) for AdventureWorksLT / SalesLT + Enlarged CDC tables.
-- Can be executed standalone in SSMS / Azure Data Studio / sqlcmd, or invoked in a loop by scripts/seed-demo.ps1.
-- All seeded rows carry a [DEMO-SEED] / DEMO- marker so existing sample rows are never updated or deleted.

-- <STANDALONE_PARAMS_START>
DECLARE @InsertCount INT = 3;
DECLARE @UpdateCount INT = 2;
DECLARE @DeleteCount INT = 1;
DECLARE @BatchTag    NVARCHAR(40) = N'MANUAL';
-- <STANDALONE_PARAMS_END>

SET NOCOUNT ON;
SET XACT_ABORT ON;

IF @InsertCount IS NULL OR @InsertCount < 0 SET @InsertCount = 0;
IF @UpdateCount IS NULL OR @UpdateCount < 0 SET @UpdateCount = 0;
IF @DeleteCount IS NULL OR @DeleteCount < 0 SET @DeleteCount = 0;
IF @BatchTag IS NULL OR LTRIM(RTRIM(@BatchTag)) = N'' SET @BatchTag = N'MANUAL';

DECLARE @Now DATETIME = GETUTCDATE();

DECLARE @Summary TABLE (
    Seq       INT          NOT NULL,
    TableName NVARCHAR(64) NOT NULL,
    Inserted  INT          NOT NULL DEFAULT 0,
    Updated   INT          NOT NULL DEFAULT 0,
    Deleted   INT          NOT NULL DEFAULT 0
);

INSERT INTO @Summary (Seq, TableName) VALUES
    (1, N'SalesLT.Address'),
    (2, N'SalesLT.Customer'),
    (3, N'SalesLT.SalesOrderHeader'),
    (4, N'SalesLT.SalesOrderDetail'),
    (5, N'SalesLT.SalesOrderHeaderEnlarged'),
    (6, N'SalesLT.SalesOrderDetailEnlarged');

DECLARE @InsAddr INT = 0, @UpdAddr INT = 0, @DelAddr INT = 0;
DECLARE @InsCust INT = 0, @UpdCust INT = 0, @DelCust INT = 0;
DECLARE @InsHdr  INT = 0, @UpdHdr  INT = 0, @DelHdr  INT = 0;
DECLARE @InsDtl  INT = 0, @UpdDtl  INT = 0, @DelDtl  INT = 0;
DECLARE @InsEHdr INT = 0, @UpdEHdr INT = 0, @DelEHdr INT = 0;
DECLARE @InsEDtl INT = 0, @UpdEDtl INT = 0, @DelEDtl INT = 0;

BEGIN TRANSACTION;

DECLARE @Nums TABLE (Seq INT NOT NULL PRIMARY KEY);
IF @InsertCount > 0
BEGIN
    ;WITH N AS (
        SELECT 1 AS Seq
        UNION ALL
        SELECT Seq + 1 FROM N WHERE Seq < @InsertCount
    )
    INSERT INTO @Nums (Seq)
    SELECT Seq FROM N
    OPTION (MAXRECURSION 0);
END;

DECLARE @Products TABLE (
    Seq       INT   IDENTITY(1, 1) PRIMARY KEY,
    ProductID INT   NOT NULL,
    ListPrice MONEY NOT NULL
);
INSERT INTO @Products (ProductID, ListPrice)
SELECT ProductID, CASE WHEN ListPrice > 0 THEN ListPrice ELSE 19.99 END
FROM SalesLT.Product
ORDER BY ProductID;

DECLARE @ProductCount INT = (SELECT COUNT(*) FROM @Products);
IF @ProductCount = 0 AND @InsertCount > 0
BEGIN
    RAISERROR(N'SalesLT.Product has no rows; cannot seed order details.', 16, 1);
END;

DECLARE @NewAddresses TABLE (Seq INT IDENTITY(1, 1) PRIMARY KEY, AddressID INT NOT NULL);
DECLARE @NewCustomers TABLE (Seq INT IDENTITY(1, 1) PRIMARY KEY, CustomerID INT NOT NULL);
DECLARE @NewHeaders TABLE (Seq INT IDENTITY(1, 1) PRIMARY KEY, SalesOrderID INT NOT NULL);
DECLARE @NewEnlargedHeaders TABLE (Seq INT IDENTITY(1, 1) PRIMARY KEY, SalesOrderID INT NOT NULL);

-- ============================================================================
-- PHASE 1: INSERTS
-- ============================================================================
IF @InsertCount > 0
BEGIN
    -- 1. SalesLT.Address
    INSERT INTO SalesLT.Address (
        AddressLine1, AddressLine2, City, StateProvince, CountryRegion, PostalCode, rowguid, ModifiedDate
    )
    OUTPUT INSERTED.AddressID INTO @NewAddresses (AddressID)
    SELECT
        LEFT(CAST((100 + n.Seq) AS NVARCHAR(10)) + N' Demo Seed Way #' + @BatchTag, 60),
        N'[DEMO-SEED]',
        CASE (n.Seq % 4)
            WHEN 0 THEN N'Seattle'
            WHEN 1 THEN N'Portland'
            WHEN 2 THEN N'Austin'
            ELSE N'Denver'
        END,
        CASE (n.Seq % 4)
            WHEN 0 THEN N'Washington'
            WHEN 1 THEN N'Oregon'
            WHEN 2 THEN N'Texas'
            ELSE N'Colorado'
        END,
        N'United States',
        RIGHT(N'98' + RIGHT(N'000' + CAST((100 + n.Seq) % 1000 AS NVARCHAR(10)), 3), 15),
        NEWID(),
        @Now
    FROM @Nums n
    ORDER BY n.Seq;
    SET @InsAddr = @@ROWCOUNT;

    -- 2. SalesLT.Customer
    INSERT INTO SalesLT.Customer (
        NameStyle, Title, FirstName, LastName, CompanyName, SalesPerson,
        EmailAddress, Phone, PasswordHash, PasswordSalt, rowguid, ModifiedDate
    )
    OUTPUT INSERTED.CustomerID INTO @NewCustomers (CustomerID)
    SELECT
        0,
        CASE (n.Seq % 3) WHEN 0 THEN N'Ms.' WHEN 1 THEN N'Mr.' ELSE NULL END,
        LEFT(N'Demo' + CAST(n.Seq AS NVARCHAR(10)), 50),
        LEFT(N'Seed-' + @BatchTag, 50),
        LEFT(N'[DEMO-SEED] ' + @BatchTag, 128),
        N'adventure-works\demo-seed',
        LEFT(N'demo-' + @BatchTag + N'-' + CAST(n.Seq AS NVARCHAR(10)) + N'@example.com', 50),
        LEFT(N'555-01' + RIGHT(N'00' + CAST(n.Seq % 100 AS NVARCHAR(10)), 2), 25),
        'DEMO_SEED_HASH_NOT_FOR_LOGIN',
        'DEMOSEED=',
        NEWID(),
        @Now
    FROM @Nums n
    ORDER BY n.Seq;
    SET @InsCust = @@ROWCOUNT;

    -- 3. SalesLT.SalesOrderHeader (PK is non-IDENTITY; compute next ID safely above current MAX)
    DECLARE @NextOrderId INT = ISNULL((SELECT MAX(SalesOrderID) FROM SalesLT.SalesOrderHeader WITH (UPDLOCK, HOLDLOCK)), 71946);

    INSERT INTO SalesLT.SalesOrderHeader (
        SalesOrderID, RevisionNumber, OrderDate, DueDate, ShipDate, Status, OnlineOrderFlag,
        PurchaseOrderNumber, AccountNumber, CustomerID, ShipToAddressID, BillToAddressID,
        ShipMethod, CreditCardApprovalCode, SubTotal, TaxAmt, Freight, Comment, rowguid, ModifiedDate
    )
    OUTPUT INSERTED.SalesOrderID INTO @NewHeaders (SalesOrderID)
    SELECT
        @NextOrderId + n.Seq,
        1,
        @Now,
        DATEADD(DAY, 7, @Now),
        DATEADD(DAY, 2, @Now),
        1,
        1,
        LEFT(N'PO-' + @BatchTag + N'-' + CAST(n.Seq AS NVARCHAR(10)), 25),
        N'10-4020-000001',
        c.CustomerID,
        a.AddressID,
        a.AddressID,
        N'CARGO TRANSPORT 5',
        LEFT('DEMO' + CAST(n.Seq AS VARCHAR(10)), 15),
        p.ListPrice * (1 + (n.Seq % 5)),
        ROUND((p.ListPrice * (1 + (n.Seq % 5))) * 0.08, 2),
        15.00,
        N'[DEMO-SEED] ' + @BatchTag,
        NEWID(),
        @Now
    FROM @Nums n
    JOIN @NewCustomers c ON c.Seq = n.Seq
    JOIN @NewAddresses a ON a.Seq = n.Seq
    JOIN @Products p ON p.Seq = ((n.Seq - 1) % @ProductCount) + 1
    ORDER BY n.Seq;
    SET @InsHdr = @@ROWCOUNT;

    -- 4. SalesLT.SalesOrderDetail
    INSERT INTO SalesLT.SalesOrderDetail (
        SalesOrderID, OrderQty, ProductID, UnitPrice, UnitPriceDiscount, rowguid, ModifiedDate
    )
    SELECT
        h.SalesOrderID,
        1 + (h.Seq % 5),
        p.ProductID,
        p.ListPrice,
        0.00,
        NEWID(),
        @Now
    FROM @NewHeaders h
    JOIN @Products p ON p.Seq = ((h.Seq - 1) % @ProductCount) + 1
    ORDER BY h.Seq;
    SET @InsDtl = @@ROWCOUNT;

    -- 5. SalesLT.SalesOrderHeaderEnlarged (CDC enabled; supply all NOT NULL non-computed columns explicitly)
    INSERT INTO SalesLT.SalesOrderHeaderEnlarged (
        RevisionNumber, OrderDate, DueDate, ShipDate, Status, OnlineOrderFlag,
        PurchaseOrderNumber, AccountNumber, CustomerID, SalesPersonID, TerritoryID,
        BillToAddressID, ShipToAddressID, ShipMethodID, CreditCardID, CreditCardApprovalCode,
        CurrencyRateID, SubTotal, TaxAmt, Freight, Comment, rowguid, ModifiedDate
    )
    OUTPUT INSERTED.SalesOrderID INTO @NewEnlargedHeaders (SalesOrderID)
    SELECT
        1,
        @Now,
        DATEADD(DAY, 7, @Now),
        DATEADD(DAY, 2, @Now),
        1,
        1,
        LEFT(N'PO-' + @BatchTag + N'-' + CAST(n.Seq AS NVARCHAR(10)), 25),
        N'10-4020-000001',
        c.CustomerID,
        NULL,
        1,
        a.AddressID,
        a.AddressID,
        5,
        NULL,
        LEFT('DEMO' + CAST(n.Seq AS VARCHAR(10)), 15),
        NULL,
        p.ListPrice * (1 + (n.Seq % 5)),
        ROUND((p.ListPrice * (1 + (n.Seq % 5))) * 0.08, 2),
        15.00,
        LEFT(N'[DEMO-SEED] ' + @BatchTag, 128),
        NEWID(),
        @Now
    FROM @Nums n
    JOIN @NewCustomers c ON c.Seq = n.Seq
    JOIN @NewAddresses a ON a.Seq = n.Seq
    JOIN @Products p ON p.Seq = ((n.Seq - 1) % @ProductCount) + 1
    ORDER BY n.Seq;
    SET @InsEHdr = @@ROWCOUNT;

    -- 6. SalesLT.SalesOrderDetailEnlarged (CDC enabled; supply all NOT NULL non-computed columns explicitly)
    INSERT INTO SalesLT.SalesOrderDetailEnlarged (
        SalesOrderID, CarrierTrackingNumber, OrderQty, ProductID,
        UnitPrice, UnitPriceDiscount, rowguid, ModifiedDate
    )
    SELECT
        h.SalesOrderID,
        LEFT(N'DEMO-' + @BatchTag + N'-' + CAST(h.Seq AS NVARCHAR(10)), 25),
        1 + (h.Seq % 5),
        p.ProductID,
        p.ListPrice,
        0.00,
        NEWID(),
        @Now
    FROM @NewEnlargedHeaders h
    JOIN @Products p ON p.Seq = ((h.Seq - 1) % @ProductCount) + 1
    ORDER BY h.Seq;
    SET @InsEDtl = @@ROWCOUNT;
END;

-- ============================================================================
-- PHASE 2: UPDATES (prefer previously seeded rows; fall back to any seeded rows)
-- ============================================================================
IF @UpdateCount > 0
BEGIN
    ;WITH TargetAddr AS (
        SELECT TOP (@UpdateCount) a.AddressID, a.PostalCode, a.ModifiedDate
        FROM SalesLT.Address a
        WHERE a.AddressLine2 = N'[DEMO-SEED]'
        ORDER BY
            CASE WHEN EXISTS (SELECT 1 FROM @NewAddresses na WHERE na.AddressID = a.AddressID) THEN 1 ELSE 0 END,
            a.AddressID ASC
    )
    UPDATE TargetAddr
    SET PostalCode   = LEFT(CAST(90000 + ABS(CHECKSUM(NEWID())) % 9999 AS NVARCHAR(15)), 15),
        ModifiedDate = @Now;
    SET @UpdAddr = @@ROWCOUNT;

    ;WITH TargetCust AS (
        SELECT TOP (@UpdateCount) c.CustomerID, c.CompanyName, c.Phone, c.ModifiedDate
        FROM SalesLT.Customer c
        WHERE c.CompanyName LIKE N'[[]DEMO-SEED]%'
        ORDER BY
            CASE WHEN EXISTS (SELECT 1 FROM @NewCustomers nc WHERE nc.CustomerID = c.CustomerID) THEN 1 ELSE 0 END,
            c.CustomerID ASC
    )
    UPDATE TargetCust
    SET CompanyName  = LEFT(N'[DEMO-SEED] upd ' + @BatchTag, 128),
        Phone        = LEFT(N'555-99' + RIGHT(N'00' + CAST(ABS(CHECKSUM(NEWID())) % 100 AS NVARCHAR(10)), 2), 25),
        ModifiedDate = @Now;
    SET @UpdCust = @@ROWCOUNT;

    ;WITH TargetHdr AS (
        SELECT TOP (@UpdateCount) h.SalesOrderID, h.RevisionNumber, h.Status, h.Freight, h.Comment, h.ModifiedDate
        FROM SalesLT.SalesOrderHeader h
        WHERE h.Comment LIKE N'[[]DEMO-SEED]%'
        ORDER BY
            CASE WHEN EXISTS (SELECT 1 FROM @NewHeaders nh WHERE nh.SalesOrderID = h.SalesOrderID) THEN 1 ELSE 0 END,
            h.SalesOrderID ASC
    )
    UPDATE TargetHdr
    SET RevisionNumber = CASE WHEN RevisionNumber >= 250 THEN 1 ELSE RevisionNumber + 1 END,
        Status         = (Status % 5) + 1,
        Freight        = Freight + 1.25,
        Comment        = N'[DEMO-SEED] upd ' + @BatchTag,
        ModifiedDate   = @Now;
    SET @UpdHdr = @@ROWCOUNT;

    ;WITH TargetDtl AS (
        SELECT TOP (@UpdateCount) d.SalesOrderID, d.SalesOrderDetailID, d.OrderQty, d.ModifiedDate
        FROM SalesLT.SalesOrderDetail d
        WHERE EXISTS (
            SELECT 1 FROM SalesLT.SalesOrderHeader h
            WHERE h.SalesOrderID = d.SalesOrderID
              AND h.Comment LIKE N'[[]DEMO-SEED]%'
        )
        ORDER BY
            CASE WHEN EXISTS (SELECT 1 FROM @NewHeaders nh WHERE nh.SalesOrderID = d.SalesOrderID) THEN 1 ELSE 0 END,
            d.SalesOrderDetailID ASC
    )
    UPDATE TargetDtl
    SET OrderQty     = (OrderQty % 20) + 1,
        ModifiedDate = @Now;
    SET @UpdDtl = @@ROWCOUNT;

    ;WITH TargetEHdr AS (
        SELECT TOP (@UpdateCount) h.SalesOrderID, h.RevisionNumber, h.Status, h.Freight, h.Comment, h.ModifiedDate
        FROM SalesLT.SalesOrderHeaderEnlarged h
        WHERE h.Comment LIKE N'[[]DEMO-SEED]%'
        ORDER BY
            CASE WHEN EXISTS (SELECT 1 FROM @NewEnlargedHeaders nh WHERE nh.SalesOrderID = h.SalesOrderID) THEN 1 ELSE 0 END,
            h.SalesOrderID ASC
    )
    UPDATE TargetEHdr
    SET RevisionNumber = CASE WHEN RevisionNumber >= 250 THEN 1 ELSE RevisionNumber + 1 END,
        Status         = (Status % 5) + 1,
        Freight        = Freight + 1.25,
        Comment        = LEFT(N'[DEMO-SEED] upd ' + @BatchTag, 128),
        ModifiedDate   = @Now;
    SET @UpdEHdr = @@ROWCOUNT;

    ;WITH TargetEDtl AS (
        SELECT TOP (@UpdateCount) d.SalesOrderID, d.SalesOrderDetailID, d.OrderQty, d.UnitPrice, d.ModifiedDate
        FROM SalesLT.SalesOrderDetailEnlarged d
        WHERE d.CarrierTrackingNumber LIKE N'DEMO-%'
        ORDER BY
            CASE WHEN EXISTS (SELECT 1 FROM @NewEnlargedHeaders nh WHERE nh.SalesOrderID = d.SalesOrderID) THEN 1 ELSE 0 END,
            d.SalesOrderDetailID ASC
    )
    UPDATE TargetEDtl
    SET OrderQty     = (OrderQty % 20) + 1,
        UnitPrice    = UnitPrice + 0.50,
        ModifiedDate = @Now;
    SET @UpdEDtl = @@ROWCOUNT;
END;

-- ============================================================================
-- PHASE 3: DELETES (only older [DEMO-SEED] rows NOT inserted in this tick)
-- ============================================================================
IF @DeleteCount > 0
BEGIN
    -- 1. SalesLT.SalesOrderDetail (older seeded lines whose header is not from this tick)
    ;WITH DelDtl AS (
        SELECT TOP (@DeleteCount) d.SalesOrderID, d.SalesOrderDetailID
        FROM SalesLT.SalesOrderDetail d
        WHERE EXISTS (
            SELECT 1 FROM SalesLT.SalesOrderHeader h
            WHERE h.SalesOrderID = d.SalesOrderID
              AND h.Comment LIKE N'[[]DEMO-SEED]%'
        )
          AND NOT EXISTS (SELECT 1 FROM @NewHeaders nh WHERE nh.SalesOrderID = d.SalesOrderID)
        ORDER BY d.SalesOrderID ASC, d.SalesOrderDetailID ASC
    )
    DELETE FROM DelDtl;
    SET @DelDtl = @@ROWCOUNT;

    -- 2. SalesLT.SalesOrderHeader (child detail rows cascade automatically; count cascaded deletes too)
    DECLARE @DelHdrIds TABLE (SalesOrderID INT NOT NULL PRIMARY KEY);
    ;WITH DelHdr AS (
        SELECT TOP (@DeleteCount) h.SalesOrderID
        FROM SalesLT.SalesOrderHeader h
        WHERE h.Comment LIKE N'[[]DEMO-SEED]%'
          AND NOT EXISTS (SELECT 1 FROM @NewHeaders nh WHERE nh.SalesOrderID = h.SalesOrderID)
        ORDER BY h.SalesOrderID ASC
    )
    INSERT INTO @DelHdrIds (SalesOrderID)
    SELECT SalesOrderID FROM DelHdr;

    DELETE d
    FROM SalesLT.SalesOrderDetail d
    JOIN @DelHdrIds ids ON ids.SalesOrderID = d.SalesOrderID;
    SET @DelDtl = @DelDtl + @@ROWCOUNT;

    DELETE h
    FROM SalesLT.SalesOrderHeader h
    JOIN @DelHdrIds ids ON ids.SalesOrderID = h.SalesOrderID;
    SET @DelHdr = @@ROWCOUNT;

    -- 3. SalesLT.Customer (older unreferenced seeded customers)
    ;WITH DelCust AS (
        SELECT TOP (@DeleteCount) c.CustomerID
        FROM SalesLT.Customer c
        WHERE c.CompanyName LIKE N'[[]DEMO-SEED]%'
          AND NOT EXISTS (SELECT 1 FROM @NewCustomers nc WHERE nc.CustomerID = c.CustomerID)
          AND NOT EXISTS (SELECT 1 FROM SalesLT.SalesOrderHeader h WHERE h.CustomerID = c.CustomerID)
          AND NOT EXISTS (SELECT 1 FROM SalesLT.CustomerAddress ca WHERE ca.CustomerID = c.CustomerID)
        ORDER BY c.CustomerID ASC
    )
    DELETE FROM DelCust;
    SET @DelCust = @@ROWCOUNT;

    -- 4. SalesLT.Address (older unreferenced seeded addresses)
    ;WITH DelAddr AS (
        SELECT TOP (@DeleteCount) a.AddressID
        FROM SalesLT.Address a
        WHERE a.AddressLine2 = N'[DEMO-SEED]'
          AND NOT EXISTS (SELECT 1 FROM @NewAddresses na WHERE na.AddressID = a.AddressID)
          AND NOT EXISTS (
              SELECT 1 FROM SalesLT.SalesOrderHeader h
              WHERE h.BillToAddressID = a.AddressID OR h.ShipToAddressID = a.AddressID
          )
          AND NOT EXISTS (SELECT 1 FROM SalesLT.CustomerAddress ca WHERE ca.AddressID = a.AddressID)
        ORDER BY a.AddressID ASC
    )
    DELETE FROM DelAddr;
    SET @DelAddr = @@ROWCOUNT;

    -- 5. SalesLT.SalesOrderDetailEnlarged (older seeded lines not belonging to this tick's headers)
    ;WITH DelEDtl AS (
        SELECT TOP (@DeleteCount) d.SalesOrderID, d.SalesOrderDetailID
        FROM SalesLT.SalesOrderDetailEnlarged d
        WHERE d.CarrierTrackingNumber LIKE N'DEMO-%'
          AND NOT EXISTS (SELECT 1 FROM @NewEnlargedHeaders nh WHERE nh.SalesOrderID = d.SalesOrderID)
        ORDER BY d.SalesOrderID ASC, d.SalesOrderDetailID ASC
    )
    DELETE FROM DelEDtl;
    SET @DelEDtl = @@ROWCOUNT;

    -- 6. SalesLT.SalesOrderHeaderEnlarged (delete any remaining detail lines for target headers first)
    DECLARE @DelEHdrIds TABLE (SalesOrderID INT NOT NULL PRIMARY KEY);
    ;WITH DelEHdr AS (
        SELECT TOP (@DeleteCount) h.SalesOrderID
        FROM SalesLT.SalesOrderHeaderEnlarged h
        WHERE h.Comment LIKE N'[[]DEMO-SEED]%'
          AND NOT EXISTS (SELECT 1 FROM @NewEnlargedHeaders nh WHERE nh.SalesOrderID = h.SalesOrderID)
        ORDER BY h.SalesOrderID ASC
    )
    INSERT INTO @DelEHdrIds (SalesOrderID)
    SELECT SalesOrderID FROM DelEHdr;

    DELETE d
    FROM SalesLT.SalesOrderDetailEnlarged d
    JOIN @DelEHdrIds ids ON ids.SalesOrderID = d.SalesOrderID;
    SET @DelEDtl = @DelEDtl + @@ROWCOUNT;

    DELETE h
    FROM SalesLT.SalesOrderHeaderEnlarged h
    JOIN @DelEHdrIds ids ON ids.SalesOrderID = h.SalesOrderID;
    SET @DelEHdr = @@ROWCOUNT;
END;

COMMIT TRANSACTION;

UPDATE @Summary SET Inserted = @InsAddr, Updated = @UpdAddr, Deleted = @DelAddr WHERE Seq = 1;
UPDATE @Summary SET Inserted = @InsCust, Updated = @UpdCust, Deleted = @DelCust WHERE Seq = 2;
UPDATE @Summary SET Inserted = @InsHdr,  Updated = @UpdHdr,  Deleted = @DelHdr  WHERE Seq = 3;
UPDATE @Summary SET Inserted = @InsDtl,  Updated = @UpdDtl,  Deleted = @DelDtl  WHERE Seq = 4;
UPDATE @Summary SET Inserted = @InsEHdr, Updated = @UpdEHdr, Deleted = @DelEHdr WHERE Seq = 5;
UPDATE @Summary SET Inserted = @InsEDtl, Updated = @UpdEDtl, Deleted = @DelEDtl WHERE Seq = 6;

SELECT TableName, Inserted, Updated, Deleted
FROM @Summary
ORDER BY Seq;
