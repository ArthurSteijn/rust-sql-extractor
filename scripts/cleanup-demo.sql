-- Cleanup script for rows created by scripts/seed-demo.sql / scripts/seed-demo.ps1.
-- Removes ONLY rows marked with [DEMO-SEED] / DEMO- in FK-safe order inside a transaction.

SET NOCOUNT ON;
SET XACT_ABORT ON;

DECLARE @DelAddr INT = 0;
DECLARE @DelCust INT = 0;
DECLARE @DelHdr  INT = 0;
DECLARE @DelDtl  INT = 0;
DECLARE @DelEHdr INT = 0;
DECLARE @DelEDtl INT = 0;

BEGIN TRANSACTION;

-- 1. SalesLT.SalesOrderDetail (children of seeded SalesOrderHeader rows)
DELETE d
FROM SalesLT.SalesOrderDetail d
JOIN SalesLT.SalesOrderHeader h ON h.SalesOrderID = d.SalesOrderID
WHERE h.Comment LIKE N'[[]DEMO-SEED]%';
SET @DelDtl = @@ROWCOUNT;

-- 2. SalesLT.SalesOrderHeader
DELETE FROM SalesLT.SalesOrderHeader
WHERE Comment LIKE N'[[]DEMO-SEED]%';
SET @DelHdr = @@ROWCOUNT;

-- 3. SalesLT.Customer (unreferenced seeded customers)
DELETE c
FROM SalesLT.Customer c
WHERE c.CompanyName LIKE N'[[]DEMO-SEED]%'
  AND NOT EXISTS (SELECT 1 FROM SalesLT.SalesOrderHeader h WHERE h.CustomerID = c.CustomerID)
  AND NOT EXISTS (SELECT 1 FROM SalesLT.CustomerAddress ca WHERE ca.CustomerID = c.CustomerID);
SET @DelCust = @@ROWCOUNT;

-- 4. SalesLT.Address (unreferenced seeded addresses)
DELETE a
FROM SalesLT.Address a
WHERE a.AddressLine2 = N'[DEMO-SEED]'
  AND NOT EXISTS (
      SELECT 1 FROM SalesLT.SalesOrderHeader h
      WHERE h.BillToAddressID = a.AddressID OR h.ShipToAddressID = a.AddressID
  )
  AND NOT EXISTS (SELECT 1 FROM SalesLT.CustomerAddress ca WHERE ca.AddressID = a.AddressID);
SET @DelAddr = @@ROWCOUNT;

-- 5. SalesLT.SalesOrderDetailEnlarged
DELETE d
FROM SalesLT.SalesOrderDetailEnlarged d
WHERE d.CarrierTrackingNumber LIKE N'DEMO-%'
   OR EXISTS (
       SELECT 1 FROM SalesLT.SalesOrderHeaderEnlarged h
       WHERE h.SalesOrderID = d.SalesOrderID
         AND h.Comment LIKE N'[[]DEMO-SEED]%'
   );
SET @DelEDtl = @@ROWCOUNT;

-- 6. SalesLT.SalesOrderHeaderEnlarged
DELETE FROM SalesLT.SalesOrderHeaderEnlarged
WHERE Comment LIKE N'[[]DEMO-SEED]%';
SET @DelEHdr = @@ROWCOUNT;

COMMIT TRANSACTION;

SELECT TableName, Deleted
FROM (VALUES
    (1, N'SalesLT.Address',                  @DelAddr),
    (2, N'SalesLT.Customer',                 @DelCust),
    (3, N'SalesLT.SalesOrderHeader',         @DelHdr),
    (4, N'SalesLT.SalesOrderDetail',         @DelDtl),
    (5, N'SalesLT.SalesOrderHeaderEnlarged', @DelEHdr),
    (6, N'SalesLT.SalesOrderDetailEnlarged', @DelEDtl)
) AS v(Seq, TableName, Deleted)
ORDER BY Seq;
