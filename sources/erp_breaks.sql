-- Three changes nobody announced.
EXEC sp_rename 'erp.suppliers', 'vendors';
GO
CREATE TABLE erp.stores_backup AS SELECT store_id, region FROM erp.stores;
GO
ALTER TABLE erp.stores DROP COLUMN region;
GO
ALTER TABLE erp.products ADD carbon_kg decimal(8,2) NULL;
GO
UPDATE erp.products SET carbon_kg = 12.40, modified_at = '2026-01-07T08:00:00' WHERE product_id IN ('P0003', 'P0040');
GO
INSERT INTO erp.stock_movements VALUES (50402, 'ST001', 'P0003', 'Sale', -1, '2026-01-07T09:00:00');
