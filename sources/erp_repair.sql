-- The purchasing team puts the table name and the column back.
EXEC sp_rename 'erp.vendors', 'suppliers';
GO
ALTER TABLE erp.stores ADD region varchar(50) NULL;
GO
UPDATE s SET region = b.region FROM erp.stores AS s JOIN erp.stores_backup AS b ON b.store_id = s.store_id;
