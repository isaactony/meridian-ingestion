-- What happens in the purchasing system on 6 January.
UPDATE erp.products SET unit_cost = unit_cost * 1.04, modified_at = '2026-01-06T09:15:00' WHERE product_id IN ('P0003', 'P0040', 'P0077', 'P0151', 'P0202');
GO
UPDATE erp.purchase_orders SET status = 'Received', modified_at = '2026-01-06T10:30:00' WHERE status = 'Open' AND po_id % 3 = 0;
GO
INSERT INTO erp.purchase_orders VALUES (3001, 'SUP004', 'ST002', '2026-01-06', 'Open', '2026-01-06T11:00:00'), (3002, 'SUP017', 'ST009', '2026-01-06', 'Open', '2026-01-06T11:20:00');
GO
INSERT INTO erp.purchase_order_lines VALUES (3001, 1, 'P0040', 60, 21.50, '2026-01-06T11:00:00'), (3001, 2, 'P0112', 24, 48.00, '2026-01-06T11:00:00'), (3002, 1, 'P0202', 12, 95.10, '2026-01-06T11:20:00');
GO
INSERT INTO erp.stock_movements
SELECT 50000 + value, CONCAT('ST', RIGHT(CONCAT('000', 1 + value % 16), 3)), CONCAT('P', RIGHT(CONCAT('0000', 1 + value * 7 % 336), 4)),
       'Sale', -1 - value % 5, DATEADD(minute, value, '2026-01-06T08:00:00')
FROM GENERATE_SERIES(1, 400);
GO
-- This one was saved late: its time lies before the last movement that was already loaded.
INSERT INTO erp.stock_movements VALUES (50401, 'ST005', 'P0009', 'Count', -2, '2026-01-05T21:35:00');
GO
DELETE FROM erp.suppliers WHERE supplier_id = 'SUP040';
GO
INSERT INTO erp.suppliers VALUES ('SUP041', 'Lighthouse Trading', 'Ireland', 9);
