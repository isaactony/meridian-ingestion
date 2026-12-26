-- One row per source. This is all the pipeline knows about them.
INSERT INTO ctl.sources
    (source_name, source_type, source_object, load_type, key_columns, watermark_column, overlap_minutes, target_table, on_new_column, enabled)
SELECT v.*
FROM (VALUES
    ('erp_suppliers',            'warehouse', 'erp.suppliers',            'full',        'supplier_id',             NULL,          0,  'erp_suppliers',            'add', 1),
    ('erp_stores',               'warehouse', 'erp.stores',               'full',        'store_id',                NULL,          0,  'erp_stores',               'add', 1),
    ('erp_products',             'warehouse', 'erp.products',             'incremental', 'product_id',              'modified_at', 60, 'erp_products',             'add', 1),
    ('erp_purchase_orders',      'warehouse', 'erp.purchase_orders',      'incremental', 'po_id',                   'modified_at', 60, 'erp_purchase_orders',      'add', 1),
    ('erp_purchase_order_lines', 'warehouse', 'erp.purchase_order_lines', 'incremental', 'po_id,line_number',       'modified_at', 60, 'erp_purchase_order_lines', 'add', 1),
    ('erp_stock_movements',      'warehouse', 'erp.stock_movements',      'incremental', 'movement_id',             'modified_at', 60, 'erp_stock_movements',      'add', 1),
    ('shop_customers',           'files',     'customers*.csv',           'incremental', 'customer_id',             NULL,          5,  'shop_customers',           'add', 1),
    ('shop_orders',              'files',     'orders*.csv',              'incremental', 'order_id',                NULL,          5,  'shop_orders',              'add', 1),
    ('shop_order_lines',         'files',     'order_lines*.csv',         'incremental', 'order_id,line_number',    NULL,          5,  'shop_order_lines',         'add', 1),
    ('exchange_rates',           'http',      'https://raw.githubusercontent.com/isaactony/meridian-ingestion/{{REF}}/data/http/exchange_rates.json',
                                                                          'full',        'rate_date,currency',      NULL,          0,  'exchange_rates',           'add', 1)
) AS v (source_name, source_type, source_object, load_type, key_columns, watermark_column, overlap_minutes, target_table, on_new_column, enabled)
WHERE NOT EXISTS (SELECT 1 FROM ctl.sources AS s WHERE s.source_name = v.source_name);
