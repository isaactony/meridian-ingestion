-- Adding a table to the platform. The pipeline is not touched.
INSERT INTO ctl.sources
    (source_name, source_type, source_object, load_type, key_columns, watermark_column, overlap_minutes, target_table, on_new_column, enabled)
VALUES
    ('erp_promotions', 'warehouse', 'erp.promotions', 'incremental', 'promotion_id', 'modified_at', 60, 'erp_promotions', 'add', 1);
