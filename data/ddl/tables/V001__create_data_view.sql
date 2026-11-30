-- TODO: nome della tabella e colonne come nel contratto della output port data_view.
CREATE TABLE IF NOT EXISTS ${env.databases.data}.data_view (
    dl_id        STRING    COMMENT 'Chiave surrogata',
    dl_event_tms TIMESTAMP COMMENT 'Ora evento: colonna watermark di default del dq-framework'
)
USING iceberg
PARTITIONED BY (days(dl_event_tms))
TBLPROPERTIES ('format-version' = '2');
