-- Développement local : une seule réplique, sans haute disponibilité.
CREATE KEYSPACE IF NOT EXISTS ecommerce
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

CREATE TABLE IF NOT EXISTS ecommerce.interactions_par_client (
    user_id text, jour date, event_ts timestamp, event_id text,
    product_id text, session_id text, event_type text,
    ingestion_ts timestamp, order_id text,
    PRIMARY KEY ((user_id, jour), event_ts, event_id)
) WITH CLUSTERING ORDER BY (event_ts DESC, event_id ASC);

CREATE TABLE IF NOT EXISTS ecommerce.interactions_par_produit (
    product_id text, jour date, event_ts timestamp, event_id text,
    user_id text, session_id text, event_type text,
    ingestion_ts timestamp, order_id text,
    PRIMARY KEY ((product_id, jour), event_ts, event_id)
) WITH CLUSTERING ORDER BY (event_ts DESC, event_id ASC);
