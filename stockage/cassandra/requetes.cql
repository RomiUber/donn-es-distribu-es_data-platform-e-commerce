CONSISTENCY ONE;
SELECT * FROM ecommerce.interactions_par_client
WHERE user_id = 'U008936' AND jour = '2026-10-01' LIMIT 20;
SELECT * FROM ecommerce.interactions_par_produit
WHERE product_id = 'P00123' AND jour = '2026-10-01' LIMIT 20;
SELECT * FROM ecommerce.interactions_par_client
WHERE user_id = 'U008936' AND jour = '2026-10-01'
AND event_ts >= '2026-10-01T00:00:00Z'
AND event_ts < '2026-10-02T00:00:00Z' LIMIT 20;
