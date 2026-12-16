-- Identifiants réservés à cette démonstration ; aucune donnée ne subsiste.
BEGIN;
INSERT INTO commandes VALUES ('DEMO_ROLLBACK', 'DEMO_CLIENT', 10.00, 'payee', '2026-10-01 10:00:00', 1);
INSERT INTO paiements VALUES ('DEMO_PAY_ROLLBACK', 'DEMO_ROLLBACK', 10.00, 'valide', 'carte', '2026-10-01 10:01:00');
ROLLBACK;
SELECT count(*) AS commandes_apres_rollback FROM commandes WHERE order_id = 'DEMO_ROLLBACK';
SELECT count(*) AS paiements_apres_rollback FROM paiements WHERE payment_id = 'DEMO_PAY_ROLLBACK';
