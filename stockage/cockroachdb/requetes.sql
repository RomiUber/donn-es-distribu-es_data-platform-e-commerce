SELECT (SELECT count(*) FROM commandes) AS commandes,
       (SELECT count(*) FROM lignes_commande) AS lignes,
       (SELECT count(*) FROM paiements) AS paiements;

SELECT count(*) AS paiements_sans_commande
FROM paiements p LEFT JOIN commandes c ON p.order_id = c.order_id
WHERE c.order_id IS NULL;

SELECT count(*) AS montants_incoherents
FROM paiements p JOIN commandes c ON p.order_id = c.order_id
WHERE p.montant <> c.montant;

SELECT c.order_id, c.user_id, c.montant, c.statut, p.payment_id, p.statut AS statut_paiement
FROM commandes c JOIN paiements p ON p.order_id = c.order_id
ORDER BY c.order_id LIMIT 10;
