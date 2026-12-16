# Chargement CockroachDB local

Configuration : CockroachDB v26.2.12, un nœud Docker, données synthétiques graine 42 et échelle 0.1.

| Table | Lignes lues | Doublons écartés | Rejets | Lignes présentes en base |
|---|---:|---:|---:|---:|
| Commandes | 50 500 | 500 | 250 | 49 750 |
| Lignes de commande | 87 598 | — | 433 | 87 165 |
| Paiements | 50 500 | 500 | 498 | 49 502 |

Les rejets des lignes et paiements peuvent provenir d'une commande elle-même écartée. Les catégories ne représentent pas uniquement les anomalies initialement injectées. Les rejets sont conservés localement dans `donnees_brutes/cockroach_prepare/`.

Contrôles SQL : zéro paiement sans commande et zéro paiement dont le montant diffère de sa commande. La démonstration de rollback a inséré temporairement une commande et un paiement, puis annulé la transaction ; les deux comptes après rollback sont égaux à zéro.

Ces contrôles ne valident pas encore toutes les règles métier. Le test sur un nœud ne prouve pas la tolérance aux pannes d'un cluster.
