# Étape 10 — Export des bases vers le lakehouse

Extraction locale `20261216T145451Z_68e1b98e`, à partir des données synthétiques à l'échelle 0.1. Cassandra et CockroachDB fonctionnaient chacune sur un nœud.

| Table | Lignes parcourues ou comptées dans la source | Lignes Bronze | Clés distinctes | Différences CSV–Bronze |
|---|---:|---:|---:|---:|
| Cassandra — interactions par client | 498 738 parcourues | 498 738 | 498 738 | 0 |
| CockroachDB — commandes | 49 750 comptées | 49 750 | 49 750 | 0 |
| CockroachDB — lignes de commande | 87 165 comptées | 87 165 | 87 165 | 0 |
| CockroachDB — paiements | 49 502 comptés | 49 502 | 49 502 | 0 |

Les trois comptages CockroachDB et les exports ont été effectués dans la même transaction de lecture. Pour Cassandra, le nombre est celui des lignes parcourues pendant l'export ; un `COUNT` indépendant a expiré. Les contrôles CSV–Bronze comparent les colonnes exportées dans les deux sens, et les empreintes des fichiers ont été vérifiées avant ingestion. Ce ne sont pas des preuves d'un instantané Cassandra transactionnel ou de l'absence de changements simultanés pendant le parcours.

Le pipeline Silver/Gold a été exécuté dans un dossier distinct en utilisant ces exports pour les interactions, commandes, lignes et paiements, et les CSV du générateur pour les référentiels. Pour les interactions, 498 738 lignes Bronze ont donné 497 250 lignes Silver et 1 488 rejets. Les autres tables exportées ont été conservées en Silver avec les mêmes volumes. Les trois indicateurs Gold ont été recalculés en Spark SQL : zéro différence dans les deux sens pour chacun.

Les données chargées initialement dans les bases avaient déjà fait l'objet de filtres et déduplications ; les exports ne représentent donc pas toutes les données brutes du générateur. Les exports sont manuels et les captures des deux bases ne sont pas synchronisées. La fusion avec le streaming reste à réaliser.
