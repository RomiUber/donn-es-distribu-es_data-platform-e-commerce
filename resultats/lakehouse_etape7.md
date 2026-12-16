# Étape 7 : résultats du lakehouse

Exécution locale sur les données du générateur : graine 42, échelle 0.1. Spark 3.5.3, Java 17 et Delta Lake 3.3.2, mode `local[2]`.

| Jeu | Bronze | Silver | Rejets | Réconciliation |
|---|---:|---:|---:|---|
| Clients | 10 000 | 10 000 | 0 | OK |
| Produits | 1 000 | 1 000 | 0 | OK |
| Interactions | 505 000 | 497 250 | 7 750 | OK |
| Commandes | 50 500 | 49 750 | 750 | OK |
| Lignes de commande | 87 598 | 87 165 | 433 | OK |
| Paiements | 50 500 | 49 502 | 998 | OK |

Pour chaque jeu, Bronze = Silver + rejets. Les rejets comprennent les réémissions et les lignes qui échouent aux règles appliquées ; ils ne sont pas nécessairement égaux au nombre d'anomalies injectées.

Trois tables Gold ont été écrites et lues. Exemple : pour le 3 octobre 2026, `ventes_journalieres` contient 684 commandes payées et un chiffre d'affaires de 108 897,93. Ce chiffre reflète les règles documentées du pipeline et ne constitue pas encore une validation indépendante exhaustive.

Versionnement : la table `silver/clients` a été mise à jour sans changer la valeur métier d'un client, ce qui a créé la version 1 après la version 0. La lecture explicite de la version 0 a retrouvé `Nantes` pour `U000001`, comme la version courante. L'exécution et les choix de périmètre sont détaillés dans le README du lakehouse.
