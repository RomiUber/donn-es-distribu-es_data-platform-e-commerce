# Chargement Cassandra local

## Configuration et données

- Cassandra 4.1, un seul nœud Docker, facteur de réplication 1, cohérence ONE.
- Génération : graine 42, échelle 0.1 ; préparation : 505 000 lignes lues, 503 722 préparées et 1 278 rejetées pour clés ou dates.
- Les deux tables ont chacune reçu 503 722 lignes selon `cqlsh COPY`, sans ligne ignorée, avec un processus et un débit cible de 2 000 lignes/s. Ces nombres comptent les réémissions et ne représentent pas nécessairement le nombre de lignes distinctes stockées.

## Contrôle effectué

Les requêtes du fichier `stockage/cassandra/requetes.cql` ont renvoyé deux événements pour le client `U008936` le 1er octobre 2026 et sept événements pour le produit `P00123` ce jour-là. L'événement `E000000001` est présent dans les deux tables, avec l'horodatage `2026-10-01 00:01:31 UTC`, conforme à la première ligne du fichier source. Les résultats sont triés par heure décroissante. Le filtre horaire sur le jour a renvoyé les deux événements du client.

Ce contrôle porte sur des exemples ; il ne démontre pas une correspondance exhaustive entre les deux tables, ni la validité métier de tous les événements. Le traitement complet des anomalies reste à réaliser en Silver.

## Incident et correction

Un import avec la concurrence automatique a causé des expirations d'écriture. Après redémarrage du service, une concurrence limitée a permis de terminer les imports. Le contrôle a ensuite révélé que, sans `DATETIMEFORMAT`, les timestamps avaient été importés à minuit. Les deux tables ont été vidées puis rechargées avec un format explicite, et les exemples ont été vérifiés à nouveau. L'hypothèse de fuseau UTC est documentée dans le guide Cassandra.

Cette exécution locale ne démontre pas de réplication multi-nœuds ni de tolérance aux pannes ; les durées observées ne constituent pas un benchmark comparatif.
