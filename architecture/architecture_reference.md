# Architecture de référence

## Objectif et état

Cette proposition sert de base à la réalisation et à la revue d'architecture. Les composants et garanties ci-dessous sont des choix de conception à mettre en œuvre et à vérifier ; ils ne constituent pas encore des résultats d'exécution.

## Diagramme fonctionnel

```mermaid
flowchart TD
    G[Générateur de données] --> C[Cassandra : interactions]
    G --> CR[CockroachDB : commandes et paiements]
    G --> K[Kafka : événements]

    C --> B[Bronze : données brutes]
    CR --> B
    B --> SB[Spark Batch]
    K --> SS[Spark Structured Streaming]
    K -. Archivage à mettre en place .-> B

    SB --> S[Silver : données nettoyées]
    SS --> S
    S --> GO[Gold : indicateurs métier]
    GO --> R[Requêtes et résultats]
```

[Voir l'image de l'architecture actuellement réalisée](diagramme_architecture.svg). Elle distingue les parcours batch et streaming et précise les liens qui restent à construire ; le diagramme ci-dessus représente la proposition initiale.

Le générateur historique fourni produit aussi des fichiers locaux : ils pourront être chargés dans les bases puis exportés vers Bronze. Les modalités précises de chargement, d'export et de rejeu seront documentées lors de leur implémentation. Le flux Kafka est consommé directement par Spark Streaming. Pour permettre son rejeu au-delà de la rétention Kafka, prévoir également son archivage brut en Bronze et tester ce parcours ; une lecture directe de Kafka seule ne fournit pas cet archivage.

Docker Compose héberge les services locaux. Kubernetes est un environnement d'exécution pour l'essai Spark ou les configurations fournies, pas une couche de transformation. CDC n'est pas obligatoire.

## Rôle des composants et choix initiaux

| Composant | Rôle prévu | Justification et limite à examiner |
|---|---|---|
| Générateur Python | Produire données historiques et événements synthétiques cohérents | Fourni avec le sujet ; graine et échelle à conserver pour les comparaisons. |
| Cassandra | Stocker et consulter les interactions | Modèle orienté requêtes, adapté à une répartition par clés ; les clés populaires peuvent créer des points chauds. |
| CockroachDB | Stocker commandes et paiements | SQL et transactions pour préserver les relations métier ; démontrer l'atomicité et les contraintes effectivement configurées. |
| Kafka | Transporter les événements | Topics partitionnés, rétention et reprise par offsets ; les garanties finales dépendent aussi du producteur, du consommateur et de la destination. |
| Spark Batch | Traiter l'historique | DataFrames, SQL et plans d'exécution pour les agrégations et comparaisons de performance. |
| Spark Structured Streaming | Traiter les flux | Même écosystème Spark pour fenêtres, watermark et checkpoints ; un seul moteur de streaming est requis. |
| Delta Lake | Format de table versionné envisagé pour le lakehouse | Versionnement et lecture historique ; vérifier la compatibilité effective avec les versions Spark et Java choisies. |
| Docker Compose | Environnement local reproductible | Services activés par étapes pour limiter la consommation de ressources ; une instance locale seule ne démontre pas la haute disponibilité. |

## Flux et couches

1. **Historique :** générer les données avec une graine fixe, charger les sources, puis exporter leurs données et métadonnées vers Bronze. Spark Batch alimente Silver et Gold.
2. **Continu :** publier dans les topics Kafka et consommer directement le flux avec Spark. Conserver un flux brut rejouable en Bronze, et alimenter Silver puis Gold. Définir les frontières et identifiants pour éviter les doubles comptes entre historique et flux.
3. **Bronze :** conserver les données brutes et les informations de provenance et d'ingestion. Choisir les partitions et les modalités de conservation au moment de l'implémentation.
4. **Silver :** typer, valider, dédupliquer et enrichir ; isoler les rejets avec leur motif. Les règles et clés de déduplication dépendent du type de données.
5. **Gold :** produire des agrégats métier, dont le chiffre d'affaires des commandes payées, le nombre de commandes et la popularité des produits.

La concordance entre les résultats batch et streaming devra être définie et vérifiée pour un même périmètre temporel. Un rejeu peut nécessiter un traitement idempotent : ce comportement doit être démontré.

## Partitionnement initial à étudier

- **Cassandra :** construire les tables à partir des requêtes d'historique utilisateur et d'interactions par produit ou période. Étudier une clé combinant identifiant et tranche temporelle pour limiter la taille des partitions ; mesurer l'effet des clés populaires.
- **Kafka :** le générateur utilise `user_id` pour `clicks` et `order_id` pour `orders` et `payments`. Ce choix favorise l'ordre par clé au sein d'une partition d'un topic ; il ne garantit pas un ordre global ni un ordre commun entre topics. Mesurer le déséquilibre et justifier le nombre de partitions.
- **Lakehouse :** étudier des partitions temporelles selon les requêtes et les volumes. Éviter les partitions trop fines et les petits fichiers ; confirmer le choix par les mesures.
- **Spark :** examiner les partitions et les shuffles dans Spark UI, puis comparer une stratégie de correction du skew à une référence en vérifiant l'équivalence des résultats.

## Réplication, cohérence et pannes

- **Cassandra :** la réplication et le niveau de cohérence des lectures et écritures doivent être configurés et expliqués ensemble. Leur effet dépend de la topologie et du nombre de répliques accessibles ; il faut mesurer le comportement du montage retenu.
- **CockroachDB :** la réplication des données et le consensus permettent de coordonner les répliques. La disponibilité des écritures dépend notamment de la présence du quorum pour les données concernées. Démontrer les transactions et le comportement de la topologie choisie.
- **CAP :** en présence d'une partition réseau, expliquer pour chaque opération les compromis entre cohérence et disponibilité en tenant compte de la configuration réelle. Ne pas attribuer une seule étiquette simplifiée à toute la plateforme.
- **Kafka :** documenter le nombre de courtiers, la réplication, les acknowledgements et la rétention ; un courtier unique facilite le développement mais ne démontre pas la tolérance à sa panne.
- **Traitement :** conserver checkpoints et offsets, puis tester une interruption et une reprise. La reprise n'établit pas à elle seule une garantie de bout en bout : vérifier aussi les écritures, doublons et pertes.

Le sujet attend un cluster de trois nœuds pour la base utilisée dans la démonstration de tolérance aux pannes. Choix provisoire : CockroachDB à trois nœuds pour cet essai, sous réserve des ressources disponibles ; Cassandra et les autres services pourront être locaux à un seul nœud si cette limite est clairement indiquée. Décrire le protocole et vérifier le comportement observé, sans confondre reprise après redémarrage et haute disponibilité.

## Décisions à confirmer avant l'implémentation

1. Vérifier l'accès au moteur Docker et les ressources disponibles.
2. Fixer des versions compatibles de Spark, Delta Lake, Java et du connecteur Kafka.
3. Définir les schémas, points d'entrée et sorties exacts de chaque pipeline.
4. Choisir le support de stockage physique et la conservation des données et checkpoints.
5. Définir une stratégie concrète d'archivage des événements Kafka en Bronze et de rejeu.
6. Choisir une topologie de trois nœuds réalisable pour le test de panne et consigner les limites.
