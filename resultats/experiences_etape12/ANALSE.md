# Étape 12 — Expériences de performance

## Conditions de l'essai

Le 16 décembre 2026, une copie isolée du pipeline de l'étape 9 a été exécutée avec Kafka 3.9.1 (un courtier, trois partitions par topic), Spark 3.5.3 et Delta 3.3.2, `local[2]`, quatre partitions de shuffle, intervalle de déclenchement de 10 s et watermark de deux minutes. Elle utilise ses propres topics, tables et checkpoints. Elle ne contient pas le traitement supplémentaire de l'étape 11.

Docker indiquait 12 CPU et 8 163 368 960 octets de mémoire disponibles pour l'ensemble de l'environnement, pas exclusivement pour Spark. Les services Spark des étapes 9 et 11, Kafka, Cassandra et CockroachDB étaient également actifs. Une observation ponctuelle pendant l'essai a montré de la contention ; ce n'est pas une mesure d'utilisation moyenne. L'échauffement et les quatre scénarios ont été lancés successivement dans une même application Spark. Le producteur émettait aussi des commandes et paiements. Après chaque scénario, tous ses clics étaient attendus en Bronze, suivis d'une pause de 15 s ; les traitements Silver et Gold pouvaient rester en cours. Les états Spark n'ont pas été remis à zéro entre les scénarios.

Les détails, graines, horaires et journaux du producteur sont dans [20261216T154615Z.json](20261216T154615Z.json). Le [protocole reproductible](../../traitements/streaming/EXPERIENCES_ETAPE12.md) décrit les mesures. Une seule répétition et l'ordre fixe ne permettent pas de conclure à une capacité maximale, à une performance en régime permanent, ni à une différence statistiquement établie.

## Comparaison des clics envoyés vers Bronze

La latence va de `ts_envoi` au commit Delta Bronze. Le retard maximal est le nombre maximal de clics de l'essai envoyés mais non encore présents dans un commit Bronze. Le temps de rattrapage va du dernier envoi au dernier commit Bronze de l'essai. Les horloges sont supposées cohérentes.

| Scénario | Clics attendus et archivés | Débit de publication observé* | Latence médiane | Latence p95 | Retard maximal | Rattrapage |
|---|---:|---:|---:|---:|---:|---:|
| Normal, cible 10 clics/s | 200 | 10,46 clics/s | 69,67 s | 78,27 s | 200 clics | 63,20 s |
| Normal, cible 20 clics/s | 400 | 20,98 clics/s | 86,82 s | 95,40 s | 400 clics | 85,33 s |
| Pic, cible progressive de 10 à 95 clics/s | 1 050 | 54,82 clics/s en moyenne | 65,83 s | 74,84 s | 1 050 clics | 60,71 s |
| Skew, cible 20 clics/s | 400 | 20,98 clics/s | 84,70 s | 93,26 s | 400 clics | 83,19 s |

\* Débit estimé entre le premier et le dernier horodatage d'envoi : les envois sont groupés par seconde, ce qui le rend légèrement supérieur à la cible. Le générateur indique avoir terminé les scénarios en 20 s chacun. Aucun identifiant ou couple partition-offset en double n'a été observé pour les clics de ces essais. Le retard final de chaque essai en Bronze est nul après rattrapage.

Le débit calculé entre le premier envoi et le dernier commit Bronze est respectivement de 2,43, 3,83, 13,15 et 3,91 clics/s. Il comprend l'envoi et le rattrapage et ne doit pas être interprété comme une capacité soutenue de Spark. Les médianes de Bronze au pic sont plus basses que celles de l'essai à 20 clics/s : une répétition, le groupement des commits, l'état des autres requêtes et la contention ne permettent pas d'en déduire qu'un pic accélère le système.

Le scénario skew concentre 150 clics sur 400, soit 37,5 %, sur `P00042`, contre aucun dans l'essai normal à 20 clics/s. Les clés Kafka utilisées pour les clics sont les identifiants clients : les répartitions de ce scénario, 138, 134 et 128 clics dans les trois partitions, ne mesurent pas la répartition des clés produit dans les tâches Spark. La concentration est démontrée ; son effet causal sur une partition Spark et sur la performance n'est pas démontré par cet essai.

## Silver et micro-lots

Tous les 2 150 clics, échauffement inclus, ont également été retrouvés avec un identifiant unique dans Silver. Les latences médianes publication-vers-commit Silver des quatre scénarios sont respectivement de 58,28 s, 64,44 s, 80,39 s et 65,35 s. Les p95 sont de 66,88 s, 100,00 s, 90,47 s et 100,31 s : voir [latences_silver.json](latences_silver.json). Silver et Bronze lisent Kafka indépendamment dans ce pipeline, donc Silver peut être visible avant Bronze.

Dans les rapports disponibles, les 10 micro-lots non vides de l'archive Kafka ont tous dépassé l'intervalle de 10 s demandé, avec une durée médiane de 44,40 s et un maximum de 87,39 s. Les rapports de progression ne sont pas garantis complets et les micro-lots peuvent contenir plusieurs scénarios : les totaux de [progres_spark.json](progres_spark.json) ne remplacent pas le contrôle des lignes Delta. La collecte disponible n'indique aucune ligne écartée par watermark, sans prouver qu'aucune ne l'a été sur l'ensemble d'une exécution.

La copie d'essai a été arrêtée après vérification de Bronze et Silver afin de libérer les ressources. À ce moment-là, les rapports Gold disponibles ne couvraient pas encore tous les clics Silver ; la fin du rattrapage et la fermeture de toutes les fenêtres Gold ne sont donc pas démontrées ici. Les tables et checkpoints d'essai sont conservés pour une reprise.

## Preuves batch

Les mesures et plans de l'étape 8 ont été conservés. Une extraction supplémentaire des tâches par stage, incluant la comparaison du scénario déséquilibré et du salage, figure dans [l'analyse batch](../spark_batch/ANALYSE.md) et [stages_skew.json](../spark_batch/stages_skew.json). Elle ne change pas la conclusion précédente : sur cet essai, le salage n'a pas réduit la durée totale médiane.
