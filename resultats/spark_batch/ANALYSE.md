# Étape 8 : Spark Batch et optimisation

## Protocole

Données Silver de l'étape 7 : graine 42, échelle générée 0.1. Deux volumes d'interactions : 248 775 (sélection déterministe par hash) et 497 250 lignes. Dimension produits : 1 000 lignes. Le scénario skew remplace la clé produit d'environ 40 % des interactions par `PRODUIT_CHAUD` : 198 945 lignes sur 497 250 ; les données initiales ne sont pas nécessairement uniformes. Les résultats sont comparés intégralement entre variantes appliquées aux mêmes données.

Spark 3.5.3, Java 17, Delta Lake 3.3.2, Docker Desktop/WSL2, `local[2]`, huit partitions de shuffle, AQE et broadcast automatique désactivés pour rendre les stratégies explicites. Docker annonçait 12 CPU et 8 163 368 960 octets de mémoire ; ces valeurs concernent l'environnement Docker, pas une mesure de ressources exclusivement réservées à Spark. CockroachDB était également actif. Trois répétitions par variante, dans une même application et dans un ordre fixe : le démarrage de Spark n'est pas inclus dans les temps. Les DataFrames sont reconstruits à chaque répétition pour éviter la réutilisation des sorties de shuffle de la même requête.

La durée est le temps mural autour de l'action `collect()`. Les fichiers `plans_physiques.txt` et `resultats.json` contiennent les plans, les trois durées et les métriques par répétition. Les octets de shuffle ci-dessous sont les octets écrits par répétition d'après le journal Spark, et les durées sont des médianes de trois essais.

## Résultats observés

| Comparaison | Médiane | Shuffle écrit par essai |
|---|---:|---:|
| Jointure de référence, 248 775 lignes | 3,210 s | 1 041 729 octets |
| Jointure broadcast, 248 775 lignes | 3,156 s | 889 octets |
| Jointure de référence, 497 250 lignes | 3,298 s | 2 066 455 octets |
| Jointure broadcast, 497 250 lignes | 2,360 s | 888 octets |
| Agrégation, données initiales | 1,331 s | 2 052 776 octets |
| Agrégation, données déséquilibrées | 1,506 s | 1 550 718 octets |
| Agrégation déséquilibrée, avec salage | 1,722 s | 3 318 836 octets |

Les plans montrent `SortMergeJoin` pour la référence et `BroadcastHashJoin` pour la variante optimisée. Le broadcast réduit nettement le shuffle mesuré dans cet essai, mais les durées individuelles varient et la petite dimension tient en mémoire : le résultat ne s'applique pas automatiquement à une dimension volumineuse.

Le salage répartit la clé chaude en huit sous-clés avant une deuxième agrégation. Ici, il augmente le shuffle et la médiane de durée : l'expérience ne démontre donc pas une amélioration. Les métriques de durée des tâches dans le JSON mélangent les différents stages et ne suffisent pas à caractériser isolément la répartition des partitions ; un examen détaillé par stage dans Spark UI reste utile. Les résultats du salage et de la référence sont identiques.

Les trois tables Gold ont été recalculées en Spark SQL : zéro différence dans les deux sens pour chacune. Cela vérifie la cohérence avec les règles choisies sur les données Silver, sans prouver que ces règles couvrent toutes les anomalies métier.

## Complément à l'étape 12 : tâches par stage

Le journal Spark de l'exécution a été analysé de nouveau : [stages_skew.json](stages_skew.json) conserve les tâches réussies par stage réellement soumis, par groupe de jobs et par tentative, ainsi que l'empreinte SHA-256 du journal. Les valeurs suivantes concernent uniquement la **troisième répétition**, à titre d'exemple ; elles ne sont pas représentatives de toutes les répétitions :

| Groupe | Stage | Tâches | Médiane des tâches | Maximum | Shuffle lu |
|---|---:|---:|---:|---:|---:|
| Données initiales | 115 | 8 | 38 ms | 47 ms | 2 052 776 octets |
| Déséquilibre sans salage | 127 | 8 | 46,5 ms | 186 ms | 1 550 718 octets |
| Déséquilibre avec salage, première agrégation | 141 | 8 | 86,5 ms | 102 ms | 3 253 095 octets |
| Déséquilibre avec salage, seconde agrégation | 142 | 8 | 14,5 ms | 24 ms | 65 741 octets |

Le stage 127 présente une tâche plus lente que les autres dans cette répétition. Les stages salés effectuent deux agrégations et ne sont donc pas directement interchangeables avec ce seul stage. Ces observations complètent les temps de bout en bout ; elles ne démontrent ni la cause exacte de l'écart de durée ni un gain global du salage. Les 50 tâches Delta de lecture des métadonnées apparaissent aussi dans le JSON séparément des stages de calcul.

Pour reproduire l'extraction sur le journal local conservé :

```powershell
python traitements/batch/analyser_stages.py donnees_lakehouse/spark_eventlogs/run_1797426473307342108/local-1797426475085
```

## Limites

La répétition dans une même session, l'ordre fixe, le cache du système, la contention d'autres services et les ressources locales peuvent influencer les durées. Le test ne démontre pas une scalabilité sur cluster. Spark UI a été rendu accessible sur le port local 4040 et son API a répondu pendant un traitement ; aucune capture de l'interface ni analyse complète stage par stage n'a été conservée. Les deux débits streaming et le test de résilience du sujet restent à réaliser aux étapes suivantes. Les journaux détaillés sont locaux et peuvent être recréés par la commande du README.
