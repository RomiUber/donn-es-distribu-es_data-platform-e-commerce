# Traitements batch

Traitements Spark de l'historique, indicateurs, plans d'exécution et optimisations.

## Indicateurs

Le pipeline `lakehouse/pipeline.py` calcule le chiffre d'affaires des commandes `payee` associées à au moins un paiement `valide`, le nombre de commandes Silver par jour et le nombre d'interactions Silver par produit. Le filtre d'existence évite de multiplier une commande si plusieurs paiements valides existent. Les événements réémis sont écartés dans Silver. Les limites des règles métier et des sources sont documentées dans `lakehouse/README.md`.

Le script `verifier_indicateurs.py` recalcule ces tables avec Spark SQL et compare les lignes dans les deux sens. `benchmark.py` compare une jointure sort-merge avec une jointure broadcast, puis une agrégation sur données initiales, données déséquilibrées et données déséquilibrées avec salage. Les résultats des variantes comparées doivent être identiques.

## Exécution

Depuis la racine du projet, après avoir créé les tables Silver et Gold à l'étape 7 :

```powershell
docker compose -f infrastructure/docker/compose.lakehouse.yml run --rm --service-ports spark --master 'local[2]' --packages io.delta:delta-spark_2.12:3.3.2 /projet/traitements/batch/benchmark.py
docker compose -f infrastructure/docker/compose.lakehouse.yml run --rm spark --master 'local[2]' --packages io.delta:delta-spark_2.12:3.3.2 /projet/traitements/batch/verifier_indicateurs.py
```

Pendant la première commande, ouvrir http://localhost:4040 pour voir Spark UI (jobs, stages et SQL). L'interface s'arrête avec l'application. Les plans et métriques sont écrits dans `resultats/spark_batch/` ; les journaux d'événements détaillés sont générés sous `donnees_lakehouse/spark_eventlogs/` et ne sont pas versionnés.

Les plans physiques proviennent de `queryExecution.executedPlan` et montrent les opérateurs de `explain()` : `SortMergeJoin`, `BroadcastHashJoin` et `Exchange`. Une transformation construit un plan sans le lancer ; `collect()` est l'action chronométrée. Les `Exchange` matérialisent les redistributions, et le broadcast diffuse la petite table des produits. Les octets de shuffle agrègent les lectures ou écritures des tâches du groupe de jobs, et les durées des tâches mélangent plusieurs stages : elles ne constituent pas une distribution par partition unique.

Voir [analyse des résultats](../../resultats/spark_batch/ANALYSE.md) pour le protocole, les mesures et leurs limites.

Le script `analyser_stages.py` complète ces résultats à partir du journal d'événements Spark : il regroupe les tâches réussies par stage effectivement soumis et conserve les durées et octets de shuffle par tâche. La commande et les limites sont dans l'analyse des résultats.
