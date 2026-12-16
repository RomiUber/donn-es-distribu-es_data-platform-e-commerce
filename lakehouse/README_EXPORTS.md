# Étape 10 — Exports des bases vers le lakehouse

## Sources et principe

Ce parcours crée un nouvel export dans `donnees_exports_sources/<extraction_id>/`, puis quatre tables Delta dans `donnees_lakehouse/bronze_bases/<table>/<extraction_id>/` :

| Source | Table exportée | Destination Bronze |
|---|---|---|
| Cassandra | `ecommerce.interactions_par_client` | `cassandra_interactions` |
| CockroachDB | `ecommerce.commandes` | `cockroachdb_commandes` |
| CockroachDB | `ecommerce.lignes_commande` | `cockroachdb_lignes_commande` |
| CockroachDB | `ecommerce.paiements` | `cockroachdb_paiements` |

Seule la table Cassandra par client est utilisée comme source pour éviter d'exporter deux copies des mêmes interactions. Les référentiels clients et produits restent les fichiers CSV du générateur ; ils ne sont pas présents dans ces deux bases. Les tables des bases ont déjà subi certains filtrages et déduplications au chargement : ces exports reflètent leur contenu, et ne remplacent pas les données d'origine du générateur, qui restent conservées en Bronze historique.

L'extraction Cassandra est paginée, avec cohérence `ONE`, et compte les lignes parcourues. Elle n'est pas une photographie transactionnelle : si des écritures ont lieu pendant l'export, le résultat peut refléter plusieurs instants ; la source doit être stabilisée pour une comparaison fiable. Un `COUNT` global a expiré sur le nœud local : le nombre parcouru n'est pas un comptage indépendant. Les trois tables CockroachDB sont lues dans une même transaction SQL, avec un comptage pour chaque table ; leur capture n'est pas synchronisée avec celle de Cassandra. Les horodatages Cassandra naïfs du pilote sont interprétés en UTC.

Le manifeste JSON contient l'identifiant d'extraction, les tables sources, la période d'extraction, les volumes et l'empreinte SHA-256 de chaque fichier. L'ingestion Spark vérifie l'empreinte, les colonnes, les volumes, l'unicité des clés et l'égalité des contenus CSV/Delta dans les deux sens. Les tables Bronze contiennent les valeurs exportées en texte et des métadonnées de provenance. Elles sont créées dans un chemin propre à l'extraction, sans écraser celles déjà présentes.

## Reproduire l'extraction

Prérequis : données chargées dans les deux bases, conteneurs Cassandra et CockroachDB démarrés, Python avec `psycopg` 3, Docker Desktop, et accès Maven pour Spark. À la racine du projet :

```powershell
python lakehouse/exporter_bases.py
```

La commande affiche `EXPORT_TERMINE` et le dossier créé. Seul un dossier contenant `manifest.json` correspond à un export arrivé au bout. Pour utiliser le dernier export terminé :

```powershell
$export = Get-ChildItem donnees_exports_sources -Directory | Where-Object { Test-Path (Join-Path $_.FullName 'manifest.json') } | Sort-Object Name -Descending | Select-Object -First 1
$extraction = $export.Name
docker compose -f infrastructure/docker/compose.lakehouse.yml run --rm spark --master 'local[2]' --packages io.delta:delta-spark_2.12:3.3.2 /projet/lakehouse/ingestion_bases.py --export "/projet/donnees_exports_sources/$extraction"
```

L'ingestion refuse d'écraser une table de la même extraction. Pour recommencer après un échec partiel, créer une nouvelle extraction ; ne pas effacer d'autres résultats sans les avoir vérifiés. Les fichiers générés sont ignorés par Git.

## Produire Silver et Gold depuis ces exports

Cette commande lit les quatre tables `bronze_bases` pour l'extraction sélectionnée, les clients et produits depuis les CSV historiques, et crée un nouveau parcours sous `donnees_lakehouse/depuis_bases/<extraction_id>/` :

```powershell
docker compose -f infrastructure/docker/compose.lakehouse.yml run --rm spark --master 'local[2]' --packages io.delta:delta-spark_2.12:3.3.2 /projet/lakehouse/pipeline.py --bronze-bases /projet/donnees_lakehouse/bronze_bases --extraction-id $extraction --sortie "/projet/donnees_lakehouse/depuis_bases/$extraction"
```

La réexécution de cette dernière commande pour le même identifiant remplace logiquement ses tables Delta et crée de nouvelles versions. Elle ne modifie pas les tables du parcours historique original. Vérification des indicateurs de ce parcours :

```powershell
docker compose -f infrastructure/docker/compose.lakehouse.yml run --rm spark --master 'local[2]' --packages io.delta:delta-spark_2.12:3.3.2 /projet/traitements/batch/verifier_indicateurs.py --base "/projet/donnees_lakehouse/depuis_bases/$extraction"
```

Les exports sont batch, déclenchés manuellement ; il n'y a pas de CDC ni d'automatisation continue. La comparaison et la fusion de cet historique avec le flux Kafka restent à construire. Les résultats d'un essai figurent dans [resultats/exports_bases/ANALYSE.md](../resultats/exports_bases/ANALYSE.md).
