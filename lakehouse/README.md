# Lakehouse local : Bronze, Silver et Gold

## Exécution

Prérequis : Docker Desktop, fichiers CSV de l'étape 3 dans `donnees_brutes/` et accès réseau au dépôt Maven pour télécharger les dépendances lors de chaque lancement. Depuis la racine du projet :

```powershell
docker compose -f infrastructure/docker/compose.lakehouse.yml run --rm spark
docker compose -f infrastructure/docker/compose.lakehouse.yml run --rm spark --master 'local[2]' --packages io.delta:delta-spark_2.12:3.3.2 /projet/lakehouse/verifier.py
```

Spark 3.5.3, Java 17 et Delta Lake 3.3.2 sont utilisés dans un conteneur local. Les tables sont écrites dans `donnees_lakehouse/`, ignoré par Git. Une exécution reprend les CSV et remplace logiquement les tables Delta ; leurs versions précédentes restent consultables tant que leurs fichiers sont conservés. Le script de vérification crée lui aussi une nouvelle version de `silver/clients` par une mise à jour sans changement métier, puis lit la version précédente. Ne pas supprimer les fichiers du journal Delta pour conserver cet historique.

## Organisation et règles

- **Bronze historique** : copie des six CSV du générateur sous forme de tables Delta, avec toutes les colonnes d'origine en texte, `_fichier_source` et `_date_ingestion`. Un parcours supplémentaire exporte Cassandra et CockroachDB vers `bronze_bases/`, puis peut alimenter Silver et Gold dans un dossier distinct ; voir [exports depuis les bases](README_EXPORTS.md). Le flux Kafka dispose également d'une archive Bronze séparée dans `donnees_streaming/` ; la réconciliation des parcours reste à faire.
- **Silver** : typage, contrôle des champs requis, dates, références, montants et types d'événements ; enrichissement des interactions avec la catégorie du produit. La déduplication par identifiant choisit de façon déterministe une ligne valide ; les autres lignes portant cet identifiant sont classées en rejet. Les lignes de commande n'ont pas d'identifiant fourni et ne sont pas dédupliquées.
- **Rejets** : tables Delta séparées par jeu ; les motifs distinguent une règle de validité non satisfaite et un identifiant réémis, sans détail sur chaque règle. Les rejets en cascade peuvent provenir d'une commande ou d'un référentiel écarté.
- **Gold** : `ventes_journalieres` compte les commandes de statut `payee` associées à au moins un paiement `valide` et additionne une fois leur montant ; `commandes_journalieres` compte toutes les commandes Silver ; `popularite_produits` compte tous les types d'interactions Silver par produit et catégorie.

Les horodatages naïfs du générateur sont interprétés en UTC. Les tables ne sont pas partitionnées physiquement pour cette première exécution de taille réduite ; un choix de partitionnement doit être justifié et mesuré lors des benchmarks. La cohérence entre montants de commande et somme des lignes, l'unicité d'un paiement par commande en présence de plusieurs identifiants de paiement, la validité exhaustive des règles métier et l'intégration continue restent à compléter. Aucune garantie de production ou de bout en bout n'est démontrée par ce pipeline batch local.

## Résultats

Les volumes, la réconciliation et la démonstration de lecture historique de l'exécution locale sont décrits dans [resultats/lakehouse_etape7.md](../resultats/lakehouse_etape7.md). Les requêtes d'optimisation, les plans d'exécution et les benchmarks seront traités dans l'étape Spark Batch.
