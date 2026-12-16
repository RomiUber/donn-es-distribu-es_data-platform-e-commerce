# Étape 1 — Préparation du projet

## Objectif

Préparer un environnement reproductible pour le projet individuel Real-Time E-Commerce Data Platform. Le README fourni explique l'utilisation du générateur de données et reste la référence pour celui-ci.

## Outils constatés

- Python 3.13, avec numpy, pandas et pyarrow disponibles dans l'environnement courant.
- Docker et Docker Compose sont installés. L'accès au moteur Docker n'a pas pu être vérifié : accès refusé depuis l'environnement de travail.
- Java 21 est installé. La compatibilité des versions retenues pour Spark et ses connecteurs sera vérifiée lors de leur configuration.
- Git est installé. Le dossier ne contient pas encore de dépôt Git propre : Git détecte un dépôt parent dans le profil utilisateur et refuse son utilisation pour une raison de propriété.

## Vérifications à effectuer sur votre machine

Dans un terminal ouvert à la racine du projet :

```powershell
python --version
docker --version
docker compose version
docker info
git --version
```

Pour créer un dépôt Git distinct dans ce dossier, exécuter `git init` à sa racine lorsque l'accès à la création du dossier `.git` est disponible. Ne pas modifier la configuration de sécurité du dépôt parent pour ce projet. Aucun dépôt distant n'est configuré à ce stade.

## Étapes suivantes

1. Dessiner et justifier l'architecture.
2. Générer un premier jeu de données réduit avec le script fourni.
3. Créer progressivement les dossiers et configurations nécessaires aux composants retenus.

Les données générées, les fichiers temporaires et les fichiers `.env` sont exclus par `.gitignore`. Vérifier le contenu à versionner avant chaque commit et ne jamais y inclure de secret.

## Organisation du projet

Le générateur et les documents du kit restent à la racine. Les dossiers suivants contiennent chacun un README qui précise leur rôle :

```text
architecture/               Diagrammes et décisions techniques
infrastructure/docker/      Configuration Docker Compose
infrastructure/kubernetes/  Configuration Kubernetes
stockage/cassandra/         Schémas et requêtes Cassandra
stockage/cockroachdb/       Schémas et transactions CockroachDB
ingestion/kafka/            Topics et ingestion Kafka
traitements/batch/          Traitements Spark batch
traitements/streaming/      Traitements en continu
lakehouse/bronze/           Données brutes : code et schémas
lakehouse/silver/           Nettoyage et qualité : code et schémas
lakehouse/gold/             Indicateurs et tables analytiques
features/                   Bonus Feast facultatif
tests/                      Tests de fonctionnement et de qualité
experimentations/           Protocoles et scripts de mesure
resultats/                  Preuves et résultats légers
rapport/                    Rapport et illustrations
```

Ces dossiers préparent le travail : ils ne contiennent pas encore les implémentations ni les configurations de la plateforme.
