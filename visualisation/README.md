# Étape 14 — Application de visualisation

L'application Streamlit regroupe trois pages :

- **Tableau de bord** : chiffre d'affaires, commandes et popularité à partir d'un parcours Gold historique choisi. La sélection des dates s'applique aux ventes et aux commandes ; la popularité couvre toute la période.
- **Exploration du lakehouse** : sélection d'un parcours, d'une couche et d'une table Delta, avec un aperçu limité et le nombre total de lignes. Les parcours historique, export des bases, streaming initial et streaming contrôlé restent distincts.
- **Streaming et qualité** : commandes et paiements contrôlés, états du rapprochement et rejets de l'étape 11. Un paiement contrôlé peut avoir le statut métier `echoue`.

La lecture utilise `deltalake` et le journal Delta pour sélectionner les fichiers actifs, puis DuckDB pour les requêtes locales. Les aperçus ne chargent qu'un nombre limité de lignes ; les comptages portent sur la table entière. Certaines fonctionnalités Delta avancées peuvent ne pas être prises en charge par la version du lecteur : une erreur s'affiche au lieu de lire directement les fichiers Parquet. Les montants n'ont pas de devise explicitée dans les données du projet.

## Installation et lancement

Depuis PowerShell à la racine du projet, avec Python et l'accès à Internet pour installer les dépendances :

```powershell
python -m pip install -r visualisation/requirements.txt
python -m streamlit run visualisation/application.py --server.address 127.0.0.1 --server.port 8502
```

Ouvrir ensuite **http://localhost:8502**. Pour arrêter l'application, revenir dans le terminal et appuyer sur `Ctrl+C`. Le port 8502 est distinct de l'interface Cassandra Kassandra, qui utilise 8501. Si le port est occupé, choisir un autre numéro dans la commande.

Autre lancement sous Windows, depuis la racine : `./visualisation/lancer.ps1`. Ce script utilise le lecteur installé dans `donnees_dependances_visualisation/` s'il existe, ainsi que les autres dépendances accessibles par Python.

Les tables Delta doivent déjà exister dans `donnees_lakehouse/`, `donnees_streaming/` ou `donnees_streaming_etape11/`. L'application ne lance ni ne remplace les traitements Spark. Elle affiche les données disponibles localement même lorsque Spark est arrêté. Les résultats streaming ne changent que lorsque le producteur et les traitements correspondants fonctionnent. Le bouton **Actualiser les données** relit les tables ; le cache est également limité à 15 secondes et tient compte de la version Delta.

Les tables historiques et streaming ne sont pas automatiquement fusionnées : aucune somme entre parcours n'est effectuée. Les données, les checkpoints et le dossier de dépendances locales sont ignorés par Git ; le code, lui, peut être versionné.

## Vérification

```powershell
python -m unittest discover -s tests -p test_visualisation.py
```

Ce test crée une table Delta temporaire, la remplace puis vérifie que l'application lit bien la version active plutôt que les fichiers Parquet obsolètes.
