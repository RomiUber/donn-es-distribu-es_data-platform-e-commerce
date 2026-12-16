# Étape 3 — Génération et découverte des données

## Génération réalisée

Commande exécutée depuis la racine du projet :

```powershell
python generer_donnees_projet.py --echelle 0.1
```

Les données sont dans `donnees_brutes/`, exclu de Git. La graine par défaut est 42. La période indiquée dans le résumé va du 1er octobre au 30 novembre 2026. La génération a duré environ 10,9 secondes dans cet environnement ; cette durée n'est pas un benchmark.

| Fichier observé | Lignes | Rôle |
|---|---:|---|
| `clients.csv` | 10 000 | Référentiel des clients |
| `produits.csv` | 1 000 | Référentiel des produits |
| `interactions.csv` | 505 000 | Événements de navigation et d'achat, doublons compris |
| `commandes.csv` | 50 500 | Commandes, doublons compris |
| `lignes_commande.csv` | 87 598 | Produits et quantités de chaque commande |
| `paiements.csv` | 50 500 | Paiements, doublons compris |
| `_resume.json` | — | Paramètres, volumes et anomalies injectées annoncés par le générateur |

Le README du kit évoque `interactions/part-*.csv`, mais cette exécution a produit un fichier unique `interactions.csv`. Les futurs scripts devront utiliser les fichiers réellement générés et tenir compte du format choisi.

## Relations entre les fichiers

- `user_id` relie clients, interactions et commandes.
- `product_id` relie produits, interactions et lignes de commande.
- `order_id` relie commandes, lignes de commande, paiements et événements d'achat.
- `event_id` identifie une interaction et `payment_id` identifie un paiement ; ils seront utiles pour détecter les doublons.
- `event_ts` correspond au temps de l'événement ; `ingestion_ts` permet d'étudier son retard d'arrivée.

Les données incluent volontairement des anomalies : les relations ne seront donc pas toutes valides dans les fichiers bruts. Une valeur vide n'est pas forcément invalide : par exemple, `order_id` n'est pas attendu pour toute interaction de navigation.

## Anomalies indiquées par le générateur

| Type | Interactions | Commandes | Paiements |
|---|---:|---:|---:|
| Doublons injectés | 5 000 | 500 | 500 |
| Enregistrements invalides injectés | 2 500 | 250 | 250 |

Le résumé indique également 9 885 interactions tardives. Les paramètres par défaut sont `tardifs=0.02`, `doublons=0.01` et `invalides=0.005` : l'exécution par défaut ne représente donc pas des données entièrement exemptes d'anomalies. Les catégories peuvent se chevaucher ; ne pas additionner ces nombres comme s'il s'agissait nécessairement de lignes distinctes.

Un comptage des identifiants répétés a retrouvé 5 000 doublons d'`event_id`, 500 d'`order_id` et 500 de `payment_id`. Ce contrôle est limité : il ne valide pas encore toutes les règles de qualité ni les relations entre les tables. Les contrôles détaillés seront implémentés dans Silver.

## Examiner les données dans PowerShell

```powershell
Get-Content donnees_brutes/_resume.json
Import-Csv donnees_brutes/clients.csv | Select-Object -First 5
Import-Csv donnees_brutes/produits.csv | Select-Object -First 5
Import-Csv donnees_brutes/commandes.csv | Select-Object -First 5
```

Pour les autres fichiers, remplacer le nom après `donnees_brutes/`. Les fichiers d'interactions peuvent être volumineux : préférer une lecture limitée plutôt que de les afficher en entier.

## Suite

Définir les requêtes à servir et les clés Cassandra, puis charger et interroger les interactions. Les anomalies seront contrôlées avant leur utilisation dans les couches fiables.
