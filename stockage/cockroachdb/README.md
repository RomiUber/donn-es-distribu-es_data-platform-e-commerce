# CockroachDB

Schémas SQL, chargement des commandes et paiements, transactions et démonstration de rollback.

## Modèle

- `commandes` : clé primaire `order_id`, montant positif ou nul, statut contrôlé et client requis.
- `lignes_commande` : clé `(order_id, numero_ligne)` et clé étrangère vers la commande. Le numéro de ligne est attribué dans l'ordre du fichier ; le générateur ne fournit pas d'identifiant de ligne.
- `paiements` : clé primaire `payment_id`, référence obligatoire et unique vers une commande, ce qui impose au plus un paiement par commande.

Les clés étrangères garantissent qu'une ligne ou un paiement chargé référence une commande. La base n'impose pas qu'une commande ait obligatoirement un paiement ni la concordance des montants ; le chargement effectue ce dernier contrôle. Les clients et produits sont validés à partir des fichiers du générateur, sans tables de référence SQL. La vérification complète du total des lignes, des statuts et des autres règles métier reste à réaliser ultérieurement.

## Lancement et chargement

Prérequis : Docker Desktop, Python avec `pandas` et `psycopg` version 3, données de l'étape 3. Depuis la racine du projet :

```powershell
docker compose -f infrastructure/docker/compose.cockroachdb.yml up -d
docker compose -f infrastructure/docker/compose.cockroachdb.yml exec -T cockroachdb ./cockroach sql --insecure --host=localhost:26257 --file=/projet/schema.sql
python stockage/cockroachdb/charger_donnees.py
docker compose -f infrastructure/docker/compose.cockroachdb.yml exec -T cockroachdb ./cockroach sql --insecure --host=localhost:26257 --database=ecommerce -f /projet/requetes.sql
docker compose -f infrastructure/docker/compose.cockroachdb.yml exec -T cockroachdb ./cockroach sql --insecure --host=localhost:26257 --database=ecommerce -f /projet/rollback.sql
```

Après le démarrage, attendre que le service accepte les connexions SQL. Un avertissement Docker relatif à Cassandra ou Kassandra comme « orphelins » peut apparaître, car les fichiers Compose partagent le même nom de projet ; ne pas utiliser `--remove-orphans` ici, pour préserver ces services.

Le chargeur écarte les identifiants réémis (première ligne conservée) et vérifie les champs et références utiles, le montant du paiement et sa chronologie. Les rejets et le bilan sont dans `donnees_brutes/cockroach_prepare/`, non versionné. `ON CONFLICT DO NOTHING` facilite la reprise du même jeu, mais ne met pas à jour les lignes existantes et peut masquer un conflit de données différentes : cette procédure est destinée au chargement initial du jeu fixe. Les nombres « soumis » doivent être comparés aux nombres stockés.

La transaction `rollback.sql` insère une commande et un paiement, puis annule les deux opérations ; les deux comptes finaux doivent valoir zéro. Ces identifiants `DEMO_*` sont réservés au test.

## Consulter la base

La console d'administration locale est accessible sur http://localhost:8080. Le terminal SQL est disponible par :

```powershell
docker compose -f infrastructure/docker/compose.cockroachdb.yml exec cockroachdb ./cockroach sql --insecure --host=localhost:26257 --database=ecommerce
```

Par exemple : `SELECT * FROM commandes LIMIT 10;` puis `\q` pour quitter. Pour arrêter le service sans supprimer son volume :

```powershell
docker compose -f infrastructure/docker/compose.cockroachdb.yml down
```

La configuration utilise un seul nœud, sans chiffrement ni authentification, avec ports publiés uniquement sur `127.0.0.1`. Elle est réservée au développement local et ne démontre pas la tolérance aux pannes. Le cluster à trois nœuds prévu pour cette démonstration reste à réaliser. Résultats : [cockroachdb_chargement.md](../../resultats/cockroachdb_chargement.md).
