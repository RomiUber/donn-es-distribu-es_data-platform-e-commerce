# Cassandra

Schémas CQL, chargement des interactions et requêtes de vérification.

## Requêtes et clés

| Requête | Table | Clé de partition | Tri |
|---|---|---|---|
| Historique d'un client un jour donné | `interactions_par_client` | `(user_id, jour)` | `event_ts` décroissant, puis `event_id` |
| Interactions d'un produit un jour donné | `interactions_par_produit` | `(product_id, jour)` | `event_ts` décroissant, puis `event_id` |

Pour plusieurs jours, l'application interroge chaque jour puis rassemble les résultats. `event_id` distingue les événements au même horodatage. Un produit très populaire peut néanmoins concentrer les écritures sur une partition quotidienne : il faut le mesurer et envisager des sous-partitions.

Les insertions sont des upserts sur la clé primaire complète : une réémission avec les mêmes champs de clé écrase la même ligne. `event_id` seul n'est pas unique globalement ; un changement de clé peut créer une autre ligne. Les écritures dans les deux tables sont indépendantes : leur cohérence en cas de panne doit être gérée par l'ingestion.

## Préparation et lancement local

Prérequis : données de l'étape 3, Docker Desktop opérationnel et terminal à la racine du projet. Les timestamps sans fuseau du générateur sont interprétés ici en UTC. Les lignes sans clé requise ou avec une date illisible sont conservées dans `rejets.csv`. Ce filtre technique ne remplace pas les contrôles métier de Silver : il ne vérifie notamment pas les références inconnues ni les types d'événements.

```powershell
python stockage/cassandra/preparer_interactions.py
docker compose -f infrastructure/docker/compose.cassandra.yml up -d
docker compose -f infrastructure/docker/compose.cassandra.yml logs -f cassandra
```

Attendre que Cassandra accepte les connexions CQL, puis quitter les logs avec Ctrl+C. Le premier démarrage peut prendre plusieurs minutes. Ensuite :

```powershell
docker compose -f infrastructure/docker/compose.cassandra.yml exec -T cassandra cqlsh -f /projet/schema.cql
docker compose -f infrastructure/docker/compose.cassandra.yml exec -T cassandra cqlsh -e "CONSISTENCY ONE; COPY ecommerce.interactions_par_client (user_id, product_id, jour, event_ts, event_id, session_id, event_type, ingestion_ts, order_id) FROM '/donnees/interactions.csv' WITH HEADER = TRUE AND NUMPROCESSES = 1 AND INGESTRATE = 2000 AND DATETIMEFORMAT = '%Y-%m-%dT%H:%M:%SZ';"
docker compose -f infrastructure/docker/compose.cassandra.yml exec -T cassandra cqlsh -e "CONSISTENCY ONE; COPY ecommerce.interactions_par_produit (user_id, product_id, jour, event_ts, event_id, session_id, event_type, ingestion_ts, order_id) FROM '/donnees/interactions.csv' WITH HEADER = TRUE AND NUMPROCESSES = 1 AND INGESTRATE = 2000 AND DATETIMEFORMAT = '%Y-%m-%dT%H:%M:%SZ';"
docker compose -f infrastructure/docker/compose.cassandra.yml exec -T cassandra cqlsh -f /projet/requetes.cql
```

Le chargement peut prendre du temps. Vérifier les nombres importés et les erreurs, puis conserver les résultats des requêtes. Les identifiants des exemples correspondent au jeu généré avec graine 42 et échelle 0.1 ; adaptez-les pour d'autres jeux.

Un premier essai avec le nombre automatique de processus a provoqué des expirations d'écriture sur le nœud local. Les options ci-dessus limitent la concurrence et le débit ; elles peuvent devoir être adaptées aux ressources disponibles. Rejouer les mêmes clés réécrit les lignes correspondantes, mais ne prouve pas l'absence de lignes manquantes : contrôler les résultats d'import.

Le format d'horodatage explicite est indispensable : un premier import sans cette option a ramené les heures à minuit. Il a fallu vider les tables concernées avant de les recharger, car l'horodatage fait partie de leur clé primaire.

Pour arrêter le service sans supprimer le volume :

```powershell
docker compose -f infrastructure/docker/compose.cassandra.yml down
```

## Garanties et limites

Cette configuration locale utilise un nœud, un facteur de réplication de 1 et le niveau de cohérence `ONE` pour les exemples. Elle ne démontre ni réplication multi-nœuds ni tolérance à la panne de Cassandra. Les données persistent dans un volume Docker après `down`. `SimpleStrategy` est réservée ici au développement local.

Le chargement local et les requêtes d'exemple ont été exécutés ; les résultats et leurs limites sont décrits dans [resultats/cassandra_chargement.md](../../resultats/cassandra_chargement.md).

## Interface web Kassandra

Pour démarrer Cassandra et son interface facultative depuis la racine du projet :

```powershell
docker compose -f infrastructure/docker/compose.cassandra.yml --profile interface up -d
```

Ouvrir http://localhost:8501. Le profil local `Projet ecommerce` a été créé pour cette installation : le sélectionner et se connecter. Sur une nouvelle installation, créer une connexion avec l'hôte `cassandra`, le port `9042` et le keyspace `ecommerce` ; laisser vides le nom d'utilisateur et le mot de passe. Le nom `cassandra` est le nom du service sur le réseau Docker ; `localhost` dans le conteneur de l'interface désigne ce conteneur lui-même. Cette instance locale n'utilise pas d'authentification Cassandra. Après connexion, explorer le keyspace `ecommerce` et ses tables ou exécuter les requêtes de `requetes.cql` dans l'éditeur CQL. Attendre la fin du démarrage de Cassandra en cas d'erreur de connexion.

L'interface est exposée uniquement sur la machine locale, sur le port 8501. Elle peut aussi modifier des données : vérifier les requêtes avant de les lancer. Le volume `kassandra_data` conserve ses paramètres. L'image utilisée pour le test est figée par son empreinte dans Compose.

Pour arrêter l'ensemble sans supprimer les volumes :

```powershell
docker compose -f infrastructure/docker/compose.cassandra.yml --profile interface down
```
