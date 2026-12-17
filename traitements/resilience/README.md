# Étape 13 — Résilience

## Mesurer la reprise streaming

Le script `test_reprise_streaming.py` utilise uniquement la copie d'essai de l'étape 12 (`spark-experience12`, `experience12_clicks`, `donnees_experience12/`). Il démarre cette copie, attend les cinq requêtes, l'interrompt brutalement, puis publie dans Kafka un clic identifiable pendant l'arrêt. Après redémarrage avec les mêmes checkpoints, il attend ce clic en Bronze et vérifie que sa partition et son offset correspondent à l'accusé de réception Kafka.

Le temps mesuré va de la demande de redémarrage Docker à la **première observation** du message dans le journal Delta. Il inclut le démarrage du conteneur, de Spark et des requêtes, le traitement et l'intervalle de vérification ; il ne s'agit pas de la durée pure du redémarrage de Spark ou d'une garantie portant sur Silver/Gold. Le commit Delta et les instants UTC sont également enregistrés, sous réserve d'horloges synchronisées. La copie de test est arrêtée à la fin ; ses données et checkpoints sont conservés.

Prérequis : Kafka et les topics d'essai existent ; les tables et checkpoints de l'étape 12 sont présents ; `pyarrow` et `kafka-python-ng` sont installés, ce dernier éventuellement dans `donnees_dependances_etape12/`.

```powershell
docker compose -f infrastructure/docker/compose.streaming.yml up -d kafka
python traitements/resilience/test_reprise_streaming.py
```

## Tester trois nœuds CockroachDB

Le fichier `compose.resilience.yml` crée un cluster distinct, sans port publié vers l'hôte et avec trois volumes distincts. Il utilise le mode non sécurisé **uniquement pour cet essai local**. Aucun volume de la base du projet n'est réutilisé. Vérifier la mémoire disponible avant le lancement.

```powershell
docker compose -f infrastructure/docker/compose.resilience.yml up -d
docker compose -f infrastructure/docker/compose.resilience.yml exec -T node1 /cockroach/cockroach init --insecure --host=node1:26257
docker compose -f infrastructure/docker/compose.resilience.yml exec -T node1 /cockroach/cockroach node status --insecure --host=node1:26257
python traitements/resilience/test_cockroach.py
docker compose -f infrastructure/docker/compose.resilience.yml stop
```

La commande `init` est à exécuter une seule fois sur les volumes d'un nouveau cluster. Le script crée une table de test, attend que tous ses ranges aient trois répliques votantes, tue brutalement `node1`, vérifie une lecture et une écriture via `node2`, puis redémarre `node1` et relit les données. Le délai jusqu'au premier succès inclut Docker, la connexion SQL et la requête ; les éventuelles tentatives sont enregistrées. Les résultats sont écrits dans `resultats/resilience/`.

Ces trois conteneurs partagent un même hôte et un même moteur Docker : cet essai ne démontre ni la résistance à la perte de la machine, ni la haute disponibilité géographique. Ne pas supprimer les volumes si l'on souhaite conserver le cluster et les preuves.
