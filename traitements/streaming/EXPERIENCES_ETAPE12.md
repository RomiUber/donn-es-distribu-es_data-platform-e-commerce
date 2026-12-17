# Étape 12 — Protocole des expériences

La copie `spark-experience12` exécute le pipeline de l'étape 9 avec les topics `experience12_clicks`, `experience12_orders`, `experience12_payments` et les chemins `donnees_experience12/`. Elle conserve ses propres checkpoints. Elle ne mesure pas le traitement supplémentaire de l'étape 11. Les services existants, Cassandra et CockroachDB peuvent partager les ressources de la machine ; leur état doit être décrit avec les résultats.

Les quatre scénarios sont précédés d'un échauffement : normal à 10 clics/s puis normal à 20 clics/s (20 s chacun), pic allant de 10 à 95 clics/s environ pendant 20 s et skew à 20 clics/s pendant 20 s. Le générateur émet également des commandes et paiements selon ses règles ; les débits cités sont ceux des clics uniquement. Après chaque scénario, le script attend que tous ses clics soient en Bronze, puis attend 15 secondes avant le suivant. Les autres requêtes Spark et leurs états ne sont pas remis à zéro ; elles peuvent encore traiter des données du scénario précédent. Un seul passage dans un ordre fixe ne suffit pas à établir une capacité maximale ni une comparaison statistique.

Chaque clic est associé à son horodatage `ts_envoi` et au timestamp du commit Delta qui l'ajoute à Bronze. La latence est leur différence. Le nombre de clics envoyés mais pas encore visibles dans Bronze est reconstitué à partir de ces deux temps ; son maximum est le retard maximal **de ce scénario**, pas le lag global Kafka ni celui de Silver ou Gold. Le rattrapage est mesuré depuis le dernier envoi jusqu'au dernier commit Bronze contenant un clic du scénario. Ces mesures supposent des horloges cohérentes. Le débit `envoi_a_dernier_commit` inclut la période d'envoi et le rattrapage ; ce n'est pas le débit de calcul Spark en régime permanent. Le produit chaud montre une concentration de clés produit ; les partitions Kafka sont réparties par `user_id`, et leur répartition ne mesure donc pas le skew de la clé produit.

## Reproduire

Installer les dépendances Python de génération et d'analyse (`numpy`, `pandas`, `pyarrow` et `kafka-python-ng`). Le script cherche aussi le client Kafka dans `donnees_dependances_etape12/` puis `donnees_dependances/`. Depuis la racine, avec Kafka prêt :

```powershell
docker compose -f infrastructure/docker/compose.streaming.yml exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic experience12_clicks --partitions 3 --replication-factor 1
docker compose -f infrastructure/docker/compose.streaming.yml exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic experience12_orders --partitions 3 --replication-factor 1
docker compose -f infrastructure/docker/compose.streaming.yml exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic experience12_payments --partitions 3 --replication-factor 1
docker compose -f infrastructure/docker/compose.streaming.yml --profile experience12 up -d spark-experience12
docker compose -f infrastructure/docker/compose.streaming.yml logs -f spark-experience12
```

Attendre `STREAMING_DEMARRE` et l'apparition de `donnees_experience12/bronze/archive_kafka/_delta_log`, puis quitter les journaux avec Ctrl+C et lancer :

```powershell
python traitements/streaming/experiences_etape12.py
```

Un fichier JSON daté est créé dans `resultats/experiences_etape12/` après chaque scénario. Les graines sont uniques dans une exécution. Le script s'arrête si le nombre attendu de clics ou leur unicité n'est pas vérifié après cinq minutes d'attente. Il conserve les mesures partielles. Les résultats d'une exécution isolée ne doivent pas être comparés avec ceux d'une autre comme s'ils étaient simultanés ou exempts de contention.

Une fois l'exécution terminée, indiquer son fichier JSON pour calculer les latences jusqu'à Silver et résumer les rapports de progression :

```powershell
python traitements/streaming/analyser_silver_etape12.py resultats/experiences_etape12/NOM_DU_FICHIER.json
python traitements/streaming/analyser_progres_etape12.py
```

La chaîne de l'étape 9 lit Kafka indépendamment pour Bronze et Silver ; une latence Silver peut donc être inférieure à une latence Bronze. Les clics absents de Silver peuvent encore être en attente ou avoir été écartés par le watermark : leur simple absence ne permet pas de trancher. Les rapports Spark regroupent plusieurs micro-lots et parfois plusieurs scénarios ; leurs débits ne peuvent pas toujours être attribués à un seul essai.

Pour arrêter le service d'essai :

```powershell
docker compose -f infrastructure/docker/compose.streaming.yml stop spark-experience12
```

Ne pas supprimer les topics, les tables ou les checkpoints si l'on souhaite examiner les résultats ou reprendre cette chaîne. Les données générées ne sont pas versionnées.
