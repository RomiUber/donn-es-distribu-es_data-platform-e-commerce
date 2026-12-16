# Kafka

Configuration des topics et scripts utiles à la publication et à la consommation des événements.

La configuration locale est dans `infrastructure/docker/compose.streaming.yml`. Les topics `clicks`, `orders` et `payments` ont chacun trois partitions, un facteur de réplication de 1 et une rétention Kafka à documenter selon la configuration effective. Le générateur utilise `user_id` comme clé pour les clics et `order_id` pour les commandes et paiements. Kafka conserve l'ordre au sein d'une partition, mais aucune garantie d'ordre global ou entre topics n'est fournie. Trois partitions n'assurent pas à elles seules une répartition équilibrée.

Un seul courtier est utilisé ici : sa perte interrompt le service et cette configuration ne démontre pas la haute disponibilité. Les données Kafka sont conservées dans le volume Docker `kafka_data`.

Depuis la racine du projet, avec Docker Desktop :

```powershell
docker compose -f infrastructure/docker/compose.streaming.yml up -d kafka
./ingestion/kafka/creer_topics.ps1
docker compose -f infrastructure/docker/compose.streaming.yml exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Attendre que Kafka soit prêt avant de créer les topics ; si nécessaire consulter `docker compose -f infrastructure/docker/compose.streaming.yml logs kafka`. Les topics existants ne sont pas repartitionnés par le script.
