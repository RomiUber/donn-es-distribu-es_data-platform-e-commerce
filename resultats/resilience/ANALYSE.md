# Étape 13 — Résilience et Kubernetes

## Reprise du streaming

Le 17 décembre 2026, la copie isolée `spark-experience12` de la chaîne de l'étape 9 a été lancée, puis son conteneur a été arrêté brutalement. Pendant l'arrêt, un clic identifiable a été publié dans `experience12_clicks` et acquitté par Kafka. La copie a ensuite été relancée avec les tables et checkpoints existants. Le clic est apparu une fois dans Bronze au moment du contrôle, avec la même partition `0` et le même offset `726` que dans l'accusé Kafka.

| Instant ou mesure | Résultat |
|---|---:|
| Demande de redémarrage | 20:37:48,502 UTC |
| Commit Delta contenant le marqueur | 20:39:16,197 UTC |
| Délai demande → commit, calculé sur les horloges | **87,695 s** |
| Délai demande → première observation par le script | **94,014 s** |

Le premier délai compare l'horloge de l'hôte au timestamp du commit Delta dans l'environnement Docker ; il suppose ces horloges cohérentes. Le second utilise une horloge monotone et inclut le démarrage du conteneur, de Spark, l'exécution et le délai de scrutation et lecture des fichiers. Il ne correspond pas au temps de démarrage de Spark seul. Le test porte sur **un événement**, une interruption et Bronze ; il ne démontre ni l'absence de perte générale, ni la reprise de Silver et Gold, ni la tolérance à la perte de l'unique courtier Kafka. La copie de test a été arrêtée ensuite, sans supprimer ses données ou checkpoints.

Les horodatages et l'offset sont conservés dans [streaming_20261217T203700Z.json](streaming_20261217T203700Z.json). Le [script et ses conditions d'exécution](../../traitements/resilience/README.md) permettent de répéter la mesure.

## Perte d'un nœud CockroachDB

Un cluster séparé CockroachDB v26.2.12 a été démarré dans trois conteneurs, avec trois volumes propres et sans port publié. La table de test `essai_resilience.public.commandes` possédait trois répliques votantes sur les nœuds 1, 2 et 3 ; son détenteur de bail était le nœud 1. Ce nœud a été arrêté brutalement. Une écriture puis une lecture via `node2` ont réussi ; la ligne écrite avant la panne et celle écrite pendant la panne ont ensuite été relues sur `node1` après son redémarrage.

La première tentative a réussi **5,752 s** après le début de la commande d'arrêt, temps qui inclut Docker, la connexion et les requêtes SQL. Cette durée est un résultat d'essai, pas une mesure isolée du changement de leader ni une garantie de disponibilité continue. Les trois conteneurs partagent un même hôte : l'expérience ne démontre pas la résistance à la perte de la machine ou du moteur Docker. Après l'essai, les conteneurs et leurs volumes de données synthétiques ont été supprimés à la demande de l'utilisateur ; les résultats JSON restent disponibles. Pour refaire le test, il faut créer et initialiser un nouveau cluster.

Le statut initial, les répliques, les requêtes et les résultats sont consignés dans [cockroach_20261217T203537Z.json](cockroach_20261217T203537Z.json). Le cluster réel CockroachDB du projet n'a pas été modifié.

## Kubernetes

Le client `kubectl` v1.34.1 est installé, mais aucun contexte Kubernetes n'était configuré et aucune API Kubernetes utilisable n'a été trouvée au moment du contrôle. Aucun essai Spark sur Kubernetes n'a donc été effectué. L'environnement Docker disposait de 12 CPU et d'environ 8,16 Go de mémoire totale, partagés avec les services existants.

Les fichiers [RBAC](../../infrastructure/kubernetes/rbac-spark.yaml), [configuration SparkPi](../../infrastructure/kubernetes/spark-local.conf) et modèles pour [le projet](../../infrastructure/kubernetes/spark-projet-template.conf) et [le streaming](../../infrastructure/kubernetes/spark-streaming-template.conf) sont préparés. Le [guide Kubernetes](../../infrastructure/kubernetes/README.md) précise les prérequis, les commandes d'essai et les adaptations indispensables pour l'image, le réseau Kafka et le stockage durable. Leur syntaxe YAML a été vérifiée localement ; ils n'ont pas été validés par un cluster.
