# Traitements streaming

Traitements continus, fenêtres temporelles, gestion des retards, déduplication et reprise.

## Architecture et règles

Kafka publie sur trois topics. Cinq requêtes indépendantes et leurs checkpoints alimentent des tables Delta dans `donnees_streaming/` :

1. `bronze/archive_kafka` conserve les messages bruts, la clé, le topic, la partition, l'offset et les horodatages.
2. `silver/clics_valides` contrôle les champs du flux `clicks` et déduplique `event_id`.
3. `silver/paiements_valides` contrôle les champs du flux `payments` et déduplique `payment_id`.
4. `gold/clics_par_produit_1min` compte tous les événements valides du topic `clicks` par produit et fenêtre d'une minute (y compris les `purchase` et `add_to_cart`).
5. `gold/paiements_5min` somme les paiements `valide` par fenêtre de cinq minutes.

Les commandes `orders` sont conservées en Bronze, mais ne sont pas encore transformées en Silver ni jointes aux paiements. Les contrôles Silver sont élémentaires : par exemple, les références clients et produits ne sont pas croisées avec les référentiels, et les enregistrements rejetés ne sont consultables qu'en Bronze. Les résultats streaming sont distincts du lakehouse batch `donnees_lakehouse/` ; leur fusion et la réconciliation entre historique et flux restent à faire.

Les fenêtres et dédoublonnages utilisent le temps événement et un watermark de deux minutes. Le watermark progresse avec les événements reçus, et non avec l'horloge seule : une fenêtre peut rester ouverte si plus aucun événement n'arrive. Une donnée arrivée trop tard peut être écartée. La déduplication par identifiant est bornée par le watermark, pas une garantie d'unicité éternelle. Des horodatages futurs peuvent faire avancer le watermark et rendre d'autres événements tardifs.

Delta et les checkpoints permettent la reprise des écritures de chaque requête après redémarrage avec les mêmes chemins et offsets encore conservés dans Kafka. Les cinq requêtes ne forment pas une transaction commune. Le producteur peut réémettre des messages ; la déduplication est bornée et un seul nœud Kafka ne fournit pas de haute disponibilité. Ne pas annoncer une garantie exactly-once de bout en bout sans test et hypothèses supplémentaires.

## Démarrer et publier

Depuis la racine du projet, créer les topics comme indiqué dans `ingestion/kafka/README.md`, puis :

```powershell
docker compose -f infrastructure/docker/compose.streaming.yml --profile streaming up -d spark
docker compose -f infrastructure/docker/compose.streaming.yml logs -f spark
```

Attendre le message `STREAMING_DEMARRE`, puis quitter l'affichage des logs avec Ctrl+C. Spark UI est accessible pendant l'exécution sur http://localhost:4041.

Pour le générateur, installer le client localement puis publier :

```powershell
python -m pip install --target donnees_dependances kafka-python-ng==2.2.3
$env:PYTHONPATH = (Resolve-Path donnees_dependances).Path
python generer_donnees_projet.py --flux --cible kafka --serveur 127.0.0.1:9092 --echelle 0.1 --graine 44 --scenario normal --debit 20 --duree 30
```

Choisir une graine différente pour chaque nouvelle exécution indépendante : le générateur redémarre sa numérotation à zéro et réutiliser une graine réutilise les identifiants. À l'arrêt d'une exécution de durée finie, des paiements encore en attente peuvent ne pas être émis ; en tenir compte dans les bilans. Le dossier `donnees_dependances/` est ignoré par Git.

Pour arrêter ou reprendre Spark sans supprimer les checkpoints ni les volumes Kafka :

```powershell
docker compose -f infrastructure/docker/compose.streaming.yml stop spark
docker compose -f infrastructure/docker/compose.streaming.yml --profile streaming up -d spark
```

Pour arrêter l'ensemble, utiliser `docker compose -f infrastructure/docker/compose.streaming.yml --profile streaming down` sans l'option `-v`. Les checkpoints, résultats et données Kafka doivent être conservés ensemble pour reprendre le même traitement.

## Contrôles et mesures

Le script `test_scenarios.py` publie des identifiants de test fixes : il ne doit être lancé qu'une fois sur un environnement et ses checkpoints. Exécuter `verifier.py` avec Spark après traitement puis, depuis Python local avec `pandas` et `pyarrow`, exécuter `verifier_fenetres.py` et `analyser_latence.py`. Ces scripts d'analyse lisent uniquement des tables Delta en append sans suppressions ; ils ne sont pas des lecteurs Delta génériques.

Les latences du bilan vont de `ts_envoi` à l'horodatage du commit Delta pour l'archivage Bronze. Pour Gold, elles vont du dernier envoi d'une fenêtre au commit de l'agrégat : elles incluent donc la fermeture de fenêtre et ne représentent pas la latence de chaque événement. Les calculs supposent que les horloges du producteur et du serveur sont cohérentes. Le fichier `metrics/progress.jsonl` collecte les rapports Spark ; une correction du suivi des batchs a été faite après l'essai, donc les anciens rapports incomplets ne doivent pas servir seuls à établir les volumes.

Les observations et limites de l'essai local sont décrites dans [resultats/streaming/ANALYSE.md](../../resultats/streaming/ANALYSE.md).
