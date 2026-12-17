# Traitements streaming

Le protocole des essais de performance de l'étape 12 est décrit dans [EXPERIENCES_ETAPE12.md](EXPERIENCES_ETAPE12.md). La copie d'essai utilise des topics et checkpoints distincts de cette chaîne.

## Étape 11 : commandes, paiements et rejets

Le service supplémentaire `spark-etape11` lit la table Delta Bronze de l'étape 9 ; il ne remplace ni ses sorties ni ses checkpoints. Il produit dans `donnees_streaming_etape11/` :

- `silver/clics`, `silver/commandes`, `silver/paiements` : événements contrôlés, avec topic, partition, offset et JSON d'origine.
- `rejets/evenements` : messages invalides et identifiants déjà reçus, avec leur motif et le message d'origine. Le motif d'invalidité est général : examiner le JSON et les règles ci-dessous pour trouver le champ concerné.
- `silver/rapprochement_commandes_paiements` : vue matérialisée reconstruite après chaque lot, avec les états `commande_en_attente`, `paiement_sans_commande`, `montant_incoherent`, `paiement_echoue` et `paiement_valide`.

Les champs requis, montants, quantités, statuts, dates, clés Kafka et références clients/produits sont contrôlés. Les dates à plus de cinq minutes dans le futur par rapport à l'horodatage Kafka sont rejetées. Les clients et produits sont vérifiés par rapport aux CSV locaux `donnees_brutes/clients.csv` et `produits.csv` : ils doivent donc correspondre au référentiel utilisé par le producteur. Les événements tardifs sont conservés sans limite de temps dans cette chaîne. Un identifiant déjà reçu est placé en rejet pour examen, que le contenu soit identique ou différent ; le premier reçu reste en Silver. Les identifiants sont supposés immuables : une mise à jour métier doit avoir son propre modèle de version et ne peut pas être traitée comme une nouvelle commande ici.

Le rapprochement par `order_id` accepte les arrivées dans les deux sens et n'expire pas : une commande en attente peut recevoir son paiement plus tard. Il affiche tous les paiements connus, y compris les paiements orphelins. Plusieurs paiements distincts pour une même commande produisent plusieurs lignes : il ne faut pas sommer les montants des commandes dans cette table sans les dédupliquer, ni considérer automatiquement plusieurs paiements comme un doublon. Une commande en attente n'est pas nécessairement impayée. L'instantané n'est mis à jour qu'à la fin d'un micro-lot ; les tables Delta ne partagent pas une transaction commune. Après une panne, garder le checkpoint et les tables ensemble ; la reprise réexécute les insertions de façon idempotente et reconstruit l'instantané. Cette propriété ne constitue pas une garantie exactly-once de bout en bout avec le producteur et Kafka.

### Démarrer et consulter

Depuis la racine du projet, démarrer d'abord Kafka et le service Spark de l'étape 9, puis attendre la création de `donnees_streaming/bronze/archive_kafka/_delta_log`. Les fichiers CSV de référence doivent exister.

```powershell
docker compose -f infrastructure/docker/compose.streaming.yml --profile streaming up -d spark
docker compose -f infrastructure/docker/compose.streaming.yml --profile etape11 up -d spark-etape11
docker compose -f infrastructure/docker/compose.streaming.yml logs -f spark-etape11
```

Attendre `ETAPE11_BATCH_TERMINE`, puis Ctrl+C pour quitter les journaux. Dans Jupyter, avec la session Spark configurée pour Delta, consulter les tables ainsi :

```python
base = '/projet/donnees_streaming_etape11'
spark.read.format('delta').load(base + '/silver/commandes').show(20, truncate=False)
spark.read.format('delta').load(base + '/silver/paiements').show(20, truncate=False)
spark.read.format('delta').load(base + '/silver/rapprochement_commandes_paiements').show(20, truncate=False)
spark.read.format('delta').load(base + '/rejets/evenements').show(20, truncate=False)
```

Arrêter uniquement l'étape 11 avec `docker compose -f infrastructure/docker/compose.streaming.yml stop spark-etape11`. Conserver ses tables et son checkpoint ensemble. Ne pas supprimer le checkpoint pour relire les mêmes fichiers sans comprendre les conséquences, et ne pas lancer deux instances sur le même dossier.

### Historique et flux : règle pour éviter le double comptage

Les tables batch de l'étape 10 et les nouvelles tables streaming sont séparées. Il ne faut pas simplement additionner leurs totaux. Avant toute fusion, définir un identifiant métier `order_id` commun et stable entre les sources, et décider si deux lignes qui portent cet identifiant désignent bien la même commande. Si les systèmes utilisent des identifiants différents pour la même commande, une table de correspondance fiable est nécessaire : une différence de préfixe ne prouve pas l'absence de doublon.

Choisir ensuite une date de bascule UTC `T` et affecter les commandes dont `event_ts < T` à l'historique et celles dont `event_ts >= T` au streaming. Contrôler l'unicité de `order_id` dans chaque source et les collisions entre sources avant publication. Les arrivées tardives dont le temps événement est antérieur à `T` doivent alimenter une procédure de correction de l'historique, avec contrôle d'identifiant ; elles ne doivent pas être ajoutées une seconde fois au total streaming. Isoler les identifiants contradictoires jusqu'à résolution. Pour les paiements, dédupliquer par `payment_id`, les relier par `order_id` et préciser la règle métier applicable aux paiements multiples et remboursements avant tout calcul de chiffre d'affaires. Les tests de cohérence et la fusion unifiée restent à implémenter et à vérifier avec un `T` et une correspondance validés pour les données réelles ; aucun total fusionné n'est produit automatiquement ici.

Traitements continus, fenêtres temporelles, gestion des retards, déduplication et reprise.

## Architecture et règles

Kafka publie sur trois topics. Cinq requêtes indépendantes et leurs checkpoints alimentent des tables Delta dans `donnees_streaming/` :

1. `bronze/archive_kafka` conserve les messages bruts, la clé, le topic, la partition, l'offset et les horodatages.
2. `silver/clics_valides` contrôle les champs du flux `clicks` et déduplique `event_id`.
3. `silver/paiements_valides` contrôle les champs du flux `payments` et déduplique `payment_id`.
4. `gold/clics_par_produit_1min` compte tous les événements valides du topic `clicks` par produit et fenêtre d'une minute (y compris les `purchase` et `add_to_cart`).
5. `gold/paiements_5min` somme les paiements `valide` par fenêtre de cinq minutes.

Dans cette chaîne initiale de l'étape 9, les commandes `orders` restent en Bronze et les contrôles Silver sont élémentaires. Le service distinct de l'étape 11 décrit ci-dessus les complète ; les résultats restent distincts du lakehouse batch `donnees_lakehouse/` et la fusion historique-flux reste à réaliser.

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
