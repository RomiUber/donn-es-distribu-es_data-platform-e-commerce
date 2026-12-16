# Étape 9 : premier essai Kafka et Spark Streaming

## Configuration et protocole

Kafka 3.9.1 en mode KRaft, un courtier local, trois partitions et facteur de réplication 1 par topic. Spark 3.5.3 et Delta Lake 3.3.2, `local[2]`, quatre partitions de shuffle, micro-lots demandés toutes les 10 secondes et watermark de deux minutes. La machine exécutait aussi Cassandra et CockroachDB ; les durées sont propres à ce contexte local.

Le générateur a émis à l'échelle 0.1, en scénario normal : 600 clics en 30 s à 20 clics/s (graine 42), puis 800 clics en 20 s à 40 clics/s (graine 43). Spark a été arrêté avant le second flux, puis redémarré depuis ses checkpoints. Un petit jeu distinct a ajouté quatre messages `clicks` et deux `payments` pour tester doublons, invalide et retard.

## Résultats observés

- Kafka et Bronze : 1 404 messages `clicks`, 51 `orders` et 46 `payments`, soit 1 501 messages. Bronze contient 1 501 couples topic/partition/offset distincts. Les offsets Kafka relevés et ceux du checkpoint Bronze correspondent pour cet essai : aucune perte ni duplication d'offset observée dans l'archive.
- Silver : 1 401 identifiants de clic distincts et 45 identifiants de paiement distincts. Sur le jeu ciblé, le clic et le paiement réémis sont chacun présents deux fois en Bronze et une fois en Silver ; l'interaction invalide et l'interaction datée d'une heure dans le passé sont en Bronze et absentes de Silver.
- Gold : 1 144 agrégats produit-fenêtre d'une minute et un agrégat de paiements sur cinq minutes ont été comparés aux événements Silver correspondants : zéro différence dans les fenêtres finalisées présentes. Les fenêtres encore ouvertes ne sont pas évaluées par ce contrôle.
- Reprise : les 800 clics publiés pendant l'arrêt de Spark sont présents dans Bronze après redémarrage. Le dernier commit Bronze contenant ces clics a eu lieu 122,297 s après leur dernier envoi. Cette mesure n'est pas le temps exact entre redémarrage et reprise, qui n'a pas été chronométré.

Il y a 51 commandes et 44 paiements émis par les deux exécutions du générateur avant ajout des deux messages de test de paiement. Le générateur de durée finie ne vide pas nécessairement les paiements encore en attente : l'écart ne prouve donc pas une perte Kafka.

## Débit et latence

Les horodatages `ts_envoi` sont comparés au timestamp du commit Delta qui ajoute le fichier concerné. Sur les clics du premier flux, le débit moyen entre premier envoi et dernier commit Bronze est de 8,39 messages/s ; la latence médiane publication-vers-commit est de 30,63 s. Pour le second flux, publié pendant l'arrêt, ces valeurs sont de 5,66 messages/s et 131,80 s. Ces débits incluent le temps d'attente, le démarrage ou l'arrêt et le rattrapage : ce ne sont pas des débits de régime permanent et les deux scénarios ne sont pas comparables pour établir une capacité maximale.

Pour les agrégats finalisés, le délai médian entre le dernier envoi contribuant à un agrégat et son commit Gold est de 255,779 s pour les groupes de clics ; l'unique fenêtre de paiements mesurée présente 336,8 s. Ces délais comprennent l'attente de fermeture de fenêtre et le retard de traitement ; ils ne sont pas des latences individuelles pour tous les événements. Les données et calculs détaillés sont dans `latences.json`, `verification.json` et `fenetres.json`.

## Limites et suite

Des micro-lots ont dépassé les 10 secondes demandées. Le contrôle ne démontre pas l'absence de perte sur d'autres charges ou pannes, ni une livraison exactement une fois de bout en bout. Le temps exact de récupération après redémarrage, la charge de régime permanent à deux débits avec conditions comparables, le pic, le skew et une vérification plus large des retards restent à mesurer. Les anciens rapports `progress.jsonl` sont incomplets à cause d'un suivi initial des batchs corrigé après l'essai ; les volumes ci-dessus reposent sur les offsets et les tables Delta.
