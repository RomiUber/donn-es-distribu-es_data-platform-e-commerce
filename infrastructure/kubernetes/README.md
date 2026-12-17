# Kubernetes

Manifests ou commandes pour exécuter Spark sur Kubernetes, et limites de l'essai local.
# Étape 13 : Spark sur Kubernetes

Cette configuration prépare un essai **SparkPi autonome** sur un cluster Kubernetes local. Il ne lance pas encore les traitements du projet, qui ont besoin d'images avec Python, Delta et le connecteur Kafka, de l'accès réseau aux bases et d'un stockage partagé durable pour les données et les checkpoints. Aucun chemin `/projet` local n'est supposé disponible dans les pods.

Il faut un cluster Kubernetes opérationnel, un `kubectl` connecté avec les droits de création dans un espace dédié, et une installation Spark 3.5.3 avec `spark-submit` sur la machine. L'image officielle `apache/spark:3.5.3` doit être accessible par les nœuds. Docker Desktop, minikube ou un autre cluster local peut convenir si suffisamment de mémoire reste disponible. La documentation Spark recommande au moins 3 CPU et 4 Go pour un essai minikube ; ces ressources s'ajoutent aux autres services actifs.

Depuis PowerShell à la racine du projet :

```powershell
kubectl config current-context
kubectl cluster-info
kubectl apply -f infrastructure/kubernetes/rbac-spark.yaml
kubectl auth can-i create pods -n ecommerce-spark --as=system:serviceaccount:ecommerce-spark:spark
kubectl auth can-i create services -n ecommerce-spark --as=system:serviceaccount:ecommerce-spark:spark
kubectl auth can-i create configmaps -n ecommerce-spark --as=system:serviceaccount:ecommerce-spark:spark
$serveurKubernetes = kubectl config view --minify -o jsonpath='{.clusters[0].cluster.server}'
& "$env:SPARK_HOME\bin\spark-submit.cmd" --master "k8s://$serveurKubernetes" --deploy-mode cluster --name ecommerce-spark-pi --properties-file infrastructure/kubernetes/spark-local.conf --class org.apache.spark.examples.SparkPi local:///opt/spark/examples/jars/spark-examples_2.12-3.5.3.jar 10
kubectl get pods -n ecommerce-spark
kubectl logs -n ecommerce-spark -l spark-role=driver --tail=100
```

L'option `--as` nécessite le droit d'impersonation : en cas de refus, un administrateur doit vérifier les droits du compte de service. Le client qui lance `spark-submit` doit lui-même pouvoir créer les ressources initiales. Le succès se vérifie dans les journaux du driver et par son état `Completed`, pas seulement par la création du pod. Selon l'installation, le chemin du jar d'exemples dans l'image peut devoir être vérifié avant soumission. Les pods et ressources de cet essai doivent être examinés avant tout nettoyage.

L'accès à Kafka exige des adresses annoncées accessibles depuis les pods. Pour le vrai projet, prévoir un stockage durable partagé ou objet pour les données Delta et les checkpoints, une image contenant les dépendances, les identifiants réseau et des essais de reprise. Les configurations ci-dessus sont un point de départ local et ne constituent pas une démonstration de déploiement distribué du projet.

`spark-projet-template.conf` prépare les paramètres communs aux traitements du projet et le montage d'un PVC `ecommerce-projet` sur le driver et les exécuteurs. `spark-streaming-template.conf` fournit les paramètres supplémentaires du streaming : il faut les intégrer aux propriétés communes avant la soumission et remplacer l'adresse Kafka. Ces fichiers sont des modèles non exécutés : il faut créer un PVC adapté et accessible en écriture à tous les pods concernés, construire et rendre disponible l'image PySpark contenant le projet, Delta 3.3.2 et le connecteur Kafka correspondant à Spark 3.5.3, puis vérifier les droits et la résolution réseau. Le chemin streaming est distinct pour éviter de réutiliser accidentellement les checkpoints Docker.

Référence : [Spark 3.5.3 — Running on Kubernetes](https://spark.apache.org/docs/3.5.3/running-on-kubernetes.html).
