$ErrorActionPreference = 'Stop'
foreach ($nom in @('clicks', 'orders', 'payments')) {
    docker compose -f infrastructure/docker/compose.streaming.yml exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic $nom --partitions 3 --replication-factor 1
    if ($LASTEXITCODE -ne 0) { throw "Échec de création du topic $nom" }
}
