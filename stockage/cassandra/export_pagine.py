"""Balaye une table Cassandra par pages et écrit un CSV sur la sortie standard."""
import csv
import glob
import os
import sys
from datetime import datetime, timezone

# Pilote embarqué dans l'image Cassandra officielle : même chargement que cqlsh.
archive = max(glob.glob('/opt/cassandra/lib/cassandra-driver-internal-only-*.zip'))
version = os.path.basename(archive)[len('cassandra-driver-internal-only-'):-4]
sys.path.insert(0, os.path.join(archive, 'cassandra-driver-' + version))
for prefix in ('six-', 'pure_sasl-'):
    sys.path[:0] = glob.glob('/opt/cassandra/lib/' + prefix + '*.zip')

from cassandra.cluster import Cluster
from cassandra.query import SimpleStatement, tuple_factory
from cassandra import ConsistencyLevel

colonnes = ['user_id', 'jour', 'event_ts', 'event_id', 'product_id', 'session_id',
            'event_type', 'ingestion_ts', 'order_id']
cluster = Cluster(['127.0.0.1'], connect_timeout=30)
try:
    session = cluster.connect('ecommerce')
    session.default_timeout = 120
    session.row_factory = tuple_factory
    requete = SimpleStatement('SELECT ' + ', '.join(colonnes) + ' FROM interactions_par_client',
                              fetch_size=500, consistency_level=ConsistencyLevel.ONE)
    writer = csv.writer(sys.stdout, lineterminator='\n')
    writer.writerow(colonnes)
    nombre = 0
    for row in session.execute(requete):
        valeurs = []
        for value in row:
            if value is None:
                valeurs.append(r'\N')
            elif isinstance(value, datetime):
                valeurs.append(value.replace(tzinfo=timezone.utc).isoformat())
            else:
                valeurs.append(str(value))
        writer.writerow(valeurs)
        nombre += 1
    print(f'CASSANDRA_LIGNES_LUES={nombre}', file=sys.stderr, flush=True)
finally:
    cluster.shutdown()
