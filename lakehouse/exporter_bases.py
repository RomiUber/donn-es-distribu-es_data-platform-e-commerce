"""Exporte un instantané logique des bases vers un nouveau dossier immuable."""
import argparse
import csv
import hashlib
import json
import re
import subprocess
import uuid
from datetime import datetime, timezone
from pathlib import Path
import psycopg

ROOT = Path(__file__).resolve().parents[1]
parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--url', default='postgresql://root@127.0.0.1:26257/ecommerce?sslmode=disable&connect_timeout=10')
parser.add_argument('--sortie', type=Path, default=ROOT / 'donnees_exports_sources')
args = parser.parse_args()
run_id = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ') + '_' + uuid.uuid4().hex[:8]
dossier = args.sortie.resolve() / run_id
dossier.mkdir(parents=True, exist_ok=False)
manifest = {'extraction_id': run_id, 'debut_utc': datetime.now(timezone.utc).isoformat(), 'tables': {}}


def verifier(nom, source, table, compte_source, snapshot):
    fichier = dossier / (nom + '.csv')
    with fichier.open('r', encoding='utf-8', newline='') as f:
        reader = csv.reader(f)
        colonnes = next(reader)
        n = sum(1 for _ in reader)
    sha = hashlib.sha256()
    with fichier.open('rb') as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b''):
            sha.update(chunk)
    if compte_source is not None and n != compte_source:
        raise RuntimeError(f'{nom}: {n} lignes exportées mais {compte_source} lignes à la source')
    manifest['tables'][nom] = {'fichier': fichier.name, 'base_source': source, 'table_source': table,
                               'colonnes': colonnes, 'lignes_exportees': n,
                               'lignes_source_sql': compte_source, 'snapshot_utc': snapshot,
                               'sha256': sha.hexdigest()}
    print(f'{nom}: {n} lignes', flush=True)


print(f'Extraction : {run_id}', flush=True)
debut_cassandra = datetime.now(timezone.utc).isoformat()
compose = str(ROOT / 'infrastructure/docker/compose.cassandra.yml')
cmd = ['docker', 'compose', '-f', compose, 'exec', '-T', 'cassandra', 'python3', '/projet/export_pagine.py']
with (dossier / 'cassandra_interactions.csv').open('wb') as f:
    execution = subprocess.run(cmd, stdout=f, stderr=subprocess.PIPE, check=True, cwd=ROOT)
journal = execution.stderr.decode('utf-8', errors='replace')
print(journal, end='', flush=True)
match = re.search(r'CASSANDRA_LIGNES_LUES=(\d+)', journal)
if not match:
    raise RuntimeError('Le nombre de lignes parcourues dans Cassandra est absent')
verifier('cassandra_interactions', 'cassandra', 'ecommerce.interactions_par_client', int(match.group(1)), debut_cassandra)
manifest['tables']['cassandra_interactions']['methode_comptage'] = 'lignes lues pendant le parcours paginé, pas un COUNT indépendant'
manifest['tables']['cassandra_interactions']['lignes_source_parcours'] = int(match.group(1))
manifest['tables']['cassandra_interactions']['lignes_source_sql'] = None
manifest['cassandra_fin_utc'] = datetime.now(timezone.utc).isoformat()

with psycopg.connect(args.url) as conn:
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute('SELECT transaction_timestamp()')
            snapshot = cur.fetchone()[0].isoformat()
            for table in ('commandes', 'lignes_commande', 'paiements'):
                cur.execute(f'SELECT count(*) FROM {table}')
                nombre = cur.fetchone()[0]
                nom = 'cockroachdb_' + table
                with (dossier / (nom + '.csv')).open('wb') as f:
                    with cur.copy(f"COPY (SELECT * FROM {table}) TO STDOUT WITH (FORMAT CSV, HEADER TRUE, NULL '\\N')") as copie:
                        for bloc in copie:
                            f.write(bloc)
                verifier(nom, 'cockroachdb', 'ecommerce.' + table, nombre, snapshot)

manifest['fin_utc'] = datetime.now(timezone.utc).isoformat()
(dossier / 'manifest.json').write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding='utf-8')
print(f'EXPORT_TERMINE {dossier}', flush=True)
