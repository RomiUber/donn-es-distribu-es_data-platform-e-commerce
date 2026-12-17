"""Interrompt la copie isolee et mesure reprise jusqu'au commit Bronze d'un marqueur."""
import json
import os
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import unquote

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / 'donnees_dependances_etape12'))
from kafka import KafkaProducer

os.chdir(ROOT)
COMPOSE = ['docker', 'compose', '-f', 'infrastructure/docker/compose.streaming.yml']
ARCHIVE = Path('donnees_experience12/bronze/archive_kafka')
OUT = Path('resultats/resilience')
OUT.mkdir(parents=True, exist_ok=True)
run = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
marker = 'RESILIENCE13-' + uuid.uuid4().hex
result = {'execution_utc': run, 'marqueur': marker, 'service': 'spark-experience12',
          'topic': 'experience12_clicks', 'sauvegarde': str(ARCHIVE)}


def command(args, timeout=60):
    p = subprocess.run(args, capture_output=True, text=True, encoding='utf-8', errors='replace', timeout=timeout)
    if p.returncode:
        raise RuntimeError(f'{args}: {p.stderr}')
    return p.stdout


def find_marker():
    found = []
    for journal in sorted((ARCHIVE / '_delta_log').glob('[0-9]' * 20 + '.json')):
        actions = [json.loads(l) for l in journal.read_text(encoding='utf-8').splitlines()]
        if any('remove' in a for a in actions):
            raise RuntimeError('Table Bronze non append : analyse impossible.')
        info = next((a['commitInfo'] for a in actions if 'commitInfo' in a), None)
        if not info:
            continue
        for action in actions:
            if 'add' not in action:
                continue
            data = pq.read_table(ARCHIVE / unquote(action['add']['path']),
                                 columns=['topic', 'partition', 'offset', 'valeur_json']).to_pylist()
            for row in data:
                if marker in row['valeur_json'] and json.loads(row['valeur_json']).get('event_id') == marker:
                    found.append({'topic': row['topic'], 'partition': row['partition'], 'offset': row['offset'],
                                  'commit_utc': datetime.fromtimestamp(info['timestamp']/1000, timezone.utc).isoformat()})
    return found


if not (ARCHIVE / '_delta_log').exists():
    raise SystemExit('Lancer au prealable la chaine isolee de l’etape 12 et conserver ses checkpoints.')
started = False
try:
    debut_initial = datetime.now(timezone.utc).isoformat()
    command(COMPOSE + ['--profile', 'experience12', 'up', '-d', 'spark-experience12'])
    started = True
    limite = time.monotonic() + 240
    while True:
        logs = command(COMPOSE + ['logs', '--since', debut_initial, '--no-color', 'spark-experience12'])
        if 'STREAMING_DEMARRE' in logs:
            break
        if time.monotonic() > limite:
            raise RuntimeError('Demarrage initial non constate dans les journaux.')
        time.sleep(5)
    print('SERVICE_PRET', flush=True)
    command(COMPOSE + ['kill', '-s', 'KILL', 'spark-experience12'])
    started = False
    result['interruption_utc'] = datetime.now(timezone.utc).isoformat()
    now = datetime.now(timezone.utc).isoformat(timespec='milliseconds')
    event = {'event_id': marker, 'user_id': 'U000001', 'product_id': 'P00042',
             'session_id': marker, 'event_type': 'view', 'event_ts': now, 'ts_envoi': now}
    producer = KafkaProducer(bootstrap_servers='127.0.0.1:9092', acks='all',
                             key_serializer=lambda v: v.encode(),
                             value_serializer=lambda v: json.dumps(v).encode())
    try:
        metadata = producer.send(result['topic'], key='U000001', value=event).get(timeout=30)
    finally:
        producer.close()
    result['message_kafka'] = {'partition': metadata.partition, 'offset': metadata.offset,
                               'envoi_utc': now, 'ack_utc': datetime.now(timezone.utc).isoformat()}
    if find_marker():
        raise RuntimeError('Le marqueur est deja archive alors que la copie est arretee.')
    result['redemarrage_demande_utc'] = datetime.now(timezone.utc).isoformat()
    debut = time.monotonic()
    command(COMPOSE + ['--profile', 'experience12', 'up', '-d', 'spark-experience12'])
    started = True
    limite = time.monotonic() + 420
    while True:
        lignes = find_marker()
        if lignes:
            break
        if time.monotonic() > limite:
            raise RuntimeError('Marqueur absent de Bronze apres sept minutes.')
        print('ATTENTE_REPRISE_BRONZE', flush=True)
        time.sleep(5)
    result['observation_utc'] = datetime.now(timezone.utc).isoformat()
    result['secondes_redemarrage_vers_observation'] = round(time.monotonic() - debut, 3)
    result['bronze'] = lignes
    result['secondes_redemarrage_vers_commit_selon_horloges'] = round(
        (datetime.fromisoformat(lignes[0]['commit_utc']) -
         datetime.fromisoformat(result['redemarrage_demande_utc'])).total_seconds(), 3)
    result['verification_offset'] = (len(lignes) == 1 and lignes[0]['partition'] == metadata.partition
                                      and lignes[0]['offset'] == metadata.offset)
    if not result['verification_offset']:
        raise RuntimeError('Le nombre ou la position Kafka du marqueur ne correspond pas.')
    print('REPRISE_VERIFIEE', result['secondes_redemarrage_vers_observation'], flush=True)
except Exception as exc:
    result['erreur'] = str(exc)
    raise
finally:
    if started:
        command(COMPOSE + ['stop', 'spark-experience12'])
    (OUT / f'streaming_{run}.json').write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding='utf-8')
