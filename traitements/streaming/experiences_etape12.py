"""Essais locaux isoles de la chaine de l'etape 9 ; lancement depuis la racine."""
import json
import os
import re
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import unquote

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[2]
ARCHIVE = ROOT / 'donnees_experience12/bronze/archive_kafka'
OUT = ROOT / 'resultats/experiences_etape12'
OUT.mkdir(parents=True, exist_ok=True)
RUN = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
seed0 = int(time.time())
experiences = [('echauffement', 'normal', 10, 10), ('normal_10', 'normal', 10, 20),
               ('normal_20', 'normal', 20, 20), ('pic', 'pic', 10, 20),
               ('skew_20', 'skew', 20, 20)]


def archive():
    # Archive append seule : toutes les actions add des commits sont lues une fois.
    rows = []
    for journal in sorted((ARCHIVE / '_delta_log').glob('[0-9]' * 20 + '.json')):
        actions = [json.loads(line) for line in journal.read_text(encoding='utf-8').splitlines()]
        if any('remove' in action for action in actions):
            raise RuntimeError('Archive modifiee : ce lecteur exige une table Delta en append.')
        info = next((a['commitInfo'] for a in actions if 'commitInfo' in a), None)
        if not info:
            continue
        commit = info['timestamp'] / 1000
        for action in actions:
            if 'add' not in action:
                continue
            fichier = ARCHIVE / unquote(action['add']['path'])
            for row in pq.read_table(fichier, columns=['topic', 'partition', 'offset', 'valeur_json']).to_pylist():
                if row['topic'] != 'experience12_clicks':
                    continue
                message = json.loads(row['valeur_json'])
                if 'event_id' in message and 'ts_envoi' in message:
                    rows.append({'event_id': message['event_id'], 'product_id': message['product_id'],
                                 'partition': row['partition'], 'offset': row['offset'], 'commit': commit,
                                 'envoi': datetime.fromisoformat(message['ts_envoi'].replace('Z', '+00:00')).timestamp()})
    return rows


def quantile(values, q):
    x = sorted(values)
    position = (len(x) - 1) * q
    bas = int(position)
    haut = min(bas + 1, len(x) - 1)
    return x[bas] + (x[haut] - x[bas]) * (position - bas)


def resume(rows):
    envois = [r['envoi'] for r in rows]
    commits = [r['commit'] for r in rows]
    latences = [r['commit'] - r['envoi'] for r in rows]
    # Evolution du nombre de clics envoyes mais pas encore visibles en Bronze.
    # En cas d'egalite, un envoi est comptabilise avant le commit correspondant.
    timeline = sorted([(r['envoi'], 1) for r in rows] + [(r['commit'], -1) for r in rows],
                      key=lambda x: (x[0], -x[1]))
    attente = maximum = 0
    for _, variation in timeline:
        attente += variation
        maximum = max(maximum, attente)
    partitions = {str(p): sum(r['partition'] == p for r in rows) for p in range(3)}
    intervalle = max(envois) - min(envois)
    return {'clics_archives': len(rows), 'ids_distincts': len({r['event_id'] for r in rows}),
            'offsets_distincts': len({(r['partition'], r['offset']) for r in rows}),
            'premier_envoi_utc': datetime.fromtimestamp(min(envois), timezone.utc).isoformat(),
            'dernier_envoi_utc': datetime.fromtimestamp(max(envois), timezone.utc).isoformat(),
            'dernier_commit_utc': datetime.fromtimestamp(max(commits), timezone.utc).isoformat(),
            'debit_envoi_observe_clics_s': round((len(rows)-1) / intervalle, 3) if intervalle else None,
            'debit_envoi_a_dernier_commit_clics_s': round(len(rows) / (max(commits)-min(envois)), 3),
            'latence_mediane_s': round(statistics.median(latences), 3),
            'latence_p95_s': round(quantile(latences, .95), 3), 'latence_max_s': round(max(latences), 3),
            'retard_max_clics': maximum, 'retard_final_clics': attente,
            'rattrapage_apres_dernier_envoi_s': round(max(commits) - max(envois), 3),
            'produit_chaud_P00042': sum(r['product_id'] == 'P00042' for r in rows),
            'clics_par_partition_kafka': partitions}


if not (ARCHIVE / '_delta_log').exists():
    raise SystemExit('Demarrer spark-experience12 et attendre la creation de Bronze.')
result = {'execution_utc': RUN, 'chaine': 'pipeline etape 9 isole, Kafka -> Bronze',
          'configuration': {'spark': '3.5.3', 'master': 'local[2]', 'trigger_s': 10,
                            'partitions_kafka': 3, 'echelle_generateur': 0.1,
                            'prefixe_topics': 'experience12_', 'pause_apres_rattrapage_s': 15},
          'essais': []}
env = dict(os.environ, KAFKA_TOPIC_PREFIX='experience12_', PYTHONIOENCODING='utf-8')
env['PYTHONPATH'] = os.pathsep.join([str(ROOT / 'donnees_dependances_etape12'),
                                     str(ROOT / 'donnees_dependances'), env.get('PYTHONPATH', '')])
for i, (nom, scenario, debit, duree) in enumerate(experiences):
    seed = seed0 + i
    prefix = f'F{seed}-'
    expected = sum(int(debit * (1 + 9 * s / duree)) for s in range(duree)) if scenario == 'pic' else debit*duree
    cmd = [sys.executable, str(ROOT / 'generer_donnees_projet.py'), '--flux', '--cible', 'kafka',
           '--serveur', '127.0.0.1:9092', '--echelle', '0.1', '--graine', str(seed),
           '--scenario', scenario, '--debit', str(debit), '--duree', str(duree)]
    print(f'DEBUT {nom} graine={seed}, clics_attendus={expected}', flush=True)
    start = time.time()
    proc = subprocess.run(cmd, cwd=ROOT, env=env, text=True, encoding='utf-8', capture_output=True)
    end = time.time()
    record = {'nom': nom, 'scenario': scenario, 'graine': seed, 'debit_vise_clics_s': debit,
              'duree_visee_s': duree, 'clics_attendus': expected,
              'duree_processus_s': round(end-start, 3), 'code_retour': proc.returncode,
              'journal_producteur': proc.stdout[-2000:], 'erreur_producteur': proc.stderr[-1000:]}
    result['essais'].append(record)
    if proc.returncode:
        (OUT / f'{RUN}.json').write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding='utf-8')
        raise SystemExit(f'Producteur en erreur : {proc.stderr}')
    limite = time.monotonic() + 300
    while True:
        rows = [r for r in archive() if r['event_id'].startswith(prefix)]
        if len(rows) >= expected or time.monotonic() >= limite:
            break
        print(f'ATTENTE {nom}: {len(rows)}/{expected} clics en Bronze', flush=True)
        time.sleep(10)
    if rows:
        record.update(resume(rows))
    record['termine'] = len(rows) == expected and len({r['event_id'] for r in rows}) == expected
    (OUT / f'{RUN}.json').write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding='utf-8')
    print(f'FIN {nom}: {json.dumps(record, ensure_ascii=False)}', flush=True)
    if not record['termine']:
        raise SystemExit('Rattrapage incomplet ou doublons ; les essais suivants ne sont pas lances.')
    time.sleep(15)
print(f'EXPERIENCES_TERMINEES: {OUT / (RUN + ".json")}', flush=True)
