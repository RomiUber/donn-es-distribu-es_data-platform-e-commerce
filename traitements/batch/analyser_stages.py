"""Extrait les stages effectivement soumis et leurs taches d'un journal Spark."""
import argparse
import hashlib
import json
import statistics
from pathlib import Path

p = argparse.ArgumentParser()
p.add_argument('journal', type=Path)
p.add_argument('--sortie', type=Path, default=Path('resultats/spark_batch/stages_skew.json'))
a = p.parse_args()
stages = {}
digest = hashlib.sha256()
with a.journal.open('rb') as f:
    for raw in f:
        digest.update(raw)
        e = json.loads(raw)
        typ = e.get('Event')
        if typ == 'SparkListenerStageSubmitted':
            info = e['Stage Info']
            groupe = (e.get('Properties') or {}).get('spark.jobGroup.id', '')
            if groupe.startswith('skew_'):
                stages[(info['Stage ID'], info['Stage Attempt ID'])] = {
                    'groupe': groupe, 'stage_id': info['Stage ID'], 'tentative': info['Stage Attempt ID'],
                    'nom': info['Stage Name'], 'taches': []}
        elif typ == 'SparkListenerTaskEnd':
            stage = stages.get((e.get('Stage ID'), e.get('Stage Attempt ID')))
            if not stage or (e.get('Task End Reason') or {}).get('Reason') != 'Success':
                continue
            info = e['Task Info']; m = e.get('Task Metrics') or {}
            rd = m.get('Shuffle Read Metrics') or {}; wr = m.get('Shuffle Write Metrics') or {}
            stage['taches'].append({'partition': info.get('Partition ID', info.get('Index')),
                                    'duree_ms': info['Finish Time'] - info['Launch Time'],
                                    'shuffle_lu_octets': rd.get('Remote Bytes Read', 0) + rd.get('Local Bytes Read', 0),
                                    'shuffle_ecrit_octets': wr.get('Shuffle Bytes Written', 0)})

out = {'journal_local': str(a.journal), 'sha256_journal': digest.hexdigest(),
       'methode': 'Stages soumis par groupe de jobs, tentatives et taches reussies conservees individuellement.',
       'stages': []}
for stage in stages.values():
    durations = [t['duree_ms'] for t in stage['taches']]
    stage['nombre_taches'] = len(durations)
    stage['duree_tache_mediane_ms'] = statistics.median(durations) if durations else None
    stage['duree_tache_max_ms'] = max(durations) if durations else None
    stage['shuffle_lu_octets'] = sum(t['shuffle_lu_octets'] for t in stage['taches'])
    stage['shuffle_ecrit_octets'] = sum(t['shuffle_ecrit_octets'] for t in stage['taches'])
    out['stages'].append(stage)
if not out['stages']:
    raise SystemExit('Aucun stage skew trouve dans ce journal.')
a.sortie.parent.mkdir(parents=True, exist_ok=True)
a.sortie.write_text(json.dumps(out, indent=2, ensure_ascii=False), encoding='utf-8')
print(f'{len(out["stages"])} stages sauvegardes dans {a.sortie}')
