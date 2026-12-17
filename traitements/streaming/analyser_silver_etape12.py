"""Mesure publication -> commit Silver pour les clics des scenarios termines."""
import argparse
import json
import statistics
from datetime import timezone
from pathlib import Path
from urllib.parse import unquote
import pyarrow.parquet as pq

p = argparse.ArgumentParser()
p.add_argument('mesures', type=Path)
p.add_argument('--sortie', type=Path, default=Path('resultats/experiences_etape12/latences_silver.json'))
a = p.parse_args()
mesures = json.loads(a.mesures.read_text(encoding='utf-8'))
table = Path('donnees_experience12/silver/clics_valides')
rows = []
for log in sorted((table / '_delta_log').glob('[0-9]' * 20 + '.json')):
    actions = [json.loads(line) for line in log.read_text(encoding='utf-8').splitlines()]
    if any('remove' in action for action in actions):
        raise SystemExit('La table doit etre en append sans suppressions.')
    info = next((x['commitInfo'] for x in actions if 'commitInfo' in x), None)
    if not info:
        continue
    commit = info['timestamp'] / 1000
    for action in actions:
        if 'add' not in action:
            continue
        for row in pq.read_table(table / unquote(action['add']['path']), columns=['event_id', 'ts_envoi']).to_pylist():
            if row['event_id'] and row['ts_envoi']:
                t = row['ts_envoi']
                envoi = (t if t.tzinfo else t.replace(tzinfo=timezone.utc)).timestamp()
                rows.append((row['event_id'], commit - envoi))
out = {'perimetre': 'Clics de Silver de la copie etape 9 ; commit Delta moins ts_envoi.',
       'limite': 'Les absents peuvent etre en attente ou exclus par le watermark ; cette lecture ne distingue pas ces causes.',
       'source_mesures': str(a.mesures), 'essais': []}
for e in mesures['essais']:
    prefix = f"F{e['graine']}-"
    valeurs = [(i, s) for i, s in rows if i.startswith(prefix)]
    lat = sorted(v for _, v in valeurs)
    if lat:
        pos = .95 * (len(lat)-1); low = int(pos); high = min(low+1, len(lat)-1)
        p95 = lat[low] + (lat[high]-lat[low])*(pos-low)
    out['essais'].append({'nom': e['nom'], 'attendus': e['clics_attendus'], 'lignes_silver': len(lat),
                          'ids_uniques': len({i for i, _ in valeurs}),
                          'manquants': e['clics_attendus'] - len({i for i, _ in valeurs}),
                          'latence_mediane_s': round(statistics.median(lat), 3) if lat else None,
                          'latence_p95_s': round(p95, 3) if lat else None,
                          'latence_max_s': round(max(lat), 3) if lat else None})
a.sortie.parent.mkdir(parents=True, exist_ok=True)
a.sortie.write_text(json.dumps(out, indent=2, ensure_ascii=False), encoding='utf-8')
print(json.dumps(out, ensure_ascii=False, indent=2))
