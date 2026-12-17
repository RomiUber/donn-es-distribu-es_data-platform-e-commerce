"""Resume les rapports de progression Spark collectes pour l'experience isolee."""
import json
import statistics
from collections import defaultdict
from pathlib import Path

source = Path('donnees_experience12/metrics/progress.jsonl')
sortie = Path('resultats/experiences_etape12/progres_spark.json')
groupes = defaultdict(list)
vus = set()
with source.open(encoding='utf-8') as f:
    for line in f:
        p = json.loads(line)
        if not p.get('numInputRows'):
            continue
        key = (p.get('runId'), p.get('query_name'), p.get('batchId'))
        if key in vus:
            continue
        vus.add(key)
        groupes[p['query_name']].append(p)
out = {'perimetre': 'Rapports disponibles dans le fichier local, tous essais et echauffement confondus.',
       'limite': 'Collecte potentiellement incomplete ; lots et scenarios peuvent se chevaucher et les requetes avancent independamment.',
       'requetes': {}}
for nom, lots in groupes.items():
    durees = [(p.get('durationMs') or {}).get('triggerExecution', 0) for p in lots]
    debits = [p.get('processedRowsPerSecond', 0) for p in lots]
    out['requetes'][nom] = {'micro_lots_non_vides': len(lots),
                            'lignes_lues': sum(p['numInputRows'] for p in lots),
                            'duree_mediane_ms': statistics.median(durees), 'duree_max_ms': max(durees),
                            'micro_lots_superieurs_a_10s': sum(x > 10000 for x in durees),
                            'debit_median_traitement_lignes_s': statistics.median(debits),
                            'lignes_ecartees_watermark_signalees': sum(
                                (s.get('numRowsDroppedByWatermark', 0) or 0)
                                for p in lots for s in p.get('stateOperators', []))}
sortie.parent.mkdir(parents=True, exist_ok=True)
sortie.write_text(json.dumps(out, indent=2, ensure_ascii=False), encoding='utf-8')
print(json.dumps(out, indent=2, ensure_ascii=False))
