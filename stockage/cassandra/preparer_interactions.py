"""Préparer les clés Cassandra sans modifier le fichier source brut."""
import argparse
import csv
import json
from datetime import datetime
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', type=Path, default=Path('donnees_brutes/interactions.csv'))
    parser.add_argument('--sortie', type=Path, default=Path('donnees_brutes/cassandra_prepare'))
    args = parser.parse_args()
    args.sortie.mkdir(parents=True, exist_ok=True)
    champs = ['user_id', 'product_id', 'jour', 'event_ts', 'event_id',
              'session_id', 'event_type', 'ingestion_ts', 'order_id']
    bilan = {'lues': 0, 'preparees': 0, 'rejetees_cles_ou_dates': 0}
    with args.source.open(encoding='utf-8', newline='') as source, \
            (args.sortie / 'interactions.csv').open('w', encoding='utf-8', newline='') as sortie, \
            (args.sortie / 'rejets.csv').open('w', encoding='utf-8', newline='') as rejets:
        lecteur = csv.DictReader(source)
        ecrivain = csv.DictWriter(sortie, fieldnames=champs)
        rejet = csv.DictWriter(rejets, fieldnames=lecteur.fieldnames + ['motif_rejet'])
        ecrivain.writeheader()
        rejet.writeheader()
        for ligne in lecteur:
            bilan['lues'] += 1
            try:
                if any(not ligne.get(c, '').strip() for c in ('user_id', 'product_id', 'event_id')):
                    raise ValueError('identifiant requis manquant')
                event = datetime.strptime(ligne['event_ts'], '%Y-%m-%d %H:%M:%S')
                ingestion = datetime.strptime(ligne['ingestion_ts'], '%Y-%m-%d %H:%M:%S')
            except ValueError as exc:
                bilan['rejetees_cles_ou_dates'] += 1
                rejet.writerow({**ligne, 'motif_rejet': str(exc)})
                continue
            ligne['jour'] = event.date().isoformat()
            ligne['event_ts'] = event.strftime('%Y-%m-%dT%H:%M:%SZ')
            ligne['ingestion_ts'] = ingestion.strftime('%Y-%m-%dT%H:%M:%SZ')
            ecrivain.writerow({cle: ligne.get(cle, '') for cle in champs})
            bilan['preparees'] += 1
    (args.sortie / 'bilan.json').write_text(json.dumps(bilan, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(bilan, indent=2))


if __name__ == '__main__':
    main()
