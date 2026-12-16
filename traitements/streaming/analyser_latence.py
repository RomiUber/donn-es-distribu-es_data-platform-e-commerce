"""Mesure publication -> commit Delta à partir des fichiers ajoutés et du journal."""
import json
import statistics
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import unquote
import pyarrow.parquet as pq

base = Path('donnees_streaming')
sortie = Path('resultats/streaming')
sortie.mkdir(parents=True, exist_ok=True)


def lire_versions(table):
    # Ce calcul suppose des tables en append sans suppressions de fichiers.
    for journal in sorted((table / '_delta_log').glob('[0-9]' * 20 + '.json')):
        actions = [json.loads(l) for l in journal.read_text(encoding='utf-8').splitlines()]
        if any('remove' in a for a in actions):
            raise RuntimeError(f'Suppression Delta non prise en charge : {journal}')
        info = next((a['commitInfo'] for a in actions if 'commitInfo' in a), None)
        if not info:
            continue
        instant = datetime.fromtimestamp(info['timestamp'] / 1000, tz=timezone.utc)
        for action in actions:
            if 'add' in action:
                yield instant, table / unquote(action['add']['path'])


stats = {}
clicks = {'F42-': [], 'F43-': []}
for commit, fichier in lire_versions(base / 'bronze/archive_kafka'):
    for ligne in pq.read_table(fichier, columns=['topic', 'valeur_json']).to_pylist():
        if ligne['topic'] != 'clicks':
            continue
        event = json.loads(ligne['valeur_json'])
        for prefixe, valeurs in clicks.items():
            if event.get('event_id', '').startswith(prefixe):
                envoi = datetime.fromisoformat(event['ts_envoi'].replace('Z', '+00:00'))
                valeurs.append((envoi, commit, (commit - envoi).total_seconds()))
for prefixe, valeurs in clicks.items():
    if valeurs:
        premier = min(x[0] for x in valeurs)
        dernier_envoi = max(x[0] for x in valeurs)
        dernier_commit = max(x[1] for x in valeurs)
        intervalle = (dernier_commit - premier).total_seconds()
        stats[prefixe] = {'evenements': len(valeurs), 'premier_envoi_utc': premier.isoformat(),
                          'dernier_envoi_utc': dernier_envoi.isoformat(),
                          'dernier_commit_utc': dernier_commit.isoformat(),
                          'rattrapage_apres_dernier_envoi_s': (dernier_commit - dernier_envoi).total_seconds(),
                          'intervalle_s': intervalle,
                          'debit_moyen_publication_a_dernier_commit_par_s': len(valeurs) / intervalle,
                          'delai_commit_mediane_s': statistics.median(x[2] for x in valeurs),
                          'delai_commit_max_s': max(x[2] for x in valeurs)}
for nom in ('clics_par_produit_1min', 'paiements_5min'):
    vals = []
    for commit, fichier in lire_versions(base / 'gold' / nom):
        for row in pq.read_table(fichier, columns=['dernier_envoi']).to_pylist():
            ts = row['dernier_envoi']
            if ts is not None:
                vals.append((commit - ts.replace(tzinfo=timezone.utc)).total_seconds())
    if vals:
        stats[nom] = {'fenetres': len(vals), 'delai_dernier_envoi_vers_commit_mediane_s': statistics.median(vals),
                      'delai_dernier_envoi_vers_commit_max_s': max(vals)}
(sortie / 'latences.json').write_text(json.dumps(stats, indent=2, ensure_ascii=False), encoding='utf-8')
print(json.dumps(stats, indent=2, ensure_ascii=False))
