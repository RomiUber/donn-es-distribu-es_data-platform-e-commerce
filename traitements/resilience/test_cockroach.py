"""Test d'une panne brutale sur un cluster Docker de test a trois noeuds."""
import csv
import io
import json
import subprocess
import time
from datetime import datetime, timezone
from pathlib import Path

COMPOSE = ['docker', 'compose', '-f', 'infrastructure/docker/compose.resilience.yml']
OUT = Path('resultats/resilience')
OUT.mkdir(parents=True, exist_ok=True)
execution = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
result = {'execution_utc': execution, 'base': 'cluster isole ecommerce-resilience13', 'etapes': []}


def command(args, timeout=30):
    p = subprocess.run(args, text=True, encoding='utf-8', errors='replace', capture_output=True, timeout=timeout)
    if p.returncode:
        raise RuntimeError(f'{args}: {p.stderr}')
    return p.stdout.strip()


def sql(node, query):
    return command(COMPOSE + ['exec', '-T', node, '/cockroach/cockroach', 'sql', '--insecure',
                   '--host=' + node + ':26257', '--format=tsv', '--execute=' + query])


sql('node1', 'CREATE DATABASE IF NOT EXISTS essai_resilience; CREATE TABLE IF NOT EXISTS '
    'essai_resilience.public.commandes (id INT PRIMARY KEY, montant DECIMAL(10,2) NOT NULL)')
identifiant = int(time.time() * 1000)
sql('node1', f'INSERT INTO essai_resilience.public.commandes VALUES ({identifiant}, 49.90)')
limite = time.monotonic() + 180
while True:
    texte = sql('node1', 'SHOW RANGES FROM TABLE essai_resilience.public.commandes WITH DETAILS')
    lignes = list(csv.DictReader(io.StringIO(texte), delimiter='\t'))
    if lignes and all(len(r['voting_replicas'].strip('{}').split(',')) >= 3 for r in lignes):
        break
    if time.monotonic() > limite:
        raise SystemExit('Trois replicas votants non observes ; panne non declenchee.')
    time.sleep(5)
result['etapes'].append({'phase': 'avant_panne', 'ranges': lignes,
                         'statut_noeuds': command(COMPOSE + ['exec', '-T', 'node1', '/cockroach/cockroach',
                                                             'node', 'status', '--insecure', '--host=node1:26257'])})
print('REPLICATION_3_NOEUDS_CONFIRMEE', flush=True)
debut = time.monotonic()
result['debut_panne_utc'] = datetime.now(timezone.utc).isoformat()
arrete = False
try:
    command(COMPOSE + ['kill', '-s', 'KILL', 'node1'])
    arrete = True
    tentatives = []
    limite = time.monotonic() + 120
    while True:
        try:
            texte = sql('node2', f'UPSERT INTO essai_resilience.public.commandes VALUES ({identifiant+1}, 19.90); '
                        f'SELECT id, montant FROM essai_resilience.public.commandes WHERE id IN ({identifiant}, {identifiant+1}) ORDER BY id')
            if str(identifiant) not in texte or str(identifiant + 1) not in texte:
                raise RuntimeError('Les deux lignes attendues ne sont pas toutes presentes.')
            break
        except (RuntimeError, subprocess.TimeoutExpired) as exc:
            tentatives.append(str(exc)[-500:])
            if time.monotonic() >= limite:
                raise
            time.sleep(2)
    result['panne'] = {'node_arrete': 'node1', 'lecture_et_ecriture_sur': 'node2',
                       'resultat_sql': texte, 'secondes_jusque_premier_succes': round(time.monotonic()-debut, 3),
                       'echecs_avant_succes': tentatives}
    print('LECTURE_ECRITURE_REUSSIES_NOEUD_ARRETE', flush=True)
finally:
    if arrete:
        command(COMPOSE + ['start', 'node1'])
        result['relance_node1_utc'] = datetime.now(timezone.utc).isoformat()
        (OUT / f'cockroach_{execution}.json').write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding='utf-8')
if arrete:
    limite = time.monotonic() + 90
    while True:
        try:
            result['apres_redemarrage'] = sql('node1', f'SELECT id, montant FROM essai_resilience.public.commandes '
                                              f'WHERE id IN ({identifiant}, {identifiant+1}) ORDER BY id')
            if str(identifiant) in result['apres_redemarrage'] and str(identifiant+1) in result['apres_redemarrage']:
                break
        except (RuntimeError, subprocess.TimeoutExpired):
            pass
        if time.monotonic() > limite:
            raise SystemExit('Noeud redemarre mais lecture non confirmee dans le delai.')
        time.sleep(3)
    (OUT / f'cockroach_{execution}.json').write_text(json.dumps(result, indent=2, ensure_ascii=False), encoding='utf-8')
    print('TEST_COCKROACH_TERMINE', flush=True)
