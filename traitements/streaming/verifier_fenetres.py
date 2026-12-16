"""Compare les fenêtres Gold finalisées aux événements Silver archivés."""
import json
from pathlib import Path
from urllib.parse import unquote
import pandas as pd
import pyarrow.parquet as pq

base = Path('donnees_streaming')


def lire_table(relative):
    table = base / relative
    frames = []
    for journal in sorted((table / '_delta_log').glob('[0-9]' * 20 + '.json')):
        for ligne in journal.read_text(encoding='utf-8').splitlines():
            action = json.loads(ligne)
            if 'remove' in action:
                raise RuntimeError(f'Suppression Delta non prise en charge : {journal}')
            if 'add' in action:
                frames.append(pq.read_table(table / unquote(action['add']['path'])).to_pandas())
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


clics = lire_table('silver/clics_valides')
gold_clics = lire_table('gold/clics_par_produit_1min')
clics['debut_fenetre'] = pd.to_datetime(clics.event_ts).dt.floor('min')
attendu_clics = clics.groupby(['debut_fenetre', 'product_id']).size().rename('attendu').reset_index()
comparaison = gold_clics.merge(attendu_clics, on=['debut_fenetre', 'product_id'], how='left')
diff_clics = int((comparaison.nombre_clics != comparaison.attendu).sum())
payments = lire_table('silver/paiements_valides')
gold_payments = lire_table('gold/paiements_5min')
payments = payments[payments.statut == 'valide'].copy()
payments['debut_fenetre'] = pd.to_datetime(payments.event_ts).dt.floor('5min')
attendu = payments.groupby('debut_fenetre').agg(attendu_montant=('montant', 'sum'), attendu_nombre=('montant', 'size')).reset_index()
comparaison_p = gold_payments.merge(attendu, on='debut_fenetre', how='left')
diff_pay = int(((comparaison_p.montant_paiements != comparaison_p.attendu_montant)
                | (comparaison_p.nombre_paiements != comparaison_p.attendu_nombre)).sum())
resultat = {'fenetres_clics_comparees': len(gold_clics), 'fenetres_clics_incoherentes': diff_clics,
            'fenetres_paiements_comparees': len(gold_payments), 'fenetres_paiements_incoherentes': diff_pay}
Path('resultats/streaming/fenetres.json').write_text(json.dumps(resultat, indent=2), encoding='utf-8')
print(json.dumps(resultat, indent=2))
assert len(gold_clics) > 0 and len(gold_payments) > 0 and diff_clics == 0 and diff_pay == 0
