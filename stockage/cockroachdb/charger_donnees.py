"""Charge les données synthétiques valides dans CockroachDB en lots."""
import argparse
import json
from pathlib import Path
import pandas as pd
import psycopg


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--donnees', type=Path, default=Path('donnees_brutes'))
    ap.add_argument('--url', default='postgresql://root@127.0.0.1:26257/ecommerce?sslmode=disable&connect_timeout=10')
    args = ap.parse_args()
    p = args.donnees
    out = p / 'cockroach_prepare'
    out.mkdir(parents=True, exist_ok=True)
    clients = set(pd.read_csv(p / 'clients.csv', dtype=str).user_id)
    produits = set(pd.read_csv(p / 'produits.csv', dtype=str).product_id)
    bilan = {}

    def lire(nom, cle):
        df = pd.read_csv(p / f'{nom}.csv', dtype=str).fillna('')
        bilan[nom] = {'lues': len(df)}
        if cle:
            dup = df.duplicated(cle, keep='first')
            bilan[nom]['doublons_ecartes'] = int(dup.sum())
            df = df.loc[~dup].copy()
        return df

    def filtrer(df, masque, nom):
        masque = masque.fillna(False)
        df.loc[~masque].to_csv(out / f'{nom}_rejets.csv', index=False)
        bilan[nom]['rejets'] = int((~masque).sum())
        bilan[nom]['retenues'] = int(masque.sum())
        return df.loc[masque].copy()

    commandes = lire('commandes', 'order_id')
    montant = pd.to_numeric(commandes.montant, errors='coerce')
    nb = pd.to_numeric(commandes.nb_articles, errors='coerce')
    commandes = filtrer(commandes, commandes.order_id.ne('') & commandes.user_id.isin(clients)
                        & montant.ge(0) & nb.gt(0) & nb.mod(1).eq(0)
                        & commandes.statut.isin(['payee', 'en_attente', 'annulee', 'remboursee'])
                        & pd.to_datetime(commandes.date_commande, errors='coerce').notna(), 'commandes')
    orders = set(commandes.order_id)
    lignes = lire('lignes_commande', None)
    lignes['numero_ligne'] = lignes.groupby('order_id', sort=False).cumcount() + 1
    qte = pd.to_numeric(lignes.quantite, errors='coerce')
    prix = pd.to_numeric(lignes.prix_unitaire, errors='coerce')
    lignes = filtrer(lignes, lignes.order_id.isin(orders) & lignes.product_id.isin(produits)
                      & qte.gt(0) & qte.mod(1).eq(0) & prix.ge(0), 'lignes_commande')
    paiements = lire('paiements', 'payment_id')
    paiements = paiements.merge(commandes[['order_id', 'montant', 'date_commande']],
                                on='order_id', how='left', suffixes=('', '_commande'))
    pm = pd.to_numeric(paiements.montant, errors='coerce')
    cm = pd.to_numeric(paiements.montant_commande, errors='coerce')
    pdte = pd.to_datetime(paiements.date_paiement, errors='coerce')
    cdte = pd.to_datetime(paiements.date_commande, errors='coerce')
    paiements = filtrer(paiements, paiements.payment_id.ne('') & paiements.order_id.isin(orders)
                        & pm.ge(0) & pm.eq(cm) & pdte.ge(cdte) & paiements.moyen.ne('')
                        & paiements.statut.isin(['valide', 'echoue', 'en_cours', 'rembourse'])
                        & ~paiements.duplicated('order_id', keep='first'), 'paiements')

    specs = [
        ('commandes', commandes, ['order_id','user_id','montant','statut','date_commande','nb_articles']),
        ('lignes_commande', lignes, ['order_id','numero_ligne','product_id','quantite','prix_unitaire']),
        ('paiements', paiements, ['payment_id','order_id','montant','statut','moyen','date_paiement']),
    ]
    with psycopg.connect(args.url) as conn:
        for table, df, columns in specs:
            sql = f"INSERT INTO {table} ({','.join(columns)}) VALUES ({','.join(['%s'] * len(columns))}) ON CONFLICT DO NOTHING"
            rows = list(df[columns].itertuples(index=False, name=None))
            for start in range(0, len(rows), 1000):
                with conn.cursor() as cur:
                    cur.executemany(sql, rows[start:start + 1000])
                conn.commit()
            print(f'{table}: {len(rows)} lignes soumises')
    (out / 'bilan.json').write_text(json.dumps(bilan, indent=2, ensure_ascii=False), encoding='utf-8')
    print(json.dumps(bilan, indent=2, ensure_ascii=False))


if __name__ == '__main__':
    main()
