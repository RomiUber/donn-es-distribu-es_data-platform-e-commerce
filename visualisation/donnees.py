"""Lecture des versions courantes des tables Delta du projet, en lecture seule."""
import os
from pathlib import Path

import duckdb
from deltalake import DeltaTable

RACINE = Path(os.environ.get('PROJET_RACINE', Path(__file__).resolve().parents[1])).resolve()


def parcours():
    result = {'Historique initial': RACINE / 'donnees_lakehouse'}
    exports = RACINE / 'donnees_lakehouse' / 'depuis_bases'
    if exports.is_dir():
        for dossier in sorted(exports.iterdir(), reverse=True):
            if dossier.is_dir() and any((dossier / x).is_dir() for x in ('bronze', 'silver', 'gold')):
                result[f'Export Cassandra et CockroachDB · {dossier.name}'] = dossier
    result['Streaming initial · étape 9'] = RACINE / 'donnees_streaming'
    result['Streaming contrôlé · étape 11'] = RACINE / 'donnees_streaming_etape11'
    return result


def couches(base):
    return {libelle: base / nom for libelle, nom in [('Bronze', 'bronze'), ('Silver', 'silver'),
                                                       ('Gold', 'gold'), ('Rejets', 'rejets')]
            if (base / nom).is_dir()}


def tables(dossier):
    if not dossier.is_dir():
        return {}
    return {p.name: p for p in sorted(dossier.iterdir()) if p.is_dir() and (p / '_delta_log').is_dir()}


def version(path):
    return DeltaTable(str(path)).version()


def requete(path, sql):
    """Le jeu de fichiers actif est résolu par Delta, jamais par un glob Parquet."""
    table = DeltaTable(str(path))
    dataset = table.to_pyarrow_dataset()
    con = duckdb.connect(database=':memory:')
    try:
        con.register('donnees', dataset)
        return con.execute(sql).fetchdf()
    finally:
        con.close()
