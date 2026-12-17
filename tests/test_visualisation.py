"""Vérifie la lecture d'une table Delta après remplacement de son contenu."""
import sys
import tempfile
import unittest
from pathlib import Path

import pyarrow as pa
from deltalake import write_deltalake

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'visualisation'))
from donnees import requete, tables, version


class LectureDeltaTest(unittest.TestCase):
    def test_derniere_version_et_apercu(self):
        with tempfile.TemporaryDirectory() as temporaire:
            path = Path(temporaire) / 'ventes'
            write_deltalake(str(path), pa.table({'id': [1, 2, 3], 'montant': [10, 20, 30]}))
            self.assertEqual(version(path), 0)
            write_deltalake(str(path), pa.table({'id': [4, 5], 'montant': [40, 50]}), mode='overwrite')
            self.assertEqual(version(path), 1)
            self.assertIn('ventes', tables(Path(temporaire)))
            total = requete(path, 'SELECT COUNT(*) AS n, SUM(montant) AS total FROM donnees').iloc[0]
            self.assertEqual(int(total['n']), 2)
            self.assertEqual(int(total['total']), 90)
            apercu = requete(path, 'SELECT * FROM donnees LIMIT 1')
            self.assertEqual(len(apercu), 1)
            self.assertIn(int(apercu.iloc[0]['id']), (4, 5))


if __name__ == '__main__':
    unittest.main()
