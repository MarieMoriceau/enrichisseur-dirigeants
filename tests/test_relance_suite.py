"""Relance d'une seule suite d'un lancement (02/12/2026). Lancer : python3 -m pytest tests/"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import v3

IDX = [{"page": "a", "lancement": "organizations-1702184-4103 (suite 20/27)"},
       {"page": "b", "lancement": "organizations-1702184-4103 (suite 19/27)"},
       {"page": "c", "lancement": "organizations-1702184-4103"},
       {"page": "d", "lancement": "Prosp terrain 17/11/26;organizations-1702184-4103 (suite 20/27)"}]


def test_une_suite_seulement():
    assert [e["page"] for e in v3.fiches_du_lancement(IDX, "organizations-1702184-4103 (suite 20/27)")] == ["a", "d"]


def test_fichier_entier_sans_suite():
    assert len(v3.fiches_du_lancement(IDX, "organizations-1702184-4103")) == 4
    assert [e["page"] for e in v3.fiches_du_lancement(IDX, "Prosp terrain 17:11:26")] == ["d"]
