"""Identités non diffusibles dans SIRENE (« [Protégé] ») : jamais proposées comme contacts (02/12/2026)."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import v3_linkedin as LI, v3_validation as VALID


def test_nom_protege():
    assert LI.nom_protege("[Protégé]") and LI.nom_protege("[NON-DIFFUSIBLE]") and LI.nom_protege("[ND]")
    assert not LI.nom_protege("Ménard") and not LI.nom_protege("")


def test_representants_proteges_ecartes():
    r = {"statut": "Active", "confiance": "haute", "dirigeants": [],
         "dirigeants_insee": [{"nom": "[Protégé]", "prenom": "[Protégé]", "qualite": "Président de SAS"},
                              {"nom": "DURAND", "prenom": "Paul Marie", "qualite": "Directeur général"}]}
    LI.dirigeants_sirene([r])
    assert [d["nom_complet"] for d in r["dirigeants"]] == ["Paul Durand"]


def test_deja_en_memoire_masques_a_la_validation():
    data = {"dirigeants": [{"prenom": "[Protégé]", "nom": "[Protégé]", "nom_complet": "[Protégé] [Protégé]", "role": "1 CEO"},
                           {"nom_complet": "Paul Durand", "nom": "Durand", "role": "2 COO"}]}
    assert [d["nom_complet"] for d in VALID.nouveaux_dirigeants(data)] == ["Paul Durand"]
