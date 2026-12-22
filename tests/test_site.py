"""Site internet corrigé à la main (03/12/2026) : colonne « Domaine » + « Site corrigé ».
Lancer : python3 -m pytest tests/test_site.py"""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from fastapi import FastAPI
from fastapi.testclient import TestClient

import v3_validation as VALID, v3_envoi_hubspot as ENVOI

PAGE = "a" * 32


def test_domaine_propre():
    assert VALID.domaine_propre("https://www.Exemple.fr/contact") == "exemple.fr"
    assert VALID.domaine_propre("instadeep.com") == "instadeep.com"
    assert VALID.domaine_propre("exemple") == "" and VALID.domaine_propre("") == ""


def test_site_corrige_de():
    assert VALID.site_corrige_de("x.fr", "")["domaine"] == "x.fr"
    r = VALID.site_corrige_de("", json.dumps({"avant": "asi-informatique.fr", "aucun": True}))
    assert r["sans_site"] and r["domaine"] == ""


def _app(monkeypatch):
    etat = {"Domaine": "asi-informatique.fr", "Site corrigé": ""}
    async def une(pid):
        return {"page": pid, "nom": "INSTADEEP", **VALID.site_corrige_de(etat["Domaine"], etat["Site corrigé"])}
    async def maj(pid, props):
        for k in ("Domaine", "Site corrigé"):
            etat[k] = props[k]["rich_text"][0]["text"]["content"] if props[k]["rich_text"] else ""
        return {}
    async def colonne(nom, genre="rich_text"):
        return True
    async def ok(req, pid):
        return None
    monkeypatch.setattr(VALID, "_une", une); monkeypatch.setattr(VALID, "_maj", maj)
    monkeypatch.setattr(VALID, "assurer_colonne", colonne); monkeypatch.setattr(VALID, "refus_societe", ok)
    app = FastAPI(); app.include_router(VALID.router)
    return TestClient(app), etat


def test_corriger_puis_aucun_puis_retirer(monkeypatch):
    c, etat = _app(monkeypatch)
    r = c.post(f"/v3/validation/api/site/{PAGE}", json={"site": "https://www.instadeep.com/"})
    assert r.status_code == 200 and etat["Domaine"] == "instadeep.com"
    assert json.loads(etat["Site corrigé"])["avant"] == "asi-informatique.fr"
    assert c.post(f"/v3/validation/api/site/{PAGE}", json={"site": "n'importe quoi"}).status_code == 400
    r = c.post(f"/v3/validation/api/site/{PAGE}", json={"aucun": True}).json()
    assert r["sans_site"] and etat["Domaine"] == ""
    assert json.loads(etat["Site corrigé"])["avant"] == "asi-informatique.fr"     # le site d'origine reste connu
    c.post(f"/v3/validation/api/site/{PAGE}", json={"retirer": True})
    assert etat["Domaine"] == "asi-informatique.fr" and etat["Site corrigé"] == ""


def test_envoi_vide_le_site_faux():
    voulu, _ = ENVOI.props_societe({"Company Domain Name": "", "_sans_site": True})
    faux = {"properties": {"domain": "asi-informatique.fr", "website": "www.asi-informatique.fr"}}
    assert ENVOI.differences(voulu, faux) == {"domain": "", "website": ""}
    voulu, _ = ENVOI.props_societe({"Company Domain Name": ""})                    # site inconnu : on n'efface rien
    assert ENVOI.differences(voulu, faux) == {}
