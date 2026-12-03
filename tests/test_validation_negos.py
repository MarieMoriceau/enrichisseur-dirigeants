"""Les négos valident toute la fiche de leurs sociétés (03/12/2026) : adresse, SIREN, page LinkedIn, contacts CRM,
doublons, relance. Écran admin filtré sur leurs sociétés. Lancer : python3 -m pytest tests/test_validation_negos.py"""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from fastapi import FastAPI
from fastapi.testclient import TestClient

import v3, v3_equipe as EQ, v3_memoire as MEM, v3_validation as VALID, v3_doublons as D
from tests.test_negos import EQUIPE, soc

A_MARINE, A_RICHARD = "a" * 32, "b" * 32
SOCS = {A_MARINE: soc("Alan", negos="Marine", page=A_MARINE), A_RICHARD: soc("Ulule", negos="Richard", page=A_RICHARD)}


def _app(monkeypatch):
    ecrit = []
    async def membres(forcer=False):
        return EQUIPE
    async def toutes(recent=0):
        return [dict(s) for s in SOCS.values()]
    async def une(pid):
        return dict(SOCS[pid]) if pid in SOCS else None
    async def maj(pid, props):
        ecrit.append((pid, props))
        return {"page": pid}
    async def colonne(nom, genre="rich_text"):
        return True
    async def rien(*a, **k):
        return None
    monkeypatch.setattr(EQ, "membres", membres)
    monkeypatch.setattr(VALID, "_toutes", toutes); monkeypatch.setattr(VALID, "_une", une)
    monkeypatch.setattr(VALID, "_maj", maj); monkeypatch.setattr(VALID, "assurer_colonne", colonne)
    monkeypatch.setattr(VALID, "_assurer_colonnes_ecart", rien)
    import v3_sirene as SIRENE
    monkeypatch.setattr(SIRENE, "appliquer_en_fond", rien)
    app = FastAPI(); app.include_router(VALID.router); app.include_router(v3.router); app.include_router(D.router)
    return TestClient(app, base_url="https://testserver"), ecrit


def _cookie(c, role, mail):
    c.cookies.set(VALID.COOKIE, VALID._jeton(role, mail))


def test_page_validation_ouverte_au_nego(monkeypatch):
    c, _ = _app(monkeypatch)
    _cookie(c, "nego", "mbureau@equation-sie.com")
    r = c.get("/v3/validation", follow_redirects=False)
    assert r.status_code == 200 and 'ROLE = "negos"' in r.text and 'MOI = "Marine"' in r.text
    assert [s["nom"] for s in c.get("/v3/validation/api/societes").json()["societes"]] == ["Alan"]


def test_lien_mene_le_nego_a_la_validation(monkeypatch):
    c, _ = _app(monkeypatch)
    import time
    t = VALID._jeton_lien("mbureau@equation-sie.com", int(time.time()) + 600)
    r = c.get(f"/v3/connexion/lien?t={t}&suite=/v3/validation", follow_redirects=False)
    assert r.headers["location"] == "/v3/validation"                  # plus renvoyé de force vers /v3/contacts
    r = c.get(f"/v3/connexion/lien?t={t}", follow_redirects=False)
    assert r.headers["location"] == "/v3/validation"                  # page d'arrivée par défaut


def test_nego_valide_sa_societe_pas_celle_des_autres(monkeypatch):
    c, ecrit = _app(monkeypatch)
    _cookie(c, "nego", "mbureau@equation-sie.com")
    corps = {"statut": "Société validée", "adresse": "117 quai de Valmy, 75010 Paris"}
    r = c.post(f"/v3/validation/api/societe/{A_RICHARD}", json=corps)
    assert r.status_code == 404 and not ecrit                        # celle de Richard : refusée, rien d'écrit
    r = c.post(f"/v3/validation/api/societe/{A_MARINE}", json=corps)
    assert r.status_code == 200
    props = ecrit[-1][1]
    assert props["Validation"]["select"]["name"] == "Société validée"
    assert props["Validée par"]["rich_text"][0]["text"]["content"] == "Marine"


def test_corrections_reservees_aux_siennes(monkeypatch):
    c, ecrit = _app(monkeypatch)
    _cookie(c, "nego", "rabou-khalil@equation-sie.com")
    # SIREN, page LinkedIn, nom, base quali, début de bail, doublons, relance : 404 sur la société de Marine
    for url, corps in [("siren", {"siren": "443061841"}), ("page-linkedin", {"url": ""}), ("nom", {"nom": "Alan SA"}),
                       ("base-quali", {"valeur": "YES"}), ("debut-bail", {"date": ""}), ("relancer", {}),
                       ("doublons", {"action": "pas un doublon", "ids": ["1"]}), ("contacts", {"decisions": []})]:
        r = c.post(f"/v3/validation/api/{url}/{A_MARINE}", json=corps)
        assert r.status_code == 404, url
    assert c.get(f"/v3/validation/api/societe/{A_MARINE}").status_code == 404
    assert not ecrit
    # sur la sienne : la correction du nom passe
    r = c.post(f"/v3/validation/api/nom/{A_RICHARD}", json={"nom": "Ulule SAS"})
    assert r.status_code == 200 and ecrit


def test_outils_admin_toujours_fermes(monkeypatch):
    c, _ = _app(monkeypatch)
    _cookie(c, "nego", "mbureau@equation-sie.com")
    assert c.get("/v3/validation/api/reprendre-listes").status_code == 403
    assert c.post("/v3/validation/api/relancer-corriges", json={}).status_code == 403


def test_admin_et_anonyme(monkeypatch):
    c, ecrit = _app(monkeypatch)
    assert c.post(f"/v3/validation/api/nom/{A_MARINE}", json={"nom": "X Y"}).status_code == 401   # pas connecté
    _cookie(c, "admin", "mmoriceau@equation-sie.com")
    assert c.post(f"/v3/validation/api/nom/{A_RICHARD}", json={"nom": "Ulule SAS"}).status_code == 200
    assert len(c.get("/v3/validation/api/societes").json()["societes"]) == 2
