"""Doublons de la société dans HubSpot (22/12/2026). Lancer : python3 -m pytest tests/"""
import json, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fastapi import FastAPI
from fastapi.testclient import TestClient
import v3_doublons as D, v3_hubspot as HS, v3_memoire as MEM, v3_validation as VALID
from faux_hubspot import FauxHubspot, brancher

PAGE = "0123456789abcdef0123456789abcdef"
URL = f"/v3/validation/api/doublons/{PAGE}"
A, B, Z = "475000000001", "475000000002", "475000000003"


def _client(monkeypatch, colonne_ok=True):
    hs = brancher(monkeypatch, FauxHubspot(
        societes={A: {"name": "Botify", "domain": "botify.com", "address": "22 Rue Royale", "zip": "75008", "city": "Paris", HS.PROP_ANCIEN_ID: "4101",
                      "linkedin": "https://linkedin.com/company/botify", "num_associated_deals": "1", "num_associated_contacts": "2"},
                  B: {"name": "BOTIFY", "address": "5 rue du Mail, 75002 Paris", HS.PROP_ANCIEN_ID: "5200"},
                  Z: {"name": "Botify Labs Holding Group"}},
        contacts={"1": {"firstname": "Adrien", "lastname": "Ménard", "jobtitle": "CEO"}, "2": {"firstname": "Léa", "lastname": "S", "jobtitle": "Stagiaire"},
                  "3": {"firstname": "Paul", "lastname": "Durand", "jobtitle": "Directeur Général"}},
        liens=[("1", A), ("2", A), ("3", B)]))
    etat = {"doublons_hs": "", "doublons_ancien": ""}
    async def une(pid):
        return {"page": pid, "nom": "Botify", "siren": "", "domaine": "botify.com", **etat}
    async def lire(pid):
        return {"id": "4101"}                                          # mémoire d'avant le 22/12
    async def colonne(nom, genre="rich_text"):
        return colonne_ok
    async def maj(pid, props):
        etat["doublons_hs"] = props[D.COLONNE]["rich_text"][0]["text"]["content"]
        return {}
    monkeypatch.setattr(VALID, "_refus", lambda req, besoin: None)
    monkeypatch.setattr(VALID, "_une", une); monkeypatch.setattr(MEM, "lire", lire)
    monkeypatch.setattr(VALID, "assurer_colonne", colonne); monkeypatch.setattr(VALID, "_maj", maj)
    app = FastAPI(); app.include_router(D.router)
    return TestClient(app), etat, hs


def test_fiches_du_meme_nom(monkeypatch):
    c, _, _ = _client(monkeypatch)
    j = c.get(URL).json()
    f = {x["id"]: x for x in j["fiches"]}
    assert list(f) == [A, B] and j["id_connu"] == A and f[A]["connue"] and not f[B]["connue"]      # pas « Botify Labs Holding Group »
    assert f[A]["sites"] == ["botify.com"] and f[A]["linkedin"] == ["https://linkedin.com/company/botify"] and f[A]["affaires"] == 1
    assert [p["nom"] for p in f[A]["dirigeants"]] == ["Adrien Ménard"] and f[A]["autres_personnes"] == 1
    assert f[B]["adresse"] == "5 rue du Mail, 75002 Paris" and f[B]["dirigeants"][0]["nom"] == "Paul Durand"


def test_fusion_confirmee_et_notee(monkeypatch):
    c, etat, hs = _client(monkeypatch)
    corps = {"action": "fusionner", "garder": B, "fusionner": [A]}
    assert c.post(URL, json=corps).status_code == 400 and hs.ecritures() == []                     # sans confirmation
    d = c.post(URL, json=corps | {"confirmer": True}).json()["decision"]
    assert d["fusionnes"] == [A] and d["garde"] in hs.o["companies"] and d["garde"] not in (A, B)  # nouvel identifiant HubSpot
    for i in (A, B, "4101", ""):                                                                   # tout ce que la mémoire peut encore porter
        assert D.id_garde(etat, i) == d["garde"]
    assert D.id_garde(etat, "777") == "777"
    assert c.get(URL).json()["id_connu"] == d["garde"]
    r = c.post(URL, json={"action": "fusionner", "garder": d["garde"], "fusionner": [A], "confirmer": True})
    assert r.status_code == 400 and "déjà fusionnée" in r.json()["erreur"]


def test_fusion_refusee_si_nom_different_ou_sans_colonne(monkeypatch):
    c, _, hs = _client(monkeypatch)
    r = c.post(URL, json={"action": "fusionner", "garder": A, "fusionner": [Z], "confirmer": True})
    assert r.status_code == 400 and "nom différent" in r.json()["erreur"] and hs.ecritures() == []
    c, _, hs = _client(monkeypatch, colonne_ok=False)
    r = c.post(URL, json={"action": "fusionner", "garder": A, "fusionner": [B], "confirmer": True})
    assert r.status_code == 502 and hs.ecritures() == []                                           # irréversible : rien sans trace


def test_pas_un_doublon(monkeypatch):
    c, etat, _ = _client(monkeypatch)
    assert c.post(URL, json={"action": "pas un doublon", "ids": [B]}).json()["ok"]
    assert c.get(URL).json()["pas_doublons"] == [B] and D.id_garde(etat, "4101") == "4101"


def test_decisions_de_l_ancien_crm_reprises(monkeypatch):
    c, etat, _ = _client(monkeypatch)
    etat["doublons_ancien"] = json.dumps([{"action": "pas un doublon", "ids": ["5200"]}])
    assert c.get(URL).json()["pas_doublons"] == [B]
    assert D.id_garde({"doublons_ancien": json.dumps([{"action": "fusionné", "garde": "5200", "fusionnes": ["4101"]}])}, "4101") == "5200"
