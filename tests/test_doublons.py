"""Doublons de la société dans Pipedrive (01/12/2026). Lancer : python3 -m pytest tests/"""
import asyncio, json, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import httpx
from fastapi import FastAPI
from fastapi.testclient import TestClient
import v3, v3_doublons as D, v3_validation as VALID, v3_memoire as MEM, v3_linkedin as LI

ORGS = {
    "4101": {"id": 4101, "name": "Botify", "address": "22 Rue Royale, 75008 Paris", "web": "botify.com", "li": "linkedin.com/company/botify",
             "open_deals_count": 1, "closed_deals_count": 0, "owner_id": {"name": "michel bastian"}, "add_time": "2019-05-02 10:00:00"},
    "5200": {"id": 5200, "name": "BOTIFY", "address": "5 rue du Mail, 75002 Paris", "web": "", "li": "",
             "open_deals_count": 0, "closed_deals_count": 0, "add_time": "2023-01-10 10:00:00"},
    "7000": {"id": 7000, "name": "Botify Labs Holding Group", "address": "Lyon"},
}
PERS = {"4101": [{"id": 1, "name": "Adrien Ménard", "job_title": "CEO"}, {"id": 2, "name": "Léa Stagiaire", "job_title": "Stagiaire"}],
        "5200": [{"id": 3, "name": "Paul Durand", "job_title": "Directeur Général"}],
        "7000": [{"id": 4, "name": "Emily Grimshaw", "job_title": None, "fct": "Avocat Associé"}, {"id": 5, "name": "Marion Ngo", "fct": None}]}


def _client(monkeypatch, fusions):
    def rep(req: httpx.Request):
        p = req.url.path
        if p.endswith("/organizationFields"):
            return httpx.Response(200, json={"data": [{"name": "Site web", "key": "web"}, {"name": "Linkedin", "key": "li"},
                                                      {"name": "SIREN", "key": "sir"}]})
        if p.endswith("/personFields"):
            return httpx.Response(200, json={"data": [{"name": "CODE FONCTION", "key": "code"}, {"name": "FONCTION INTITULE", "key": "fct"}]})
        if p.endswith("/organizations/search"):
            return httpx.Response(200, json={"data": {"items": [{"item": {"id": int(i), "name": o["name"]}} for i, o in ORGS.items()]}})
        if p.endswith("/merge"):
            fusions.append((p.split("/")[-2], json.loads(req.content)["merge_with_id"]))
            return httpx.Response(200, json={"success": True, "data": {"id": 4101}})
        if "/persons" in p:
            return httpx.Response(200, json={"data": PERS.get(p.split("/")[-2], [])})
        i = p.rsplit("/", 1)[-1]
        return httpx.Response(200, json={"data": ORGS[i]}) if i in ORGS else httpx.Response(404, json={})
    vrai = httpx.AsyncClient
    monkeypatch.setattr(D.httpx, "AsyncClient", lambda **kw: vrai(transport=httpx.MockTransport(rep)))
    monkeypatch.setattr(v3, "PIPEDRIVE_KEY", "cle"); monkeypatch.setattr(LI, "PIPEDRIVE_KEY", "cle")
    D._CHAMPS.clear(); LI._CHAMP_LI_PERSONNE.clear()
    etat = {"doublons_pd": ""}
    async def une(pid):
        return {"page": pid, "nom": "Botify", **etat}
    async def lire(pid):
        return {"id": "4101"}
    async def colonne(nom, genre="rich_text"):
        return True
    async def maj(pid, props):
        etat["doublons_pd"] = props["Doublons Pipedrive"]["rich_text"][0]["text"]["content"]
        return {}
    monkeypatch.setattr(VALID, "_refus", lambda req, besoin: None)
    monkeypatch.setattr(VALID, "_une", une); monkeypatch.setattr(MEM, "lire", lire)
    monkeypatch.setattr(VALID, "assurer_colonne", colonne); monkeypatch.setattr(VALID, "_maj", maj)
    app = FastAPI(); app.include_router(D.router)
    return TestClient(app), etat


PAGE = "0123456789abcdef0123456789abcdef"


def test_fiches_du_meme_nom(monkeypatch):
    c, _ = _client(monkeypatch, [])
    j = c.get(f"/v3/validation/api/doublons/{PAGE}").json()
    fiches = {f["id"]: f for f in j["fiches"]}
    assert list(fiches) == ["4101", "5200"]                          # « Botify Labs Holding Group » n'est pas le même nom
    assert fiches["4101"]["connue"] and fiches["4101"]["sites"] == ["botify.com"] and fiches["4101"]["linkedin"] == ["linkedin.com/company/botify"]
    assert [p["nom"] for p in fiches["4101"]["dirigeants"]] == ["Adrien Ménard"] and fiches["4101"]["autres_personnes"] == 1
    assert fiches["5200"]["adresse"] == "5 rue du Mail, 75002 Paris" and fiches["5200"]["dirigeants"][0]["nom"] == "Paul Durand"


def test_fusion_confirmee_et_notee(monkeypatch):
    fusions = []
    c, etat = _client(monkeypatch, fusions)
    url = f"/v3/validation/api/doublons/{PAGE}"
    assert c.post(url, json={"action": "fusionner", "garder": "5200", "fusionner": ["4101"]}).status_code == 400   # sans confirmation
    assert fusions == []
    r = c.post(url, json={"action": "fusionner", "garder": "5200", "fusionner": ["4101"], "confirmer": True}).json()
    assert fusions == [("4101", 5200)] and r["decision"]["garde"] == "5200"
    assert D.id_garde(etat, "4101") == "5200"                       # l'export prendra la fiche gardée
    assert c.post(url, json={"action": "fusionner", "garder": "5200", "fusionner": ["999"], "confirmer": True}).status_code == 400


def test_pas_un_doublon(monkeypatch):
    c, etat = _client(monkeypatch, [])
    url = f"/v3/validation/api/doublons/{PAGE}"
    assert c.post(url, json={"action": "pas un doublon", "ids": ["5200"]}).json()["ok"]
    assert c.get(url).json()["pas_doublons"] == ["5200"] and D.id_garde(etat, "4101") == "4101"


def test_fonction_intitule(monkeypatch):
    c, _ = _client(monkeypatch, [])
    async def lire():
        import v3_doublons as DD
        async with DD.httpx.AsyncClient() as cl:
            return await DD._fiche(cl, "7000", await DD._champs(cl))
    f = asyncio.run(lire())
    assert [(p["nom"], p["fonction"]) for p in f["dirigeants"]] == [("Emily Grimshaw", "Avocat Associé")]
    assert f["autres_personnes"] == 1


def test_fiche_hors_recherche_au_clic(monkeypatch):
    """La Française (15/12) : une fiche affichée sort de la recherche refaite au clic (plafond, ordre variable)."""
    fusions = []
    c, _ = _client(monkeypatch, fusions)
    ORGS["5300"] = {"id": 5300, "name": "Botify SAS", "address": "Paris"}       # absente des résultats de recherche
    try:
        url = f"/v3/validation/api/doublons/{PAGE}"
        vrai = D.candidats
        async def sans_5300(nom, org_id):
            return [f for f in await vrai(nom, org_id) if f["id"] != "5300"]
        monkeypatch.setattr(D, "candidats", sans_5300)
        r = c.post(url, json={"action": "fusionner", "garder": "4101", "fusionner": ["5300"], "confirmer": True})
        assert r.status_code == 200 and fusions == [("5300", 4101)]
        r = c.post(url, json={"action": "fusionner", "garder": "4101", "fusionner": ["7000"], "confirmer": True})
        assert r.status_code == 400 and "nom différent" in r.json()["erreur"] and fusions == [("5300", 4101)]
    finally:
        ORGS.pop("5300", None)
