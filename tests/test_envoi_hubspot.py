"""Partis envoyés dans HubSpot seulement (18/12/2026). Lancer : python3 -m pytest tests/"""
import asyncio, json, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import httpx
import v3, v3_export as EX, v3_envoi_hubspot as H
import export_fixture as F


def _ops(socs=None, journaux=None):
    return H.operations(EX._tables(socs or F.socs()), journaux or {})


def test_parti_retrouve_sans_detachement_en_double():
    ops, deja = _ops()
    assert [o["type"] for o in ops] == ["hs_parti"] and deja == 0      # marqué parti ET retrouvé : une seule opération
    o = ops[0]
    assert o["personne_id"] == "77" and o["org_nom"] == "Neo" and o["org_domaine"] == "neo.fr"
    assert o["nouvel_email"] == "paul@neo.fr" and o["emails"] == ["paul@botify.com", "paul@neo.fr"]


def test_parti_non_retrouve_detache():
    socs = F.socs()
    socs[0]["partis"] = "{}"
    ops, _ = _ops(socs)
    assert [o["type"] for o in ops] == ["hs_detacher"] and ops[0]["emails"] == ["paul@botify.com"]


def test_deja_envoye_pas_renvoye():
    ops, _ = _ops()
    ops2, deja = _ops(journaux={ops[0]["page"]: {"sig": {ops[0]["cle"]: ops[0]["sig"]}}})
    assert not ops2 and deja == 1


def _serveur(monkeypatch, domaine_connu=False, email_pris=False):
    appels = []
    def rep(req: httpx.Request):
        corps = json.loads(req.content) if req.content else None
        appels.append((req.method, req.url.path, corps))
        p = req.url.path
        if p == "/crm/v3/objects/contacts/search":
            f = corps["filterGroups"][0]["filters"][0]
            ok = f["propertyName"] == H.PROP_ID_PD and f["value"] == "77"
            return httpx.Response(200, json={"results": [{"id": "500", "properties": {"email": "paul@botify.com"}}] if ok else []})
        if p == "/crm/v4/objects/contacts/500/associations/companies":
            return httpx.Response(200, json={"results": [{"toObjectId": 11}]})
        if p == "/crm/v3/objects/companies/search":
            if corps.get("filterGroups") and domaine_connu:
                return httpx.Response(200, json={"results": [{"id": "22", "properties": {"name": "NEO SAS"}}]})
            return httpx.Response(200, json={"results": []})
        if p == "/crm/v3/objects/companies" and req.method == "POST":
            return httpx.Response(201, json={"id": "33"})
        if p == "/crm/v3/objects/contacts/500" and req.method == "PATCH" and email_pris and "email" in corps["properties"]:
            return httpx.Response(409, json={"message": "Contact already exists"})
        return httpx.Response(200, json={})
    vrai = httpx.AsyncClient
    monkeypatch.setattr(H.httpx, "AsyncClient", lambda **kw: vrai(transport=httpx.MockTransport(rep)))
    monkeypatch.setattr(v3, "HUBSPOT_TOKEN", "jeton"); monkeypatch.setattr(H, "PAUSE", 0)
    journaux = {}
    async def journaliser(page, j):
        journaux[page] = json.loads(json.dumps(j))
    monkeypatch.setattr(H, "_journaliser", journaliser)
    return appels, journaux


def test_envoi_parti_cree_la_societe_et_change_l_association(monkeypatch):
    appels, journaux = _serveur(monkeypatch)
    ops, _ = _ops()
    asyncio.run(H._envoyer(ops, {}))
    assert not H.ETAT["erreurs"], H.ETAT["erreurs"]
    m = [(a, b) for a, b, _ in appels]
    cree = next(c for a, b, c in appels if a == "POST" and b == "/crm/v3/objects/companies")
    assert cree["properties"]["name"] == "Neo" and cree["properties"]["domain"] == "neo.fr"
    maj = next(c for a, b, c in appels if a == "PATCH")
    assert maj["properties"]["email"] == "paul@neo.fr" and maj["properties"]["jobtitle"] == "COO"
    assert ("PUT", "/contacts/v1/secondary-email/500/email/paul@botify.com") in m           # ancien e-mail gardé derrière
    assert ("DELETE", "/crm/v4/objects/contacts/500/associations/companies/11") in m         # ancienne société retirée
    assert ("PUT", "/crm/v4/objects/contacts/500/associations/default/companies/33") in m
    assert journaux["p1"]["sig"]["d:77"] == ops[0]["sig"]


def test_envoi_societe_trouvee_par_domaine_et_email_deja_pris(monkeypatch):
    appels, _ = _serveur(monkeypatch, domaine_connu=True, email_pris=True)
    ops, _ = _ops()
    asyncio.run(H._envoyer(ops, {}))
    assert not H.ETAT["erreurs"], H.ETAT["erreurs"]
    assert not any(a == "POST" and b == "/crm/v3/objects/companies" for a, b, _ in appels)
    assert ("PUT", "/crm/v4/objects/contacts/500/associations/default/companies/22", None) in appels
    assert "déjà porté" in H.ETAT["journal"][0]
    patchs = [c["properties"] for a, b, c in appels if a == "PATCH"]
    assert patchs[-1] == {"jobtitle": "COO", "company": "Neo"}                            # le reste est quand même écrit


def test_contact_absent_en_erreur(monkeypatch):
    _serveur(monkeypatch)
    ops, _ = _ops()
    ops[0]["personne_id"], ops[0]["emails"] = "999", []
    asyncio.run(H._envoyer(ops, {}))
    assert H.ETAT["erreurs"] and "absent de HubSpot" in H.ETAT["erreurs"][0]
