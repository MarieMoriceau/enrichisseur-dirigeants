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


def _serveur_domaines(monkeypatch, societes):
    """societes : {domaine: (id, nom)} renvoyés par la recherche par domaine."""
    appels = []
    def rep(req: httpx.Request):
        corps = json.loads(req.content) if req.content else None
        appels.append((req.method, req.url.path, corps))
        p = req.url.path
        if p == "/crm/v3/objects/contacts/search":
            return httpx.Response(200, json={"results": [{"id": "500", "properties": {"email": "paul@botify.com"}}]})
        if p == "/crm/v4/objects/contacts/500/associations/companies":
            return httpx.Response(200, json={"results": []})
        if p == "/crm/v3/objects/companies/search":
            if corps.get("filterGroups"):
                dom = corps["filterGroups"][0]["filters"][0]["value"]
                if dom in societes:
                    i, n = societes[dom]
                    return httpx.Response(200, json={"results": [{"id": i, "properties": {"name": n, "domain": dom}}]})
            return httpx.Response(200, json={"results": []})
        return httpx.Response(200, json={})
    vrai = httpx.AsyncClient
    monkeypatch.setattr(H.httpx, "AsyncClient", lambda **kw: vrai(transport=httpx.MockTransport(rep)))
    monkeypatch.setattr(v3, "HUBSPOT_TOKEN", "jeton"); monkeypatch.setattr(H, "PAUSE", 0)
    return appels


def _op_1889():
    ops, _ = _ops()
    o = dict(ops[0])
    o.update(org_nom="1889 Experience", org_domaine="", nouvel_email="", ancien_email="aurelie.deroyer@1889experience.com",
             ancienne_societe="Lagardère")
    return o


def test_societe_trouvee_par_domaine_de_l_email(monkeypatch):
    _serveur_domaines(monkeypatch, {"1889experience.com": ("475886425318", "1889")})
    async def go():
        async with httpx.AsyncClient() as c:
            return await H.societe_du_parti(c, _op_1889(), creer=False)
    sid, comment, nom, dom = asyncio.run(go())
    assert (sid, nom, dom) == ("475886425318", "1889", "1889experience.com") and "ancien e-mail" in comment


def test_ancien_email_de_l_ancienne_societe_ignore(monkeypatch):
    _serveur_domaines(monkeypatch, {"botify.com": ("11", "Botify")})
    op = _op_1889()
    op.update(ancien_email="paul@botify.com", ancienne_societe="Botify", org_nom="Neo")
    async def go():
        async with httpx.AsyncClient() as c:
            return await H.societe_du_parti(c, op, creer=False)
    assert asyncio.run(go())[:2] == ("", "à créer")


def test_webmail_jamais_utilise():
    assert H.domaine_email("jean@gmail.com") == "" and H.domaine_email("a@Neo.FR") == "neo.fr"


def test_apercu_complet_et_csv(monkeypatch):
    _serveur_domaines(monkeypatch, {"neo.fr": ("22", "NEO SAS")})
    ops, _ = _ops()
    ops = ops * 60                                                     # plus que les 50 du détail
    async def donnees():
        return F.socs()
    import v3_export as EXP
    monkeypatch.setattr(EXP, "_donnees", donnees)
    monkeypatch.setattr(H, "operations", lambda t, j: (ops, 0))
    monkeypatch.setattr(H, "operations_fiches", lambda t, j, a: ([], [], 0, 0))      # sociétés et contacts : test_envoi_fiches
    asyncio.run(H._faire_apercu())
    v = H.ETAT["apercu"]["vue"]
    assert len(v["detail"]) == H.ESSAI and len(H.ETAT["apercu"]["lignes"]) == 60 and v["societes"] == {"trouvée": 60}
    from fastapi.testclient import TestClient
    from fastapi import FastAPI
    app = FastAPI(); app.include_router(H.router)
    monkeypatch.setattr(H.VALID, "_refus", lambda req, r: None)
    r = TestClient(app).get("/v3/validation/api/hubspot/apercu.csv")
    lignes = r.content.decode("utf-8-sig").splitlines()
    assert r.status_code == 200 and len(lignes) == 61 and "Record ID société" in lignes[0] and ";22;neo.fr;" in lignes[1]


def test_nom_colle():
    assert H.nom_colle("1889 Experience", "1889") and H.nom_colle("MAD", "Mad Network", "madnetwork.fr")
    assert H.nom_colle("TikTok", "Tik tok", "tiktok.com")
    assert not H.nom_colle("BOUBEKEUR AVOCATS", "Lexcase Societe d'avocats", "lexcase.com")
    assert not H.nom_colle("Mission Era - Expérience immersive mobile", "Akeance Consulting", "akeance.com")


def test_email_de_l_ancienne_societe_jamais_retenu(monkeypatch):
    _serveur_domaines(monkeypatch, {"lexcase.com": ("7", "Lexcase Societe d'avocats")})
    op = _op_1889()
    op.update(org_nom="BOUBEKEUR AVOCATS", nouvel_email="x@lexcase.com", ancien_email="x@lexcase.com", ancienne_societe="Lexcase")
    async def go():
        async with httpx.AsyncClient() as c:
            return await H.societe_du_parti(c, op, creer=False)
    assert asyncio.run(go())[:2] == ("", "à créer")


def test_nom_normalise_strict():
    assert H.nom_normalise("Zadig&Voltaire") == H.nom_normalise("Zadig & Voltaire")
    assert H.nom_normalise("186 | AVOCATS") == H.nom_normalise("186 Avocats")
    assert H.nom_normalise("Réseau Entreprendre") == H.nom_normalise("reseau-entreprendre")
    assert H.nom_normalise("ACOR") != H.nom_normalise("ALCOR") and H.nom_normalise("ODI") != H.nom_normalise("CDI")


def test_correspondance_imposee_sans_recherche(monkeypatch):
    appels = _serveur_domaines(monkeypatch, {"neo.fr": ("22", "NEO SAS")})
    monkeypatch.setattr(H, "correspondances", lambda: {"77": ("475918309588", "Jeantet")})
    ops, _ = _ops()
    assert ops[0]["org_hs_id"] == "475918309588"
    async def go():
        async with httpx.AsyncClient() as c:
            return await H.societe_du_parti(c, ops[0])
    assert asyncio.run(go()) == ("475918309588", "correspondance vérifiée", "Jeantet", "")
    assert not any("companies" in b for _, b, _ in appels)                          # ni recherche ni création


def test_parti_ecarte_jamais_envoye(monkeypatch):
    monkeypatch.setattr(H, "ecartes", lambda: {"77"})
    ops, _ = _ops()
    assert ops == []                                                           # ni rattachement ni retrait


def test_recherche_par_nom_stricte(monkeypatch):
    def rep(req):
        corps = json.loads(req.content)
        if corps.get("filterGroups"):
            return httpx.Response(200, json={"results": []})
        return httpx.Response(200, json={"results": [{"id": "1", "properties": {"name": "ALCOR"}},
                                                     {"id": "2", "properties": {"name": "Acor."}}]})
    vrai = httpx.AsyncClient
    monkeypatch.setattr(v3, "HUBSPOT_TOKEN", "jeton"); monkeypatch.setattr(H, "PAUSE", 0)
    op = {"org_nom": "ACOR", "org_domaine": "", "nouvel_email": "", "ancien_email": ""}
    async def go():
        async with vrai(transport=httpx.MockTransport(rep)) as c:
            return await H.societe_du_parti(c, op, creer=False)
    assert asyncio.run(go())[:2] == ("2", "trouvée par nom")
    op["org_nom"] = "ODI"
    assert asyncio.run(go())[:2] == ("", "à créer")


def test_fichiers_du_depot():
    c = H.correspondances()
    assert len(c) == 96 and c["83993"] == ("475918309588", "Jeantet")
    assert H.ecartes() == {"78689", "64032", "69888", "84817", "19394", "91836", "91858"}
