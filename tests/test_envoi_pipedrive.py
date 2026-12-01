"""Envoi direct des validations dans Pipedrive (01/12/2026). Lancer : python3 -m pytest tests/"""
import asyncio, json, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import httpx
import v3, v3_export as EX, v3_envoi_pipedrive as E
import export_fixture as F

CHAMPS = {("organizationFields", "site"): {"cle": "site", "options": {}}, ("organizationFields", "linkedin"): {"cle": "li", "options": {}},
          ("organizationFields", "siren"): {"cle": "sir", "options": {}}, ("organizationFields", "activite"): {"cle": "act", "options": {}},
          ("organizationFields", "base_quali"): {"cle": "bq", "options": {"yes": 11, "cfn": 12}},
          ("organizationFields", "operateur"): {"cle": "op", "options": {"morning": 21, "lnb": 22}},
          ("organizationFields", "annee_bail"): {"cle": "an", "options": {}},
          ("organizationFields", "effectif"): {"cle": "eff", "options": {}},
          ("personFields", "fonction"): {"cle": "fct", "options": {}}, ("personFields", "linkedin"): {"cle": "url", "options": {}}}


def _ops(journaux=None):
    t = EX._tables(F.socs())
    return E.operations(t, journaux or {}, CHAMPS)


def test_operations_de_chaque_sorte():
    ops, suppr, deja = _ops()
    types = [o["type"] for o in ops]
    assert types.count("org_maj") == 1 and types.count("org_creer") == 1
    org = next(o for o in ops if o["type"] == "org_maj")
    assert org["org_id"] == "4101" and org["corps"]["address"] == "22 Rue Royale, 75008 Paris" and org["corps"]["website"] == "botify.com"
    assert org["corps"]["sir"] == 123456789 and org["corps"]["bq"] == 11 and org["corps"]["an"] == "2021"
    assert org["corps"]["eff"] == "210" and not org["notes"]
    assert org["corps"]["act"].endswith("(62.01Z)") and "name" not in org["corps"]          # le nom n'est pas réécrit
    neuve = next(o for o in ops if o["type"] == "org_creer")
    assert neuve["corps"]["name"] == "Atelier Sans Site" and neuve["corps"]["op"] == 21     # « Morning (probable) » → MORNING
    p = next(o for o in ops if o["type"] == "pers_creer")
    assert p["corps"]["_email"] == "adrien@botify.com" and p["corps"]["fct"] == "CEO" and p["org_id"] == "4101"
    assert any(o["type"] == "pers_maj" and o["personne_id"] == "555" for o in ops)          # contact fiché ailleurs
    assert any(o["type"] == "pers_detacher" and o["personne_id"] == "77" for o in ops)      # marqué parti
    parti = next(o for o in ops if o["type"] == "parti_maj")
    assert parti["org_nom"] == "Neo" and parti["corps"]["_email"] == "paul@neo.fr"
    assert [s["type"] for s in suppr] == ["org_supprimer"] and suppr[0]["org_id"] == "9001"
    assert deja == 0


def test_deja_envoye_pas_renvoye():
    ops, _, _ = _ops()
    org = next(o for o in ops if o["type"] == "org_maj")
    ops2, _, deja = _ops({org["page"]: {"sig": {"org": org["sig"]}}})
    assert deja == 1 and not any(o["type"] == "org_maj" for o in ops2)


def test_envoi_ecrit_et_journalise(monkeypatch):
    appels, journaux_notion = [], {}
    def rep(req: httpx.Request):
        appels.append((req.method, req.url.path, json.loads(req.content) if req.content else None))
        if req.method == "GET" and "/persons/" in req.url.path:
            return httpx.Response(200, json={"success": True, "data": {"email": [{"value": "ancien@x.fr"}, {"value": "v"}], "phone": []}})
        if req.url.path.endswith("/organizations/search"):
            return httpx.Response(200, json={"success": True, "data": {"items": []}})
        if req.method == "POST":
            return httpx.Response(201, json={"success": True, "data": {"id": 9999}})
        return httpx.Response(200, json={"success": True, "data": {"id": 1}})
    vrai = httpx.AsyncClient
    monkeypatch.setattr(E.httpx, "AsyncClient", lambda **kw: vrai(transport=httpx.MockTransport(rep)))
    monkeypatch.setattr(v3, "PIPEDRIVE_KEY", "cle"); monkeypatch.setattr(E, "PAUSE", 0)
    async def journaliser(page, j):
        journaux_notion[page] = json.loads(json.dumps(j))
    monkeypatch.setattr(E, "_journaliser", journaliser)
    ops, suppr, _ = _ops()
    asyncio.run(E._envoyer(ops, {}))
    assert not E.ETAT["erreurs"], E.ETAT["erreurs"]
    methodes = [(m, p) for m, p, _ in appels]
    assert ("PUT", "/v1/organizations/4101") in methodes and ("POST", "/v1/organizations") in methodes
    assert ("PUT", "/v1/persons/77") in methodes
    detache = next(c for m, p, c in appels if p == "/v1/persons/77")
    assert detache == {"org_id": None}
    cree = next(c for m, p, c in appels if m == "POST" and p == "/v1/persons")
    assert cree["email"][0] == {"value": "adrien@botify.com", "primary": True, "label": "work"} and cree["org_id"] == 4101
    parti = [c for m, p, c in appels if m == "PUT" and c and c.get("email") and c["email"][0]["value"] == "paul@neo.fr"][0]
    assert parti["org_id"] == 9999 and [e["value"] for e in parti["email"]] == ["paul@neo.fr", "ancien@x.fr"]   # « v » retiré
    assert "/v1/organizations/9001" not in [p for _, p in methodes]                         # pas de suppression sans le lot dédié
    assert any("org" in j for j in journaux_notion.values())                                 # ID de l'organisation créée noté


def test_apercu_affiche_les_libelles():
    champs = {("organizationFields", "operateur"): {"cle": "op", "options": {"lnb": 242}, "libelles": {"242": "LNB"}}}
    assert E._lisible({"corps": {"op": 242}}, champs) == {"OPERATEUR FLEX": "LNB"}
    assert E._lisible({"corps": {"op": "242"}}, champs) == {"OPERATEUR FLEX": "LNB"}


def test_contact_garde_sans_rien_a_ecrire():
    socs = F.socs()
    d = socs[0]["decisions"]
    d.append({"type": "crm", "id": 88, "action": "garder", "le": "2026-11-03"})
    socs[0]["data"]["contacts_crm"].append({"id": 88, "nom_complet": "Tiphaine Tourniaire"})
    ops, _, _ = E.operations(EX._tables(socs), {}, CHAMPS)
    assert not any(o.get("personne_id") == "88" for o in ops)


def test_creation_faite_pas_reproposee_en_mise_a_jour():
    socs = F.socs()
    ops, _, _ = E.operations(EX._tables(socs), {}, CHAMPS)
    org = next(o for o in ops if o["type"] == "org_creer")
    pers = next(o for o in ops if o["type"] == "pers_creer")
    journaux = {org["page"]: {"org": "9999", "sig": {"org": org["sig"]}},
                pers["page"]: {"personnes": {pers["cle"][2:]: "777"}, "sig": {pers["cle"]: pers["sig"]}}}
    ops2, _, deja = E.operations(EX._tables(F.socs()), journaux, CHAMPS)
    assert not any((o["page"], o["cle"]) in ((org["page"], "org"), (pers["page"], pers["cle"])) for o in ops2)
    assert deja == 2
