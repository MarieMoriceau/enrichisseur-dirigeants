"""Envoi direct des sociétés et contacts validés dans HubSpot (22/12/2026). Lancer : python3 -m pytest tests/"""
import asyncio, copy, json, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from fastapi import FastAPI
from fastapi.testclient import TestClient
import v3_envoi_hubspot as H, v3_export as EX, v3_hubspot as HS
import export_fixture as F
from faux_hubspot import FauxHubspot, brancher, lancer

BOT, NEUF, JULIE, PAUL = "475000000001", "475000000009", "944000000555", "944000000077"


def _monter(monkeypatch, socs=None, **k):
    d = dict(societes={BOT: {"name": "BOTIFY", "domain": "botify.fr", "website": "www.botify.fr", HS.PROP_ANCIEN_ID: "4101", "address": "1 rue X"},
                       "475000000002": {"name": "Ancienne SA"}, NEUF: {"name": "Wojo", HS.PROP_ANCIEN_ID: "9001"}},
             contacts={JULIE: {"firstname": "Julie", "lastname": "Roy", "email": "julie@ancienne.com", "phone": "01 42 00 00 00", HS.PROP_ANCIEN_ID: "555"},
                       PAUL: {"firstname": "Paul", "lastname": "Durand", "email": "paul@botify.com", HS.PROP_ANCIEN_ID: "77"}},
             liens=[(JULIE, "475000000002"), (PAUL, BOT)])
    d.update(k)
    hs = brancher(monkeypatch, FauxHubspot(**d))
    socs = socs or F.socs()
    async def donnees(suivi=None):
        return copy.deepcopy(socs)
    monkeypatch.setattr(EX, "_donnees", donnees)
    journaux = {}
    async def journaliser(page, j):
        journaux[page] = json.loads(json.dumps(j))
        next(s for s in socs if s["page"] == page)["hubspot_envoye"] = json.dumps(j)
    monkeypatch.setattr(H, "_journaliser", journaliser)
    return hs, journaux


def _apercu():
    asyncio.run(H._faire_apercu())
    assert H.ETAT["apercu"], H.ETAT["erreurs"]
    return H.ETAT["apercu"]


def _envoyer(p, lot="ops"):
    asyncio.run(H._envoyer(p[lot], p["journaux"]))


def test_apercu_n_ecrit_rien_et_montre_les_differences(monkeypatch):
    hs, _ = _monter(monkeypatch)
    p = _apercu()
    v = p["vue"]
    assert hs.ecritures() == []
    assert v["par_type"] == {"hs_soc_maj": 1, "hs_contact_creer": 1, "hs_contact_maj": 1, "hs_soc_creer": 1, "hs_parti": 1}
    bot = next(d for d in v["detail"] if d["libelle"] == "Botify")
    assert bot["avant"]["Site"] == "botify.fr" and bot["apres"]["Site"] == "botify.com" and bot["apres"]["Site web"] == "botify.com"
    assert bot["apres"]["Rue"] == "22 Rue Royale" and bot["apres"]["Base quali"] == "YES" and "Nom" not in bot["apres"]   # nom jamais réécrit
    assert [s["libelle"] for s in v["suppressions"]] == ["Wojo"] and v["conflits"] == []


def test_envoi_complet_puis_plus_rien_a_faire(monkeypatch):
    hs, journaux = _monter(monkeypatch)
    _envoyer(_apercu())
    assert not H.ETAT["erreurs"], H.ETAT["erreurs"]
    s, c = hs.o["companies"], hs.o["contacts"]
    assert s[BOT]["siren"] == "123456789" and s[BOT]["effectf"] == "210" and s[BOT]["annee_debut_de_bail"] == "2021" and s[BOT]["name"] == "BOTIFY"
    atelier = next(i for i, x in s.items() if x.get("name") == "Atelier Sans Site")
    assert s[atelier]["operateur_flex"] == "Morning" and journaux["p2"]["org"] == atelier
    adrien = next(i for i, x in c.items() if x.get("email") == "adrien@botify.com")
    assert c[adrien] | {"firstname": "Adrien", "lastname": "Ménard", "jobtitle": "CEO", "company": "Botify"} == c[adrien]
    assert (adrien, BOT) in hs.liens and list(journaux["p1"]["personnes"].values()) == [adrien]
    assert (JULIE, BOT) in hs.liens and (JULIE, "475000000002") not in hs.liens             # « changer de société »
    assert c[JULIE]["email"] == "julie@botify.com" and c[JULIE]["telephone_2"] == "01 42 00 00 00"   # ancien numéro gardé
    assert not any(m == "DELETE" and "/objects/companies/" in p and "associations" not in p for m, p, _ in hs.appels)
    n = len(hs.ecritures())
    v = _apercu()["vue"]
    assert v["operations"] == 0 and len(hs.ecritures()) == n


def test_fiche_identique_laissee_de_cote(monkeypatch):
    """Importées par Excel le 21/12 : rien à renvoyer, même sans journal."""
    hs, _ = _monter(monkeypatch)
    _envoyer(_apercu())
    socs = F.socs()                                                   # mémoire sans aucun journal d'envoi
    async def donnees(suivi=None):
        return copy.deepcopy(socs)
    monkeypatch.setattr(EX, "_donnees", donnees)
    v = _apercu()["vue"]
    assert not any(k.startswith(("hs_soc", "hs_contact")) for k in v["par_type"]) and v["a_jour"] == 4


def test_identifiant_cree_dans_l_ancien_crm(monkeypatch):
    """Société et contact créés dans l'ancien CRM le 01/12, puis migrés : retrouvés, pas recréés."""
    socs = F.socs()
    socs[1]["ancien_envoi"] = json.dumps({"org": "90150"})
    socs[0]["ancien_envoi"] = json.dumps({"personnes": {"https://linkedin.com/in/amenard": "111500"}})
    hs, _ = _monter(monkeypatch, socs)
    hs.o["companies"]["482000000001"] = {"name": "Atelier", HS.PROP_ANCIEN_ID: "90150"}
    hs.o["contacts"]["960000000001"] = {"firstname": "A.", "lastname": "Ménard", HS.PROP_ANCIEN_ID: "111500"}
    v = _apercu()["vue"]
    assert "hs_soc_creer" not in v["par_type"] and "hs_contact_creer" not in v["par_type"]


def test_siren_ou_email_d_une_autre_fiche_mis_de_cote(monkeypatch):
    hs, _ = _monter(monkeypatch, societes={"475000000077": {"name": "Tout Autre Chose", "siren": "123456789"}},
                    contacts={"944000000088": {"firstname": "Zoé", "lastname": "Martin", "email": "adrien@botify.com"}}, liens=[])
    p = _apercu()
    c = p["vue"]["conflits"]
    assert any(x["libelle"] == "Botify" and "Tout Autre Chose" in x["remarque"] for x in c)
    _envoyer(p)
    assert hs.o["companies"]["475000000077"] == {"name": "Tout Autre Chose", "siren": "123456789"}
    assert not any(x.get("name") == "Botify" for x in hs.o["companies"].values())
    hs, _ = _monter(monkeypatch, contacts={"944000000088": {"firstname": "Zoé", "lastname": "Martin", "email": "adrien@botify.com"}}, liens=[])
    c = _apercu()["vue"]["conflits"]
    assert any("Adrien Ménard" in x["libelle"] and "Zoé Martin" in x["remarque"] for x in c)


def test_homonyme_avec_un_autre_siren(monkeypatch):
    hs, _ = _monter(monkeypatch, societes={"475000000050": {"name": "Botify", "siren": "999888777"}}, contacts={}, liens=[])
    assert _apercu()["vue"]["par_type"]["hs_soc_creer"] == 2


def test_meme_societe_deux_fois_dans_la_memoire(monkeypatch):
    socs = F.socs()
    socs.append(copy.deepcopy(socs[1]) | {"page": "p5"})
    _monter(monkeypatch, socs)
    v = _apercu()["vue"]
    assert v["par_type"]["hs_soc_creer"] == 1 and "autre fiche" in v["conflits"][0]["remarque"]


def test_suppression_apres_confirmation(monkeypatch):
    socs = F.socs()
    socs[0]["partis"], socs[0]["decisions"] = "{}", [{"type": "crm", "id": 77, "action": "à supprimer", "nom_complet": "Paul Durand"}]
    hs, _ = _monter(monkeypatch, socs)
    monkeypatch.setattr(H.VALID, "_refus", lambda req, r: None)
    p = _apercu()
    app = FastAPI(); app.include_router(H.router)
    r = TestClient(app).post("/v3/validation/api/hubspot/envoyer", json={"lot": "suppressions"})
    assert r.status_code == 400 and hs.ecritures() == []                           # sans confirmation : rien
    _envoyer(p, "suppr")
    assert not H.ETAT["erreurs"] and NEUF not in hs.o["companies"] and PAUL not in hs.o["contacts"]
    assert {BOT, "475000000002"} == set(hs.o["companies"]) and _apercu()["vue"]["suppressions"] == []


def test_societe_avec_transaction_jamais_supprimee(monkeypatch):
    hs, _ = _monter(monkeypatch)
    p = _apercu()
    hs.o["companies"][NEUF]["num_associated_deals"] = "2"                          # créée entre l'aperçu et la confirmation
    _envoyer(p, "suppr")
    assert NEUF in hs.o["companies"] and "transaction" in H.ETAT["erreurs"][0]
    v = _apercu()["vue"]
    assert v["suppressions"] == [] and any(x["libelle"] == "Wojo" and "2 transaction" in x["remarque"] for x in v["conflits"])


def test_doublon_ecarte_ne_supprime_pas_la_bonne_fiche(monkeypatch):
    socs = F.socs()
    socs[2]["data"]["id"], socs[2]["siren"] = "4101", "123456789"                  # écartée comme doublon de Botify, validée ailleurs
    hs, _ = _monter(monkeypatch, socs)
    v = _apercu()["vue"]
    assert v["suppressions"] == [] and any("validée ailleurs" in x["remarque"] for x in v["conflits"])
    socs[2]["data"]["id"] = "9999"                                                 # doublon déjà parti de HubSpot : le SIREN n'y mène pas
    assert _apercu()["vue"]["suppressions"] == []


def test_contact_garder_corrige_et_absent(monkeypatch):
    socs = F.socs()
    socs[0]["partis"] = "{}"
    socs[0]["decisions"] = [{"type": "crm", "id": 77, "action": "garder", "fonction": "DAF", "nom_complet": "Paul Durand"},
                            {"type": "crm", "id": 888, "action": "garder", "fonction": "DRH", "nom_complet": "Nina Inconnue"}]
    hs, _ = _monter(monkeypatch, socs)
    p = _apercu()
    assert any("Nina" in x["libelle"] and "absent" in x["remarque"] for x in p["vue"]["conflits"])
    _envoyer(p)
    assert hs.o["contacts"][PAUL]["jobtitle"] == "DAF" and (PAUL, BOT) in hs.liens


def test_deux_societes(monkeypatch):
    socs = F.socs()
    socs[0]["decisions"][1]["action"] = "deux sociétés"
    hs, _ = _monter(monkeypatch, socs)
    _envoyer(_apercu())
    assert {(JULIE, BOT), (JULIE, "475000000002")} <= hs.liens and hs.o["contacts"][JULIE]["email"] == "julie@ancienne.com"


def test_societe_pas_validee_contact_en_attente(monkeypatch):
    socs = F.socs()
    socs[0]["validation"] = "À valider"
    socs[0]["data"]["id"] = ""
    _monter(monkeypatch, socs)
    v = _apercu()["vue"]
    assert v["attente"] == 1 and "hs_contact_creer" not in v["par_type"]


def test_jeton_refuse_arrete_l_envoi(monkeypatch):
    hs, _ = _monter(monkeypatch)
    p = _apercu()
    hs.refus, n = 403, len(hs.appels)
    _envoyer(p)
    assert len(hs.appels) == n + 1 and "arrêt" in H.ETAT["erreurs"][0]


def test_comparaisons():
    assert H._pareil("phone", "+33142000000", "01 42 00 00 00") and H._pareil("phone", "0033142000000", "+33 (0)1 42 00 00 00")
    assert not H._pareil("phone", "0142000000", "0142000001")
    assert H._pareil("siren", "070803903", "70803903") and H._pareil("lastname", "PERRIN", "Perrin")
    assert H._pareil("hs_linkedin_url", "https://www.linkedin.com/in/am%C3%A9nard/", "linkedin.com/in/aménard?x=1")
    assert H.props_contact({"Email": "x@oceaneconsulting"}) == {}
    f, q = [{"i": i} for i in range(100)], [{"p": i} for i in range(30)]
    m = H._melanger(f, q)
    assert len(m) == 130 and sum("p" in x for x in m[:50]) == 10 and len({str(x) for x in m}) == 130
    assert len(H._melanger(f[:3], q)) == 33 and len(H._melanger([], q)) == 30 and len(H._melanger(f, [])) == 100
