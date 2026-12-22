"""Lecture du CRM dans HubSpot (22/12/2026). Lancer : python3 -m pytest tests/"""
import asyncio, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pytest
import v3, v3_hubspot as HS, v3_linkedin as LI
from faux_hubspot import FauxHubspot, brancher, lancer

A, B, C1, C2, C3 = "475000000001", "475000000002", "944000000001", "944000000002", "944000000003"


def _hs(monkeypatch):
    return brancher(monkeypatch, FauxHubspot(
        societes={A: {"name": "Botify", "domain": "botify.com", "siren": "443061841", "address": "22 Rue Royale", "zip": "75008", "city": "Paris",
                      "base_quali": "true", HS.PROP_ANCIEN_ID: "4101", "linkedin": "https://linkedin.com/company/botify"},
                  B: {"name": "BOTIFY", "address": "5 rue du Mail, 75002 Paris, France", HS.PROP_ANCIEN_ID: "5200"},
                  "475000000003": {"name": "Oliver Wyman", "domain": "oliverwyman.com"}},
        contacts={C1: {"firstname": "Adrien", "lastname": "Ménard", "email": "adrien@botify.com", "jobtitle": "CEO", HS.PROP_ANCIEN_ID: "77",
                       "hs_linkedin_url": "www.linkedin.com/in/amenard", "phone": "01 42 00 00 00"},
                  C2: {"firstname": "Julie", "lastname": "Roy", "hs_linkedin_url": "https://www.linkedin.com/in/jroy"},
                  C3: {"firstname": "Paul", "lastname": "Vieux", "a_supprimer": "Oui"}},
        liens=[(C1, A), (C2, "475000000003"), (C3, A)]))


def test_societe_connue(monkeypatch):
    _hs(monkeypatch)
    r = lancer(lambda c: v3.chercher_crm(c, "Botify", ""))
    assert r["id"] == A and r["autres_fiches"] == B and r["doublons"] == 2          # celle qui a un SIREN d'abord
    assert r["siren"] == "443061841" and r["site"] == "botify.com" and r["adresse"] == "22 Rue Royale, 75008 Paris" and r["base_quali"] == "YES"
    assert lancer(lambda c: v3.chercher_crm(c, "Botify", "75002"))["id"] == B        # code postal connu
    assert lancer(lambda c: v3.chercher_crm(c, "Oliver", "")) == {}                  # « Oliver » ≠ « Oliver Wyman »


def test_sans_jeton_aucun_appel(monkeypatch):
    hs = _hs(monkeypatch)
    monkeypatch.setattr(v3, "HUBSPOT_TOKEN", "")
    assert lancer(lambda c: v3.chercher_crm(c, "Botify", "")) == {} and lancer(lambda c: LI.personnes_societe(c, A)) == [] and hs.appels == []


def test_jeton_refuse_arrete_tout(monkeypatch):
    _hs(monkeypatch).refus = 401
    with pytest.raises(LI.FournisseurEnPanne):
        lancer(lambda c: v3.chercher_crm(c, "Botify", ""))
    with pytest.raises(LI.FournisseurEnPanne):
        lancer(lambda c: LI.personnes_societe(c, A))


def test_contacts_par_ancien_identifiant(monkeypatch):
    """Fiche mémoire d'avant le 22/12 : ID de l'ancien CRM. Le contact déjà décidé garde son ancien identifiant."""
    _hs(monkeypatch)
    r = {"id": "4101", "nom": "Botify", "_corrections_li": {"77": "https://www.linkedin.com/in/amenard"}}
    ps = lancer(lambda c: LI.personnes_fiches(c, r))
    assert r["id"] == A and r["ancien_id"] == "4101"
    assert [p["id"] for p in ps] == ["77"] and ps[0]["id_hubspot"] == C1             # « A supprimer » laissé de côté
    assert ps[0]["nom_complet"] == "Adrien Ménard" and ps[0]["role"].startswith("1") and ps[0]["linkedin"] == "https://www.linkedin.com/in/amenard"
    r = {"id": "4101", "nom": "Botify"}
    assert lancer(lambda c: LI.personnes_fiches(c, r))[0]["id"] == C1                # jamais vu : Record ID


def test_ancien_identifiant_absent_retrouve_par_siren(monkeypatch):
    _hs(monkeypatch)
    r = {"id": "90130", "nom": "Botify", "siren_crm": "443061841"}
    assert lancer(lambda c: LI.personnes_fiches(c, r)) and r["id"] == A


def test_dirigeant_ici_ou_ailleurs(monkeypatch):
    _hs(monkeypatch)
    ici = {"id": A, "nom": "Botify"}
    assert lancer(lambda c: LI.personne_crm(c, "Adrien Menard", ici, v3.ressemblance)) == {"id": C1, "email": "adrien@botify.com"}
    assert lancer(lambda c: LI.personne_crm(c, "Julie Roy", ici, v3.ressemblance)) == {}
    x = lancer(lambda c: LI.personne_ailleurs(c, {"nom_complet": "Julie Roy", "linkedin": "https://www.linkedin.com/in/jroy/"}, ici, v3.ressemblance))
    assert x == {"id": C2, "org_id": "475000000003", "org_nom": "Oliver Wyman"}
    homonyme = {"nom_complet": "Julie Roy", "linkedin": "https://www.linkedin.com/in/julie-roy-2"}
    assert lancer(lambda c: LI.personne_ailleurs(c, homonyme, ici, v3.ressemblance)) == {}


def test_panne_passagere_signalee(monkeypatch):
    """HubSpot en erreur 500 : la société est signalée, pas prise pour une société sans contact."""
    _hs(monkeypatch).refus = 500
    log, r = [], {"id": A, "nom": "Botify", "dirigeants": []}
    async def go(c):
        await LI.controler_contacts_crm({}, [r], None, c, v3.ressemblance, log.append, lambda: False)
    monkeypatch.setattr(LI, "phantoms_du_job", lambda job: ("", "", ""))
    lancer(go)
    assert any("n'ont pas été contrôlés" in l for l in log)


def test_petites_conversions():
    assert HS.siren_de({"siren": "70803903"}) == "070803903" and HS.siren_de({"siren": "845050202.0"}) == "845050202" and HS.siren_de({}) == ""
    assert HS.base_quali_vers("YES") == "true" and HS.base_quali_vers("Non") == "false" and HS.base_quali_vers("Qualifiée") == ""
    assert HS.adresse_de({"address": "20 Rue du Sentier, 75002 Paris, France", "zip": "75002"}) == "20 Rue du Sentier, 75002 Paris, France"
    assert HS.est_hubspot("475886425318") and not HS.est_hubspot("90130") and not HS.est_hubspot("")


def test_export_hubspot_depose():
    csv = ("Record ID,Company name,Nom légal,Company Domain Name,Street Address,Postal Code,City,SIREN,LinkedIn Bio,LinkedIn Company Page\n"
           "475000000001,Botify,BOTIFY SAS,botify.com,22 Rue Royale,75008,Paris,443061841,bio,https://www.linkedin.com/company/botify\n")
    o = v3.lire_fichier("companies.csv", csv.encode())[0]
    assert (o["id"], o["nom"], o["site_crm"], o["siren_crm"], o["cp"]) == (A, "Botify", "botify.com", "443061841", "75008")
    assert o["adresse_crm"] == "22 Rue Royale 75008 Paris" and o["linkedin_fichier"].endswith("/botify")
