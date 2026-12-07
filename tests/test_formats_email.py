"""Format des e-mails par domaine (07/12/2026). Lancer : python3 -m pytest tests/test_formats_email.py"""
import asyncio, os, sys
from collections import Counter
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import formats_email as FE
import v3_captain as CV
import v3_linkedin as LI


def _domaine(dom, votes, nb=None, source="Kaspr"):
    FE.REF[dom] = {"votes": Counter(votes), "nb": nb if nb is not None else sum(votes.values()), "exemples": [],
                   "source": source, "page": "", "sources": set()}


def test_graine_chargee_et_confrere_exclu():
    assert len(FE.REF) > 8000 and "8advisory.com" in FE.GRAINE
    assert FE.regle("8advisory.com")["confiance"] == "FIABLE"
    assert "advenis.com" not in FE.REF                     # confrère : retiré de la graine
    assert FE.deviner("Jean", "Dupont", "cbre.fr") is None


def test_echantillon_du_fichier():
    """Lignes de l'onglet « Échantillon 50 » (extrapolation du 07/12)."""
    cas = [("Benoit", "Rocher", "june-partners.com", "benoit.rocher@june-partners.com"),
           ("yohann", "laloue", "soma-smart.com", "ylaloue@soma-smart.com"),
           ("Hadrien", "Mollard", "fr.oaklins.com", "h.mollard@fr.oaklins.com"),
           ("Chloé", "Duval", "descartesunderwriting.com", "chloe.duval@descartesunderwriting.com"),
           ("MME Lisa", "UTZSCHNEIDER", "integralads.com", "lutzschneider@integralads.com"),
           ("Frédéric", "Marty-Debat", "infinity-advertising.fr", "frederic.martydebat@infinity-advertising.fr"),
           ("Marie-Céline", "Roux", "mille-alliance.fr", "marie-celine.roux@mille-alliance.fr"),
           ("Sarah", "Cario-Gourvès", "territory.group", "cariogourves.sarah@territory.group"),
           ("Emmanuelle", "Berujon", "aime.co", "emmanuelle@aime.co")]
    for p, n, dom, attendu in cas:
        assert FE.deviner(p, n, dom)["email"] == attendu, (p, n)
    assert FE.deviner("Marie-Céline", "Roux", "mille-alliance.fr")["alerte"] == "nom composé"
    assert FE.deviner("Emmanuelle", "Berujon", "aime.co")["alerte"] == "format court (risque homonyme)"
    assert FE.deviner("Olga", "Lazko", "jooxter.com") is None          # PLAUSIBLE : pas d'adresse


def test_normalisation():
    assert FE.nettoyer_prenom("Florian, Paul") == "Florian"
    assert FE.nettoyer_prenom("Mme Caroline") == "Caroline"
    assert FE.variantes_nom("de la Tour")[:2] == ["delatour", "de-la-tour"]
    assert FE.variantes_prenom("Jean-Pierre")[:2] == ["jean-pierre", "jeanpierre"]
    assert FE.formats_de("jp.delatour", "Jean-Pierre", "de la Tour") == []     # « jp » n'est pas une initiale reconnue
    assert FE.formats_de("j.delatour", "Jean-Pierre", "de la Tour") == ["p.nom"]


def test_apprendre_et_confiance():
    dom = "boite-test-apprendre.fr"
    FE.REF.pop(dom, None)
    assert FE.apprendre(f"marc.dupont@{dom}", "Marc", "Dupont", "Kaspr") == "prenom.nom"
    assert FE.regle(dom)["confiance"] == "PLAUSIBLE"
    assert FE.apprendre(f"marc.dupont@{dom}", "Marc", "Dupont", "Kaspr") == ""     # même adresse : pas recomptée
    FE.apprendre(f"anne.martin@{dom}", "Anne", "Martin", "Fullenrich")
    assert FE.regle(dom)["confiance"] == "FIABLE"
    FE.apprendre(f"pmoreau@{dom}", "Paul", "Moreau", "Kaspr")                    # 2/3 = 67 %
    assert FE.regle(dom)["confiance"] == "MIXTE"
    assert dom in FE.ETAT["sales"]


def test_apprendre_ignore():
    assert FE.apprendre("contact@societe-x.fr", "Jean", "Dupont", "Kaspr") == ""
    assert FE.apprendre("jean.dupont@gmail.com", "Jean", "Dupont", "Kaspr") == ""
    assert FE.apprendre("jean.dupont@equation-sie.com", "Jean", "Dupont", "Kaspr") == ""
    assert FE.apprendre("jean.dupont@societe-x.fr", "Jean", "Dupont", "Format") == ""          # pas d'auto-renforcement
    assert FE.apprendre("jean.dupont@june-partners.com", "Jean", "Dupont", "Pipedrive") == ""  # déjà dans la graine
    assert FE.apprendre_nom_complet("jb.martin@societe-y.fr", "Jean Baptiste Martin", "Pipedrive") == ""
    assert FE.apprendre_nom_complet("jean.martin@societe-y.fr", "Jean Martin", "Pipedrive") == "prenom.nom"


def _monter_cv(monkeypatch, statuts):
    monkeypatch.setattr(CV, "CV_KEY", "cle")
    CV.REF.update(emails={}, charge=True)
    async def appeler(c, e):
        return {"email": e, "status": statuts[e], "domaine": e.split("@")[1], "details": "", "free": False, "role": False,
                "ok_for_all": False, "protected": False, "listes": "", "source": "enrichisseur", "le": "2026-12-07"}
    async def ajouter(c, x):
        CV.REF["emails"][x["email"]] = x
    monkeypatch.setattr(CV, "_appeler", appeler)
    monkeypatch.setattr(CV, "_ajouter", ajouter)


def test_etape_format_puis_captain_verify(monkeypatch):
    _domaine("format-ok.fr", {"prenom.nom": 3})
    _domaine("format-refuse.fr", {"pnom": 4})
    _monter_cv(monkeypatch, {"jean.dupont@format-ok.fr": "ok", "adurand@format-refuse.fr": "invalid"})
    a = [({"domaine": "format-ok.fr"}, {"prenom": "Jean", "nom": "Dupont", "email": "", "source_email": ""}),
         ({"domaine": "format-refuse.fr"}, {"prenom": "Anne", "nom": "Durand", "email": "", "source_email": ""}),
         ({"domaine": "inconnu.fr"}, {"prenom": "Paul", "nom": "Petit", "email": "", "source_email": ""})]
    deduits = LI.deviner_formats(a, True, lambda m: None)
    assert len(deduits) == 2
    asyncio.run(CV.filtrer(None, deduits, lambda m: None))
    LI.garder_formats_verifies(deduits)
    ok, refuse, rien = (d for _, d in a)
    assert ok["email"] == "jean.dupont@format-ok.fr" and ok["source_email"] == "Format" and ok["cv_statut"] == "ok"
    assert refuse["email"] == "" and refuse["format_ecarte"] == "adurand@format-refuse.fr"
    assert "cv_statut" not in refuse and "email_ecarte" not in refuse      # l'adresse Kaspr sera vérifiée à son tour
    assert refuse["format_cv"] == "invalid"
    assert [d for _, d in a if not d["email"]] == [refuse, rien]          # partent chez Kaspr


def test_sans_captain_verify_rien_n_est_deduit():
    _domaine("format-ok.fr", {"prenom.nom": 3})
    a = [({"domaine": "format-ok.fr"}, {"prenom": "Jean", "nom": "Dupont", "email": "", "source_email": ""})]
    log = []
    assert LI.deviner_formats(a, False, log.append) == [] and a[0][1]["email"] == ""
    assert "Captain Verify absent" in log[0]


def test_credits_epuises_adresse_retiree(monkeypatch):
    _domaine("format-ok.fr", {"prenom.nom": 3})
    monkeypatch.setattr(CV, "CV_KEY", "cle")
    CV.REF.update(emails={}, charge=True)
    async def appeler(c, e):
        raise CV.CreditsEpuises("crédits Captain Verify épuisés")
    monkeypatch.setattr(CV, "_appeler", appeler)
    a = [({"domaine": "format-ok.fr"}, {"prenom": "Jean", "nom": "Dupont", "email": "", "source_email": ""})]
    deduits = LI.deviner_formats(a, True, lambda m: None)
    asyncio.run(CV.filtrer(None, deduits, lambda m: None))
    LI.garder_formats_verifies(deduits)
    assert a[0][1]["email"] == "" and a[0][1]["format_cv"] == "non vérifiée"


def test_coupure_par_variable(monkeypatch):
    _domaine("format-ok.fr", {"prenom.nom": 3})
    monkeypatch.setattr(FE, "ACTIF", False)
    a = [({"domaine": "format-ok.fr"}, {"prenom": "Jean", "nom": "Dupont", "email": "", "source_email": ""})]
    assert LI.deviner_formats(a, True, lambda m: None) == []
