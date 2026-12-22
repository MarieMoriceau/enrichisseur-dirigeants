"""
Enrichisseur v3 — export des validations au format d'import HubSpot

Un seul Excel, cumulatif (tout ce qui est validé à ce jour) : HubSpot reconnaît les sociétés par leur domaine
et les contacts par leur e-mail, donc réimporter le même fichier met à jour au lieu de créer des doublons.
  · Sociétés          : sociétés validées (adresse retenue, effectif LinkedIn, date de validation société)
  · Contacts à créer   : nouveaux dirigeants validés par les négos (saisies manuelles comprises, date de validation contact)
  · Contacts existants : dirigeants déjà dans HubSpot chez une autre société (décision admin : changer de société / deux sociétés)
  · Contacts CRM       : décisions de l'admin sur les contacts déjà au CRM (garder / marquer parti / à supprimer / à revoir, corrections)
  · Sociétés écartées
Envoyé par mail à COPIE_FICHIER_COMPLET (Marie) ou téléchargé depuis l'écran admin.
"""
import asyncio, time, io, re
from datetime import datetime, timezone

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from openpyxl import Workbook
from openpyxl.styles import Font

import v3_memoire as MEM
import v3_suivi as SUIVI
import v3_validation as VALID

router = APIRouter()
_SEM = asyncio.Semaphore(4)
LECTURE_MAX = 120          # secondes au plus par fiche Notion (pauses Notion comprises) avant de la sauter


def _date(x: str) -> str:
    return (x or "")[:10]


def _prenom_nom(nom_complet: str, prenom: str = "", nom: str = "") -> tuple:
    if prenom or nom:
        return prenom, nom
    m = (nom_complet or "").strip().split(" ", 1)
    return (m[0], m[1]) if len(m) == 2 else ("", nom_complet or "")


async def _donnees(suivi: dict = None) -> list:
    """Sociétés de la mémoire avec leur JSON complet (seulement celles qui ont une validation ou des contacts traités)."""
    toutes = await VALID._toutes()
    utiles = [s for s in toutes if s["validation"] != "À valider" or s["nouveaux"] or s["decisions"]]
    if suivi is not None:
        suivi.update(total=len(utiles), fait=0)

    sem = asyncio.Semaphore(4)                  # propre à cet export : une lecture abandonnée ne garde pas de place

    async def lire(s):
        s["data"] = {}
        async with sem:
            if suivi is not None:
                suivi.setdefault("en_lecture", {})[s["page"]] = s["nom"]
            try:
                s["data"] = await MEM.lire(s["page"]) or {}
            except Exception as e:
                if suivi is not None:
                    suivi.setdefault("sautees", []).append(f"{s['nom']} ({type(e).__name__})")
            if suivi is not None:
                suivi["en_lecture"].pop(s["page"], None)
        if suivi is not None:
            suivi["fait"] = suivi.get("fait", 0) + 1

    # Garde-fou : si plus aucune fiche n'avance pendant LECTURE_MAX secondes, on abandonne celles qui restent
    # (sans attendre qu'elles se terminent : une requête coincée ne doit plus bloquer l'export, 02/11).
    taches = {asyncio.create_task(lire(s)): s for s in utiles}
    reste, compte, depuis = set(taches), -1, time.monotonic()
    while reste:
        _, reste = await asyncio.wait(reste, timeout=min(5, LECTURE_MAX))
        fait = (suivi or {}).get("fait", len(taches) - len(reste))
        if fait != compte:
            compte, depuis = fait, time.monotonic()
        elif time.monotonic() - depuis > LECTURE_MAX:
            for t in reste:
                t.cancel()
                s = taches[t]
                s["data"] = s.get("data") or {}
                if suivi is not None:
                    suivi.setdefault("sautees", []).append(f"{s['nom']} (ne répond pas)")
                    (suivi.get("en_lecture") or {}).pop(s["page"], None)
            print(f"[V3 EXPORT] fiches abandonnées : {[taches[t]['nom'] for t in reste]}")
            break
    for s in utiles:
        VALID.appliquer_correction_siren(s)                 # SIREN corrigé à la main : la bonne fiche INSEE
        s["decisions"] = VALID._json(s["decisions"], [])
        s["nouveaux"] = VALID._json(s["nouveaux"], {})
    return utiles


# En-têtes de l'export. Les lignes sont des dictionnaires indexés par ces en-têtes ; l'envoi direct (v3_envoi_hubspot) part des
# mêmes lignes. « ID CRM » : Record ID HubSpot (12 chiffres), ou identifiant de l'ancien CRM pour les fiches d'avant le 22/12.
H_SOC = ["Company Domain Name", "Name", "SIREN", "LinkedIn Company Page", "Street Address", "Postal Code", "City",
         "Source de l'adresse", "Effectif LinkedIn", "Date relevé effectif", "Croissance effectif (%)", "STATUT ACTIVITÉ",
         "Raison sociale", "CODE NAF", "ACTIVITÉ", "SECTEUR", "DOMICILIATION", "Base quali", "Début de bail", "Flexoffice",
         "Opérateur flex", "ID CRM", "Dans HubSpot", "Date validation société"]
H_NEW = ["First Name", "Last Name", "Email", "Phone Number", "Job Title", "Rôle", "LinkedIn URL",
         "Company Domain Name", "Société", "ID société CRM", "ID contact CRM", "Dans HubSpot",
         "Date validation contact", "Société validée ?", "Champs saisis à la main", "Saisi par", "Captain Verify"]
H_EXIST = ["First Name", "Last Name", "Email", "Phone Number", "Job Title", "Rôle", "LinkedIn URL",
           "Company Domain Name", "Nouvelle société", "ID contact CRM", "Fiché aujourd'hui chez",
           "Décision admin", "Date validation contact", "Société validée ?", "Champs saisis à la main", "Captain Verify"]
H_CRM = ["Décision", "First Name", "Last Name", "Email", "Phone Number", "Job Title", "Rôle", "LinkedIn URL",
         "Company Domain Name", "Société", "ID contact CRM", "Contrôle", "Détail du contrôle", "Date validation",
         "Captain Verify"]
H_PARTIS = ["Email actuel (clé HubSpot)", "Nouvel e-mail", "First Name", "Last Name", "Job Title", "Rôle",
            "LinkedIn URL", "Company Domain Name", "Nouvelle société", "Ancienne société",
            "ID contact CRM", "Alertes", "Date validation"]
H_SOC_PARTIS = ["Company Domain Name", "Name", "LinkedIn Company Page", "Street Address", "Postal Code", "City", "Effectif LinkedIn"]
H_ECART = ["Société", "Domaine", "SIREN", "ID CRM", "Décision", "Motif", "Repreneur", "Écartée le"]
H_SUPPR = ["Société", "ID CRM", "SIREN", "Domaine", "Motif", "Repreneur", "Décidé le"]
H_REPRIS = ["Repreneur ou nouveau nom", "Ancienne société", "SIREN ancienne société", "Adresse retenue", "Écartée le"]


def _ligne(entetes: list, valeurs: list, **extra) -> dict:
    return dict(zip(entetes, valeurs)) | extra


def _tables(socs: list) -> dict:
    """Toutes les lignes de l'export et de l'envoi direct, calculées une seule fois."""
    from v3 import decouper_adresse
    import v3_doublons as DOUBLONS
    socs = [s | {"data": (s["data"] or {}) | {"id": DOUBLONS.id_garde(s, str((s["data"] or {}).get("id", "") or ""))}}
            if (s.get("doublons_ancien") or s.get("doublons_hs")) and (s["data"] or {}).get("id") else s for s in socs]   # fiche fusionnée → fiche gardée
    validees =[s for s in socs if s["validation"] in ("Société validée", "Contacts validés")]
    ecartees = [s for s in socs if s["validation"] == "Écartée"]
    # « pas de site » confirmé à la main (03/12) : vide, sans repli sur le site trouvé par l'outil
    domaine_de = {s["page"]: "" if s.get("sans_site") else s["domaine"] or (s["data"] or {}).get("domaine", "") for s in socs}
    t = {"ecartees_n": len(ecartees)}

    # ── sociétés
    t["soc"] = []
    for s in validees:
        d = s["data"] or {}
        rue, cp, ville = decouper_adresse(s["adresse_retenue"])
        eff = d.get("effectif_linkedin", "")
        t["soc"].append(_ligne(H_SOC, [
            domaine_de[s["page"]], s["nom"], s["siren"], d.get("linkedin") or d.get("linkedin_site", ""),
            rue, cp, ville, s["source_retenue"], eff, _date(s["traitee"]) if eff != "" else "", d.get("croissance_effectif", ""),
            d.get("statut_activite") or d.get("statut", ""), d.get("raison_sociale", ""), d.get("naf", ""), VALID.activite_de(d), d.get("secteur", ""),
            re.sub(r"^\W+", "", d.get("verdict_domiciliation", "")).strip(), s.get("base_quali") or d.get("base_quali_crm", ""),
            s.get("debut_bail", ""), "oui" if s.get("flexoffice") else "",
            (s.get("operateur_flex") or "").replace("(aucun)", "").replace(" (probable)" if s.get("flexoffice") else "(probable)",
                                                    "" if s.get("flexoffice") else "(à confirmer)").strip(),
            d.get("id", ""), "", _date(s["validee"])], _adresse=s["adresse_retenue"], _page=s["page"],
            _sans_site=bool(s.get("sans_site"))))

    # ── contacts (nouveaux validés par les négos)
    t["new"], t["exist"] = [], []
    for s in socs:
        if s["validation"] == "Écartée":
            continue
        dirs = {VALID.cle_contact(x): x for x in VALID.nouveaux_dirigeants(s["data"] or {})}
        dec_a = {str(x.get("id")): x for x in s["decisions"] if x.get("type") == "ailleurs"}
        for cle, e in s["nouveaux"].items():
            if e.get("etat") != "prêt pour HubSpot":
                continue
            d = dirs.get(cle, {})
            f = VALID.fiche_nouveau(d, e) if d else {k: e.get("final_" + k, e.get(k, "")) for k in VALID.CHAMPS_MODIFIABLES}
            nom_complet = e.get("nom_complet") or d.get("nom_complet", "")
            prenom, nom = _prenom_nom(nom_complet, e.get("prenom") or d.get("prenom", ""), e.get("nom") or d.get("nom", ""))
            # adresse passée par Captain Verify (et jugée ok) ; une adresse saisie à la main ne l'est pas
            cv = "oui" if f.get("email") and d.get("cv_statut") == "ok" and "email" not in e.get("modifie", []) else "non"
            commun = [prenom, nom, f.get("email", ""), f.get("telephone", ""), f.get("fonction", ""), f.get("role", ""),
                      f.get("linkedin", ""), domaine_de[s["page"]], s["nom"]]
            societe_ok = "oui" if s["validation"] in ("Société validée", "Contacts validés") else "non (adresse pas encore validée)"
            saisies = ", ".join(e.get("modifie", []))
            extra = {"_nom_complet": nom_complet or f"{prenom} {nom}".strip(), "_org_id": (s["data"] or {}).get("id", ""),
                     "_page": s["page"], "_cle": cle}
            if e.get("action") == "existant":
                a = dec_a.get(str(e.get("fiche_existante")), {})
                t["exist"].append(_ligne(H_EXIST, commun + [
                    e.get("fiche_existante", ""), (d.get("ailleurs_crm") or {}).get("org_nom", "") or a.get("societe_actuelle", ""),
                    a.get("action", "à décider"), _date(e.get("le")), societe_ok, saisies, cv], **extra))
            else:
                t["new"].append(_ligne(H_NEW, commun + [d.get("id") or (s["data"] or {}).get("id", ""), "", "", _date(e.get("le")), societe_ok, saisies,
                                                        e.get("modifie_par", ""), cv], **extra))

    # ── contacts déjà au CRM (décisions admin)
    t["crm"] = []
    for s in socs:
        crm = {str(p.get("id")): p for p in (s["data"] or {}).get("contacts_crm", [])}
        for x in s["decisions"]:
            if (x.get("type") or "crm") != "crm":
                continue
            p = crm.get(str(x.get("id")), {})
            nom_complet = x.get("nom_complet") or p.get("nom_complet", "")
            prenom, nom = _prenom_nom(nom_complet)
            t["crm"].append(_ligne(H_CRM, [
                x.get("action", ""), prenom, nom, x.get("email") or p.get("email", ""), x.get("telephone") or p.get("telephone", ""),
                x.get("fonction") or p.get("fonction", ""), x.get("role") or p.get("role", ""), x.get("linkedin") or p.get("linkedin", ""),
                domaine_de[s["page"]], s["nom"], x.get("id", ""), x.get("statut") or p.get("statut", ""), p.get("detail", ""),
                _date(x.get("le") or s["validee"]), "non"], _nom_complet=nom_complet, _org_id=(s["data"] or {}).get("id", ""),
                _page=s["page"]))
    ordre = {"à supprimer": 0, "marquer parti": 1, "à revoir": 2, "garder": 3}
    t["crm"].sort(key=lambda l: (ordre.get(l["Décision"], 3), l["Société"]))

    # ── contacts partis retrouvés et validés : mise à jour de la fiche existante (nouvelle société, poste, e-mail)
    import v3_partis as PARTIS
    t["partis"], t["soc_partis"], vus = [], [], set()
    for x in [x for x in PARTIS.liste(socs) if x.get("etat") == "validé"]:
        prenom, nom = _prenom_nom(x.get("nom_complet", ""))
        t["partis"].append(_ligne(H_PARTIS, [
            x.get("ancien_email", ""), x.get("email", ""), prenom, nom, x.get("fonction", ""), x.get("role", ""),
            x.get("linkedin", ""), x.get("domaine", ""), x.get("nouvelle_societe", ""), x.get("ancienne_societe", ""),
            x.get("id", ""), " ; ".join(x.get("alertes", [])), _date(x.get("decide_le") or x.get("le"))], _nom_complet=x.get("nom_complet", ""),
            _page=x.get("page", ""), _adresse=x.get("adresse", ""), _linkedin_societe=x.get("linkedin_societe", "")))
        cle = x.get("domaine") or x.get("nouvelle_societe")
        if cle and cle not in vus:
            vus.add(cle)
            rue, cp, ville = decouper_adresse(x.get("adresse", ""))
            t["soc_partis"].append(_ligne(H_SOC_PARTIS, [x.get("domaine", ""), x.get("nouvelle_societe", ""), x.get("linkedin_societe", ""),
                                                         rue, cp, ville, x.get("effectif", "")], _adresse=x.get("adresse", "")))

    # ── sociétés écartées, à supprimer, repreneurs
    t["ecart"] = [_ligne(H_ECART, [s["nom"], domaine_de[s["page"]], s["siren"], (s["data"] or {}).get("id", ""),
                                   s.get("decision_ecart") or "Hors cible HubSpot", s.get("motif_ecart", ""), s.get("repreneur", ""),
                                   _date(s["validee"])], _decision=s.get("decision_ecart") or "") for s in ecartees]
    t["suppr"] = [_ligne(H_SUPPR, [s["nom"], (s["data"] or {}).get("id", ""), s["siren"], domaine_de[s["page"]], s.get("motif_ecart", ""),
                                   s.get("repreneur", ""), _date(s["validee"])], _page=s["page"])
                  for s in ecartees if s.get("decision_ecart") == "À supprimer de la base"]
    t["repris"] = [_ligne(H_REPRIS, [s["repreneur"], s["nom"], s["siren"], s.get("adresse_retenue", ""), _date(s["validee"])])
                   for s in ecartees if s.get("repreneur")]          # repreneurs et nouveaux noms : à lancer dans l'enrichisseur
    return t


def _resume(t: dict) -> dict:
    return {"societes": len(t["soc"]), "contacts": len(t["new"]), "existants": len(t["exist"]), "crm": len(t["crm"]),
            "ecartees": t["ecartees_n"], "a_supprimer": len(t["suppr"]), "partis": len(t["partis"]), "repreneurs": len(t["repris"])}


def _lisez_moi(wb, lignes: list):
    ws = wb.active
    ws.title = "Lisez-moi"
    for l in lignes:
        ws.append([l])
    ws["A1"].font = Font(name="Arial", bold=True, size=13, color="4A1E5C")
    ws.column_dimensions["A"].width = 120


def _onglet(wb, titre: str, entetes: list, lignes: list):
    from v3 import feuille
    feuille(wb, titre, entetes, [[l.get(h, "") for h in entetes] for l in lignes])


def anciens_envois(socs: list) -> dict:
    """Identifiants créés dans l'ancien CRM par les envois du 01/12 au 21/12 (colonne Notion « Pipedrive envoyé », lue seulement) :
    la migration les a repris dans HubSpot, ils servent à y retrouver ces fiches au lieu de les recréer."""
    return {s["page"]: VALID._json(s.get("ancien_envoi"), {}) or {} for s in socs}


def _avec_ids_envoyes(t: dict, socs: list) -> dict:
    """Identifiants obtenus par « Envoyer dans HubSpot » repris dans le fichier (11/12/2026, demande de Marie).

    Une société ou un contact créé par l'envoi a son identifiant dans le journal « HubSpot envoyé » (org, personnes),
    pas dans la fiche mémoire. Lignes copiées : l'envoi lit `_tables` directement."""
    journal, anciens = {s["page"]: VALID._json(s.get("hubspot_envoye"), {}) or {} for s in socs}, anciens_envois(socs)
    def ident(page, cle, contact=None):
        for source in (journal, anciens):
            j = source.get(page) or {}
            if (v := (j.get("personnes") or {}).get(contact) if contact is not None else j.get(cle)):
                return str(v)
        return ""
    t = dict(t)
    soc = []
    for l in t["soc"]:
        l = dict(l)
        page = l.get("_page")
        l["ID CRM"] = str((journal.get(page) or {}).get("org") or l.get("ID CRM") or "").strip() or ident(page, "org")
        l["Dans HubSpot"] = "oui" if "org" in ((journal.get(page) or {}).get("sig") or {}) else "pas encore envoyée"
        soc.append(l)
    new = []
    for l in t["new"]:
        l = dict(l)
        page = l.get("_page")
        l["ID société CRM"] = l["_org_id"] = str((journal.get(page) or {}).get("org") or l.get("ID société CRM") or "").strip() or ident(page, "org")
        l["ID contact CRM"] = ident(page, "", l.get("_cle"))
        l["Dans HubSpot"] = "oui" if f"p:{l.get('_cle')}" in ((journal.get(page) or {}).get("sig") or {}) else "pas encore envoyé"
        new.append(l)
    t["soc"], t["new"] = soc, new
    return t


def construire(socs: list) -> tuple:
    """Export au format d'import HubSpot."""
    auj = datetime.now(timezone.utc).date().isoformat()
    t = _avec_ids_envoyes(_tables(socs), socs)
    l_crm = t["crm"]
    wb = Workbook()
    _lisez_moi(wb, [
        f"ENRICHISSEUR V3 · export des validations pour HubSpot · {auj}",
        "Fichier cumulatif : tout ce qui est validé à ce jour. HubSpot reconnaît les sociétés par le domaine et les contacts par l'e-mail :",
        "réimporter le même fichier met à jour les fiches au lieu de créer des doublons.", "",
        f"Sociétés validées : {len(t['soc'])}",
        f"Contacts à créer (validés par les négos) : {len(t['new'])}",
        f"Contacts déjà dans HubSpot ailleurs (à rattacher ou déplacer) : {len(t['exist'])}",
        f"Décisions sur les contacts CRM : {len(l_crm)} (dont {sum(1 for l in l_crm if l['Décision'] == 'marquer parti')} à marquer partis, {sum(1 for l in l_crm if l['Décision'] == 'à supprimer')} à supprimer)",
        f"Sociétés écartées : {t['ecartees_n']}, dont {len(t['suppr'])} à supprimer de HubSpot (onglet dédié)", "",
        "Contacts partis : contacts retrouvés dans une nouvelle société et validés. Mise à jour de la fiche existante :",
        "  importer avec « Email actuel » comme clé ; le nouvel e-mail va dans une propriété (« nouvel_email ») ou se corrige à la main.",
        "  Les nouvelles sociétés sont dans « Sociétés des partis » (à importer avant, pour l'association par domaine).", "",
        "Ordre d'import conseillé dans HubSpot : 1. Sociétés  2. Contacts à créer (associés par Company Domain Name)",
        "  3. Contacts existants et Contacts CRM : à traiter à la main ou en import de mise à jour (clé = e-mail).",
        "Propriétés HubSpot à créer avant l'import : date_validation_societe, date_validation_contact, effectif_linkedin,",
        "  statut_activite, domiciliation, role_dirigeant, captain_verify (case à cocher). Les colonnes « Date validation » et",
        "  « Captain Verify » (oui = e-mail vérifié et jugé ok) sont prévues pour elles.",
        "Les contacts dont la société n'est pas encore validée sont signalés (colonne « Société validée ? »).",
        "Le plus simple reste le bouton « Envoyer dans HubSpot » de l'écran de validation : ce fichier sert de contrôle ou de secours.",
        "ID CRM : Record ID HubSpot (12 chiffres). Un numéro plus court vient de l'ancien CRM : il correspond à la propriété HubSpot",
        "  « ID pipedrive loc ( A garder) ». Colonne « Dans HubSpot » : oui = déjà envoyé par le bouton."])
    for titre, h, cle in (("Sociétés", H_SOC, "soc"), ("Contacts à créer", H_NEW, "new"), ("Contacts existants", H_EXIST, "exist"),
                          ("Contacts CRM", H_CRM, "crm"), ("Contacts partis", H_PARTIS, "partis"),
                          ("Sociétés des partis", H_SOC_PARTIS, "soc_partis"), ("Sociétés écartées", H_ECART, "ecart"),
                          ("À supprimer", H_SUPPR, "suppr"), ("Repreneurs", H_REPRIS, "repris")):
        _onglet(wb, titre, h, t[cle])
    b = io.BytesIO()
    wb.save(b)
    return b.getvalue(), _resume(t)


def nom_fichier() -> str:
    return f"enrichisseur_v3_export_hubspot_{datetime.now(timezone.utc):%Y-%m-%d}.xlsx"


# Export en tâche de fond : lire des centaines de fiches Notion prend plusieurs minutes (une requête Notion toutes les
# 0,4 s pour tout le serveur), bien plus que ce qu'un navigateur attend. Le fichier prêt reste disponible une heure.
EXPORT = {"actif": False, "fait": 0, "total": 0, "phase": "", "erreur": "", "xl": None, "resume": {}, "pret_le": 0.0,
          "mail": False, "envoi": "", "debut": 0.0}
EXPORT_GARDE = 3600


def _pret() -> bool:
    return bool(EXPORT.get("xl")) and time.time() - EXPORT["pret_le"] < EXPORT_GARDE


def _corps_mail(r: dict) -> str:
    return "\n".join([
        "Bonjour,", "", "Voici l'export des validations de l'enrichisseur v3, prêt pour l'import HubSpot.", "",
        f"Sociétés validées : {r['societes']}", f"Contacts à créer : {r['contacts']}",
        f"Contacts déjà dans HubSpot ailleurs : {r['existants']}", f"Décisions sur les contacts CRM : {r['crm']}",
        f"Sociétés écartées : {r['ecartees']} (dont {r.get('a_supprimer', 0)} à supprimer de HubSpot)",
        f"Contacts partis retrouvés (mise à jour) : {r.get('partis', 0)}", "",
        *([f"Fiches Notion illisibles, absentes de ce fichier : {', '.join(r['sautees'])}", ""] if r.get("sautees") else []),
        "Le fichier est cumulatif : tout ce qui est validé à ce jour. Le mode d'emploi est dans l'onglet Lisez-moi.", "",
        "Enrichisseur v3"])


async def _envoyer_mail():
    await asyncio.to_thread(SUIVI._envoyer, SUIVI.COPIE_COMPLETE, f"Enrichisseur v3 · export HubSpot du {datetime.now():%d/%m/%Y}",
                            _corps_mail(EXPORT["resume"]), EXPORT["xl"], nom_fichier())


async def _preparer():
    EXPORT.update(actif=True, phase="lecture de la mémoire Notion", erreur="", fait=0, total=0, envoi="", sautees=[],
                  en_lecture={}, debut=time.time())
    try:
        xl, r = construire(await _donnees(EXPORT))
        EXPORT.update(xl=xl, resume=r | {"sautees": list(EXPORT.get("sautees", []))}, pret_le=time.time(), phase="prêt")
        if EXPORT["mail"]:
            EXPORT["phase"] = "envoi du mail"
            await _envoyer_mail()
            EXPORT["envoi"] = f"envoyé à {', '.join(SUIVI.COPIE_COMPLETE)}"
        EXPORT["phase"] = "prêt"
    except Exception as e:
        EXPORT.update(erreur=f"{type(e).__name__} : {e}", phase="erreur")
        print(f"[V3 EXPORT] {e}")
    finally:
        EXPORT.update(actif=False, mail=False)


def _lancer(mail: bool):
    EXPORT["mail"] = EXPORT["mail"] or bool(mail)
    if not EXPORT["actif"]:
        asyncio.create_task(_preparer())


def _notion() -> str:
    import time as _t, notion_debit as D
    pause = D._ETAT["pause_jusqua"] - _t.monotonic()
    return (f"Notion demande de patienter ({int(pause)} s)" if pause > 0 else "") + \
           (f" · {D._ETAT['refus']} refus Notion depuis le démarrage du serveur" if D._ETAT["refus"] else "")


def _etat() -> dict:
    return {k: EXPORT.get(k) for k in ("actif", "fait", "total", "phase", "erreur", "envoi")} | {
        "sautees": EXPORT.get("sautees", []), "en_lecture": list((EXPORT.get("en_lecture") or {}).values()), "notion": _notion(),
        "pret": _pret(), "resume": EXPORT["resume"] if _pret() else {},
        "pret_depuis_min": int((time.time() - EXPORT["pret_le"]) // 60) if _pret() else None}


_XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"


def _servir(refaire: int) -> HTMLResponse | StreamingResponse:
    url = "/v3/validation/api/export"
    if _pret() and not refaire and not EXPORT["actif"]:
        return StreamingResponse(io.BytesIO(EXPORT["xl"]), headers={"Content-Disposition": f'attachment; filename="{nom_fichier()}"'},
                                 media_type=_XLSX)
    if refaire and not EXPORT["actif"]:
        EXPORT.update(xl=None, pret_le=0.0, erreur="")
    # Échec : on l'affiche et on s'arrête. Avant le 20/11, chaque rechargement de la page relançait une préparation
    # (plusieurs minutes de lecture Notion), si bien qu'une erreur donnait une page « Préparation » sans fin.
    echec = EXPORT["erreur"]
    if echec and not EXPORT["actif"]:
        return HTMLResponse(f"""<!doctype html><meta charset="utf-8"><title>Export en échec</title>
<body style="font:16px system-ui;margin:40px;color:#2b2233;background:#faf8f5">
<p>La préparation de l'export HubSpot a échoué : <b>{echec}</b></p>
<p><a href="{url}?refaire=1">Réessayer</a> · <a href="/v3/validation">Retour à la validation</a></p></body>""")
    _lancer(False)
    avance = f"{EXPORT['fait']} / {EXPORT['total']} sociétés lues" if EXPORT["total"] else "démarrage"
    if EXPORT["actif"] and EXPORT.get("debut"):
        avance += f", depuis {int((time.time() - EXPORT['debut']) // 60)} min"
    msg = f"Préparation de l'export HubSpot en cours ({avance}). Le téléchargement démarre tout seul quand le fichier est prêt."
    enc = list((EXPORT.get("en_lecture") or {}).values())
    if enc:
        msg += f"<br><small>En lecture : {', '.join(enc)}. Une fiche qui ne répond pas est sautée au bout de {LECTURE_MAX // 60} min.</small>"
    if (n := _notion()):
        msg += f"<br><small>{n}</small>"
    msg += ("<br><small>Si un lancement tourne en même temps (voir /v3/journee), la lecture de Notion est nettement plus lente : "
            "comptez plutôt 15 à 30 minutes.</small>")
    return HTMLResponse(f"""<!doctype html><meta charset="utf-8"><meta http-equiv="refresh" content="8;url={url}">
<title>Export en préparation</title><body style="font:16px system-ui;margin:40px;color:#2b2233;background:#faf8f5">
<p>{msg}</p><p style="color:#776">Cette page se recharge toutes les 8 secondes. Comptez quelques minutes.</p>
<p><a href="/v3/validation">Retour à la validation</a></p></body>""")


@router.get("/v3/validation/api/export")
async def telecharger(req: Request, refaire: int = 0):
    """Fichier prêt depuis moins d'une heure : téléchargé tout de suite (&refaire=1 pour en refaire un).
    Sinon la préparation part en tâche de fond et une page d'attente se recharge toute seule."""
    if (x := VALID._refus(req, "admin")):
        return x
    return _servir(refaire)


@router.get("/v3/validation/api/export/etat")
async def export_etat(req: Request):
    if (x := VALID._refus(req, "admin")):
        return x
    return _etat()


@router.post("/v3/validation/api/export/mail")
async def envoyer(req: Request):
    """Prépare l'export en tâche de fond et l'envoie par mail ; répond tout de suite."""
    if (x := VALID._refus(req, "admin")):
        return x
    if not (SUIVI.SMTP_USER and SUIVI.SMTP_PASS and SUIVI.COPIE_COMPLETE):
        return JSONResponse({"erreur": "envoi de mail non configuré (SMTP_USER / SMTP_PASS / COPIE_FICHIER_COMPLET)"}, 500)
    if _pret() and not EXPORT["actif"]:                # fichier tout frais : envoyé tel quel
        try:
            await _envoyer_mail()
        except Exception as e:
            return JSONResponse({"erreur": f"envoi impossible : {e}"}, 502)
        return _etat() | {"envoye_a": SUIVI.COPIE_COMPLETE}
    _lancer(True)
    return _etat() | {"en_preparation": True, "envoye_a": SUIVI.COPIE_COMPLETE}


# ───────────────────────── liste de phoning d'un fichier lancé ─────────────────────────
_SUITE = re.compile(r"( \((suite \d+/\d+|relance[^)]*)\))+$")


@router.get("/v3/contacts/api/phoning")
async def phoning(req: Request, lancement: str = ""):
    """Excel de phoning d'un fichier lancé (toutes ses suites) : nouveaux contacts validés (« prêt pour HubSpot »)
    + contacts déjà dans HubSpot (sauf ceux marqués partis / à supprimer).
    Admin : tout ; négo : ses sociétés seulement (même règle que son écran)."""
    if (x := VALID._refus(req, "negos")):
        return x
    base = _SUITE.sub("", lancement.strip())
    if len(base) < 3:
        return JSONResponse({"erreur": "précisez le fichier (?lancement=…)"}, 400)
    qui = await VALID.moi(req)
    if not qui.get("role"):
        return JSONResponse({"erreur": "accès refusé : reconnectez-vous"}, 403)
    socs = [s for s in await VALID._toutes()
            if any(_SUITE.sub("", l.strip()) == base for l in (s.get("lancement") or "").split(";"))
            and s["validation"] != "Écartée" and VALID.visible_par(qui, s)]

    async def lire(s):
        for essai in range(3):
            try:
                async with _SEM:
                    s["data"] = await MEM.lire(s["page"])
                break
            except Exception:
                s["data"] = {}
                await asyncio.sleep(2 + 2 * essai)
        s["nouveaux"] = VALID._json(s["nouveaux"], {})
        s["decisions"] = VALID._json(s["decisions"], [])
        return s
    socs = await asyncio.gather(*(lire(s) for s in socs))
    lignes = []
    for s in sorted(socs, key=lambda s: (s["nom"] or "").lower()):
        d0 = s["data"] or {}
        adresse = s.get("adresse_retenue") or d0.get("adresse_proposee") or d0.get("adresse_crm") or ""
        soc = [s["nom"], "" if s.get("sans_site") else s.get("domaine") or d0.get("domaine", ""), adresse, d0.get("effectif_linkedin", "")]
        # nouveaux contacts validés
        dirs = {VALID.cle_contact(x): x for x in VALID.nouveaux_dirigeants(d0)}
        for cle, e in s["nouveaux"].items():
            if e.get("etat") != "prêt pour HubSpot":
                continue
            d = dirs.get(cle, {})
            f = VALID.fiche_nouveau(d, e) if d else {k: e.get("final_" + k, e.get(k, "")) for k in VALID.CHAMPS_MODIFIABLES}
            prenom, nom = _prenom_nom(e.get("nom_complet") or d.get("nom_complet", ""), e.get("prenom") or d.get("prenom", ""),
                                      e.get("nom") or d.get("nom", ""))
            autre = (d.get("ailleurs_crm") or {}).get("org_nom", "")
            lignes.append(soc + ["Nouveau contact", prenom, nom, f.get("fonction", ""), f.get("role", ""), f.get("email", ""),
                                 f.get("telephone", ""), f.get("linkedin", ""),
                                 f"validé le {_date(e.get('le'))}" + (f" · déjà dans HubSpot chez {autre}" if autre else ""),
                                 s.get("negos", ""), "", ""])
        # contacts déjà dans HubSpot (corrections de l'écran admin comprises)
        dec = {str(x.get("id")): x for x in s["decisions"] if (x.get("type") or "crm") == "crm"}
        for p in d0.get("contacts_crm", []):
            x = dec.get(str(p.get("id")), {})
            if x.get("action") in ("marquer parti", "à supprimer") or p.get("statut") == "probablement parti" and not x:
                continue
            v = lambda k: (x.get(k) or "").strip() or p.get(k, "")
            prenom, nom = _prenom_nom(p.get("nom_complet", ""))
            etat = x.get("action") or p.get("statut") or "non contrôlé"
            lignes.append(soc + ["HubSpot", prenom, nom, v("fonction"), v("role"), v("email"), v("telephone"), v("linkedin"),
                                 f"{etat} · fiche {p.get('id', '')}" + (f" (doublon {p['fiche_doublon']})" if p.get("fiche_doublon") else ""),
                                 s.get("negos", ""), "", ""])
    from v3 import feuille
    wb = Workbook()
    wb.remove(wb.active)
    feuille(wb, "Phoning", ["Société", "Site", "Adresse des bureaux", "Effectif LinkedIn", "Source", "Prénom", "Nom", "Fonction",
                            "Rôle", "E-mail", "Téléphone", "LinkedIn", "Statut", "Négo", "Date d'appel", "Résultat / notes"], lignes)
    buf = io.BytesIO(); wb.save(buf)
    nom = re.sub(r"[^A-Za-z0-9_-]+", "_", base)[:50].strip("_") or "fichier"
    return StreamingResponse(io.BytesIO(buf.getvalue()), media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                             headers={"Content-Disposition": f'attachment; filename="phoning_{nom}_{datetime.now():%Y-%m-%d}.xlsx"'})
