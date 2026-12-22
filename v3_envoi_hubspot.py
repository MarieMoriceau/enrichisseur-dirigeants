"""Enrichisseur v3 — envoi direct dans HubSpot de tout ce qui est validé (22/12/2026, HubSpot est le seul CRM).

Quatre sortes d'opérations :
  · hs_soc      : société validée → fiche HubSpot mise à jour, ou créée si elle n'existe pas ;
  · hs_contact  : contact validé → créé, ou mis à jour et rattaché à sa société ;
  · hs_detacher : contact marqué « parti » → ses associations aux sociétés sont retirées (18/12) ;
  · hs_parti    : parti retrouvé et validé → nouvelle société, poste, profil LinkedIn, nouvel e-mail en principal (18/12).
Suppressions (sociétés « à supprimer de la base », contacts « à supprimer ») : faites par l'outil après une confirmation à part
(décision de Marie, 22/12). Elles vont dans la corbeille HubSpot. Une société qui a une transaction n'est jamais supprimée.

Reconnaître une fiche existante, avant toute création :
  société : Record ID, identifiant de l'ancien CRM (« à garder »), SIREN, domaine, puis nom strict ;
  contact : Record ID, ancien identifiant, e-mail, puis même nom avec le même profil LinkedIn ou la même société.
Un SIREN ou un e-mail déjà porté par une fiche d'un autre nom n'est jamais écrasé : l'opération est mise de côté, à vérifier.

Déroulé : aperçu (les différences seulement ; une fiche déjà à jour n'est pas renvoyée), 50 premières, puis le reste.
La valeur validée écrase celle de HubSpot. Signatures dans la colonne Notion « HubSpot envoyé » (JSON : sig, org, personnes).
Jeton : variable Render HUBSPOT_TOKEN (app privée, contacts et sociétés en lecture / écriture).
"""
import asyncio, hashlib, json, os, re, time
from datetime import datetime, timezone

import httpx
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

import v3_hubspot as HS
import v3_linkedin as LI
import v3_memoire as MEM
import v3_validation as VALID
from v3_hubspot import nom_normalise

router = APIRouter()
ESSAI = 50
COLONNE = "HubSpot envoyé"
PAUSE = None                      # None = cadence de v3_hubspot (tests : 0)
PROP_ID_PD = HS.PROP_ANCIEN_ID
ETAT = {"essai_fait": False, "actif": False, "phase": "", "fait": 0, "total": 0, "erreurs": [], "journal": [], "fin": "", "apercu": None, "apercu_le": 0.0}
DOSSIER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data")


def _lire_csv(nom: str) -> list:
    import csv
    try:
        with open(os.path.join(DOSSIER, nom), encoding="utf-8-sig") as f:
            return list(csv.DictReader(f))
    except FileNotFoundError:
        return []


def correspondances() -> dict:
    """ID Pipedrive du contact → (Record ID société HubSpot, nom HubSpot). Vérifiées par Marie (21/12) : rattachement direct,
    sans recherche ni création. Fichier data/correspondances_partis_hubspot.csv (on y ajoute des lignes au besoin)."""
    return {r["ID Pipedrive contact"].strip(): (r["Record ID société HubSpot"].strip(), (r.get("Nom dans HubSpot") or "").strip())
            for r in _lire_csv("correspondances_partis_hubspot.csv") if r.get("Record ID société HubSpot", "").strip()}


def ecartes() -> set:
    """Partis remis « à valider » par Marie (data/partis_ecartes.csv, 21/12) : rien n'est envoyé pour eux dans HubSpot,
    ni rattachement ni retrait de l'ancienne société."""
    return {r["ID Pipedrive contact"].strip() for r in _lire_csv("partis_ecartes.csv") if r.get("ID Pipedrive contact")}


def _sig(x) -> str:
    return hashlib.sha1(json.dumps(x, sort_keys=True, ensure_ascii=False, default=str).encode()).hexdigest()[:12]


def _domaine(d: str) -> str:
    d = re.sub(r"^https?://", "", (d or "").strip().lower()).split("/")[0]
    return d[4:] if d.startswith("www.") else d


# ───────────────────────── opérations ─────────────────────────
def operations(t: dict, journaux: dict) -> tuple:
    """(opérations à faire, déjà envoyées). Part des mêmes lignes que l'export (`v3_export._tables`)."""
    ops, deja = [], 0

    def ajouter(page, cle, type_, libelle, **donnees):
        nonlocal deja
        sig = _sig([type_, donnees])
        if (journaux.get(page) or {}).get("sig", {}).get(cle) == sig:
            deja += 1
            return
        ops.append({"page": page, "cle": cle, "sig": sig, "type": type_, "libelle": libelle, **donnees})

    imposees, exclus = correspondances(), ecartes()
    retrouves = {str(l.get("ID contact CRM") or "") for l in t["partis"] if l.get("Nouvelle société")}
    for l in t["crm"]:
        pid = str(l.get("ID contact CRM") or "")
        if l.get("Décision") == "marquer parti" and pid and pid not in retrouves and pid not in exclus:   # retrouvé : plus bas
            ajouter(l["_page"], f"c:{pid}", "hs_detacher", f"{l['_nom_complet']} · parti de {l['Société']}",
                    personne_id=pid, emails=[e for e in [l.get("Email")] if e], ancienne_societe=l.get("Société", ""))
    for l in t["partis"]:
        pid = str(l.get("ID contact CRM") or "")
        if not (pid and l.get("Nouvelle société")) or pid in exclus:
            continue
        hs_id, hs_nom = imposees.get(pid, ("", ""))
        ancien = l.get("Email actuel (clé HubSpot)") or ""
        ajouter(l["_page"], f"d:{pid}", "hs_parti", f"{l['_nom_complet']} → {l['Nouvelle société']}", personne_id=pid,
                emails=[e for e in [ancien, l.get("Nouvel e-mail")] if e], ancien_email=ancien,
                nouvel_email=l.get("Nouvel e-mail") or "", poste=l.get("Job Title") or "", linkedin=l.get("LinkedIn URL") or "",
                ancienne_societe=l.get("Ancienne société", ""), org_nom=l["Nouvelle société"],
                org_domaine=_domaine(l.get("Company Domain Name", "")), org_linkedin=l.get("_linkedin_societe", ""),
                org_adresse=l.get("_adresse", ""), org_hs_id=hs_id, org_hs_nom=hs_nom)
    return ops, deja


# ───────────────────────── écriture dans HubSpot ─────────────────────────
async def _req(c, methode, chemin, ok_404=False, **kw):
    return await HS.req(c, methode, chemin, ok_404=ok_404, pause=PAUSE, **kw)


async def _chercher(c, objet: str, filtres: list, proprietes: list) -> list:
    d = await _req(c, "POST", f"/crm/v3/objects/{objet}/search",
                   json={"filterGroups": [{"filters": filtres}], "properties": proprietes, "limit": 10})
    return d.get("results") or []


PROPS_CONTACT = HS.PROPS_CONTACT


async def trouver_contact(c, op: dict) -> dict:
    """Le contact HubSpot de la personne (Record ID, ancien identifiant, puis e-mail) ; {} s'il n'y est pas."""
    if HS.est_hubspot(op["personne_id"]):
        r = await _req(c, "GET", f"/crm/v3/objects/contacts/{op['personne_id']}", ok_404=True, params={"properties": ",".join(PROPS_CONTACT)})
        if r.get("id"):
            return r
    elif op["personne_id"]:
        r = await _chercher(c, "contacts", [{"propertyName": PROP_ID_PD, "operator": "EQ", "value": op["personne_id"]}], PROPS_CONTACT)
        if r:
            return r[0]
    for e in op.get("emails") or []:
        r = await _chercher(c, "contacts", [{"propertyName": "email", "operator": "EQ", "value": e}], PROPS_CONTACT)
        if r:
            return r[0]
    return {}


async def _societes_du_contact(c, cid: str) -> list:
    d = await _req(c, "GET", f"/crm/v4/objects/contacts/{cid}/associations/companies", params={"limit": 100})
    return [str(x["toObjectId"]) for x in d.get("results") or []]


async def _noms_societes(c, ids: list) -> list:
    if not ids:
        return []
    d = await _req(c, "POST", "/crm/v3/objects/companies/batch/read",
                   json={"inputs": [{"id": i} for i in ids], "properties": ["name"]})
    return [(x.get("properties") or {}).get("name") or x["id"] for x in d.get("results") or []]


def domaine_email(e: str) -> str:
    """Domaine d'une adresse, vide pour les messageries grand public (gmail, outlook…)."""
    from formats_email import WEBMAILS
    d = (e or "").strip().lower().rpartition("@")[2]
    return "" if not d or d in WEBMAILS else d


MOTS_VIDES = {"sas", "sa", "sarl", "sasu", "selarl", "selas", "aarpi", "groupe", "group", "cabinet", "avocat", "avocats", "associes",
              "associe", "partners", "partner", "conseil", "conseils", "consulting", "france", "the", "and", "les", "des", "société",
              "societe", "law", "firm", "legal", "international", "holding", "services", "service", "gestion", "capital", "management",
              "company", "corporate", "finance", "financial", "investissement", "investissements", "paris", "agence", "studio"}


def _mots(t: str) -> set:
    import unicodedata
    t = unicodedata.normalize("NFKD", (t or "").lower()).encode("ascii", "ignore").decode()
    return {m for m in re.split(r"[^a-z0-9]+", t) if (len(m) >= 3 or m.isdigit()) and m not in MOTS_VIDES}


def nom_colle(nouveau: str, nom_hs: str, domaine: str = "") -> bool:
    """La fiche HubSpot trouvée par le domaine d'un e-mail est-elle bien la nouvelle société ?
    Un mot significatif commun entre les noms, ou un mot du nouveau nom dans le domaine (« MAD » / madnetwork.fr)."""
    mots = _mots(nouveau)
    if mots & _mots(nom_hs):
        return True
    racine = re.sub(r"[^a-z0-9]", "", (domaine or "").rsplit(".", 1)[0].lower())
    return any(m in racine for m in mots if len(m) >= 3)


async def societe_du_parti(c, op: dict, creer: bool = True) -> tuple:
    """(id, comment trouvée, nom HubSpot, domaine HubSpot). Ordre (21/12, demande de Marie) : domaine de la nouvelle
    société, domaine du nouvel e-mail, domaine de l'ancien e-mail, puis nom ; créée sinon (si creer).
    Par un e-mail, la fiche n'est retenue que si son nom colle avec la nouvelle société (`nom_colle`) : simulé sur les
    330 partis du 21/12, le domaine de l'e-mail désignait souvent l'ancienne société (Lexcase, Akeance, Randstad…).
    Plusieurs fiches sur un domaine : celle dont le nom colle, sinon la première."""
    if op.get("org_hs_id"):                              # correspondance vérifiée par Marie : ni recherche ni création
        return op["org_hs_id"], "correspondance vérifiée", op.get("org_hs_nom") or "", ""
    essais = [(op.get("org_domaine"), "domaine")]
    for cle, quoi in (("nouvel_email", "domaine du nouvel e-mail"), ("ancien_email", "domaine de l'ancien e-mail")):
        essais.append((domaine_email(op.get(cle)), quoi))
    vus = set()
    for dom, quoi in essais:
        if not dom or dom in vus:
            continue
        vus.add(dom)
        fiches = await _chercher(c, "companies", [{"propertyName": "domain", "operator": "EQ", "value": dom}], ["name", "domain"])
        bonnes = [x for x in fiches if nom_colle(op["org_nom"], (x.get("properties") or {}).get("name") or "", dom)]
        if quoi != "domaine":
            fiches = bonnes                              # par un e-mail : seulement si le nom colle
        if fiches:
            x = (bonnes or fiches)[0]
            p = x.get("properties") or {}
            plus = f", {len(fiches)} fiches sur ce domaine" if len(fiches) > 1 else ""
            return str(x["id"]), f"trouvée par {quoi}{plus}", p.get("name") or "", p.get("domain") or dom
    cible = nom_normalise(op["org_nom"])
    if cible:
        requetes = [op["org_nom"]] + sorted(_mots(op["org_nom"]) | {m for m in re.split(r"\W+", op["org_nom"]) if len(m) >= 2}, key=len, reverse=True)[:1]
        vus_req = set()
        for q in requetes:
            if q.lower() in vus_req:
                continue
            vus_req.add(q.lower())
            d = await _req(c, "POST", "/crm/v3/objects/companies/search", json={"query": q, "properties": ["name", "domain"], "limit": 100})
            egales = [x for x in d.get("results") or [] if nom_normalise((x.get("properties") or {}).get("name")) == cible]
            if egales:
                p = egales[0].get("properties") or {}
                plus = f", {len(egales)} fiches de ce nom" if len(egales) > 1 else ""
                return str(egales[0]["id"]), f"trouvée par nom{plus}", p.get("name") or "", p.get("domain") or ""
    if not creer:
        return "", "à créer", "", op.get("org_domaine") or ""
    from v3 import decouper_adresse
    rue, cp, ville = decouper_adresse(op.get("org_adresse") or "")
    props = {k: v for k, v in {"name": op["org_nom"], "domain": op.get("org_domaine"), "linkedin_company_page": op.get("org_linkedin"),
                               "address": rue, "zip": cp, "city": ville}.items() if v}
    cree = await _req(c, "POST", "/crm/v3/objects/companies", json={"properties": props})
    return str(cree["id"]), "créée", op["org_nom"], op.get("org_domaine") or ""


async def _ecrire_contact(c, contact: dict, props: dict, email: str) -> str:
    """Écrit les propriétés d'un contact existant. Nouvel e-mail : en principal, l'ancien gardé en secondaire (non bloquant) ;
    s'il est déjà pris par une autre fiche, le reste est écrit quand même. Renvoie la remarque éventuelle."""
    cid = str(contact["id"])
    actuel = ((contact.get("properties") or {}).get("email") or "").lower()
    note = ""
    if email and email.lower() != actuel:
        try:
            await _req(c, "PATCH", f"/crm/v3/objects/contacts/{cid}", json={"properties": {**props, "email": email}})
            props = {}
            if actuel:
                try:
                    await _req(c, "PUT", f"/contacts/v1/secondary-email/{cid}/email/{actuel}")
                except RuntimeError:
                    note = ", ancien e-mail non gardé en secondaire"
        except RuntimeError as e:
            if "409" not in str(e):
                raise
            note = f", nouvel e-mail {email} déjà porté par une autre fiche HubSpot : non écrit"
    if props:
        await _req(c, "PATCH", f"/crm/v3/objects/contacts/{cid}", json={"properties": props})
    return note


async def executer(op: dict, c: httpx.AsyncClient, journal: dict = None) -> str:
    if op["type"] in ("hs_soc", "hs_contact", "hs_supprimer"):
        return await FICHES[op["type"]](c, op, journal if journal is not None else {})
    contact = await trouver_contact(c, op)
    if not contact:
        raise RuntimeError("contact absent de HubSpot (ni par son identifiant ni par l'e-mail)")
    cid = str(contact["id"])
    anciennes = await _societes_du_contact(c, cid)
    if op["type"] == "hs_detacher":
        for s in anciennes:
            await _req(c, "DELETE", f"/crm/v4/objects/contacts/{cid}/associations/companies/{s}", ok_404=True)
        return f"contact {cid} détaché de {len(anciennes)} société(s)"
    if op["type"] != "hs_parti":
        raise RuntimeError(f"opération inconnue {op['type']}")
    sid, comment, nom_hs, _ = await societe_du_parti(c, op)
    comment = f"{comment} : {nom_hs}" if nom_hs and comment != "créée" else comment
    props = {k: v for k, v in {"jobtitle": op.get("poste"), "hs_linkedin_url": op.get("linkedin"), "company": op["org_nom"]}.items() if v}
    note = await _ecrire_contact(c, contact, props, (op.get("nouvel_email") or "").strip())
    for s in anciennes:
        if s != sid:
            await _req(c, "DELETE", f"/crm/v4/objects/contacts/{cid}/associations/companies/{s}", ok_404=True)
    await _req(c, "PUT", f"/crm/v4/objects/contacts/{cid}/associations/default/companies/{sid}")
    return f"contact {cid} rattaché à {op['org_nom']} ({sid}, {comment}){note}"


# ───────────────────────── sociétés et contacts validés (22/12) ─────────────────────────
LIBELLES = {"name": "Nom", "domain": "Site", "website": "Site web", "siren": "SIREN", "linkedin_company_page": "Page LinkedIn",
            "address": "Rue", "zip": "Code postal", "city": "Ville", "activite": "Activité", "effectf": "Effectif LinkedIn",
            "base_quali": "Base quali", "operateur_flex": "Opérateur flex", "date_debut_du_bail": "Début de bail",
            "annee_debut_de_bail": "Année début de bail", "adresse_verifiee": "Adresse vérifiée le", "firstname": "Prénom",
            "lastname": "Nom", "email": "E-mail", "phone": "Téléphone", "telephone_2": "Téléphone 2", "jobtitle": "Poste",
            "hs_linkedin_url": "LinkedIn", "company": "Société (texte)", "a_supprimer": "A supprimer"}


def props_societe(l: dict) -> tuple:
    """(propriétés HubSpot d'une ligne « Sociétés » de l'export, remarques). Une valeur vide n'efface rien,
    sauf le site quand « pas de site » a été confirmé à la main."""
    notes, dom = [], _domaine(l.get("Company Domain Name", ""))
    p = {"domain": dom, "siren": l.get("SIREN") if re.fullmatch(r"\d{9}", str(l.get("SIREN") or "")) else "",
         "linkedin_company_page": l.get("LinkedIn Company Page"), "address": l.get("Street Address"), "zip": l.get("Postal Code"),
         "city": l.get("City"), "activite": l.get("ACTIVITÉ"), "effectf": l.get("Effectif LinkedIn"),
         "operateur_flex": l.get("Opérateur flex")}
    if l.get("Base quali"):
        p["base_quali"] = HS.base_quali_vers(l["Base quali"])
        if not p["base_quali"]:
            notes.append(f"Base quali « {l['Base quali']} » absente de la liste HubSpot : non écrite")
    bail = str(l.get("Début de bail") or "")
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", bail):
        p["date_debut_du_bail"] = bail
    elif re.fullmatch(r"\d{4}", bail):
        p["annee_debut_de_bail"] = bail
    if l.get("Date validation société") and l.get("_adresse"):
        p["adresse_verifiee"] = l["Date validation société"]
    p = {k: str(v).strip() for k, v in p.items() if v not in (None, "") and str(v).strip()}
    if l.get("_sans_site"):
        p |= {"domain": "", "website": ""}
    return p, notes


def props_contact(l: dict, nom: bool = True) -> dict:
    p = {"email": (l.get("Email") or "").strip().lower(), "phone": l.get("Phone Number"), "jobtitle": l.get("Job Title"),
         "hs_linkedin_url": l.get("LinkedIn URL")}
    if nom:
        p |= {"firstname": l.get("First Name"), "lastname": l.get("Last Name"), "company": l.get("Société") or l.get("Nouvelle société")}
    if "@" not in p["email"] or "." not in p["email"].rpartition("@")[2]:      # « x@oceaneconsulting » : HubSpot refuserait toute la fiche
        p["email"] = ""
    return {k: str(v).strip() for k, v in p.items() if v not in (None, "") and str(v).strip()}


def operations_fiches(t: dict, journaux: dict, anciens: dict) -> tuple:
    """(opérations, suppressions, déjà envoyées, contacts en attente de leur société). Groupées par société :
    la société d'abord, puis ses contacts. `anciens` : identifiants créés par les envois faits dans l'ancien CRM."""
    par_page, suppr, deja, attente = {}, [], 0, 0

    def ajouter(liste, page, cle, type_, libelle, **donnees):
        nonlocal deja
        sig = _sig([type_, {k: v for k, v in donnees.items() if k not in ("notes", "ident")}])
        if (journaux.get(page) or {}).get("sig", {}).get(cle) == sig:
            deja += 1
            return
        liste.append({"page": page, "cle": cle, "sig": sig, "type": type_, "libelle": libelle, **donnees})

    def societe(l, nom):
        """De quoi retrouver la société d'une ligne, qu'elle soit déjà validée ou non."""
        page = l["_page"]
        ident = (journaux.get(page) or {}).get("org") or l.get("ID CRM") or l.get("_org_id") or (anciens.get(page) or {}).get("org") or ""
        return {"ident": str(ident), "siren": sirens.get(page, ""), "domaine": _domaine(l.get("Company Domain Name", "")), "nom": nom}

    sirens = {l["_page"]: str(l.get("SIREN") or "") for l in t["soc"]}
    validees = set(sirens)
    for l in t["soc"]:
        p, notes = props_societe(l)
        s = societe(l, l["Name"])
        ajouter(par_page.setdefault(l["_page"], []), l["_page"], "org", "hs_soc", l["Name"], props=p, notes=notes,
                societe={k: v for k, v in s.items() if k != "ident"}, ident=s["ident"])

    def contact(l, cle, nom_soc, pid, mode, props, libelle, creer):
        s = societe(l, nom_soc)
        ajouter(par_page.setdefault(l["_page"], []), l["_page"], cle, "hs_contact", libelle, personne_id=str(pid or ""), mode=mode,
                props=props, societe={k: v for k, v in s.items() if k != "ident"}, ident=s["ident"], nom_complet=l["_nom_complet"],
                creer=creer, notes=[])

    for l in t["new"]:
        s = societe(l, l["Société"])
        if l["_page"] not in validees and not s["ident"]:
            attente += 1                                 # société pas encore validée ni connue de HubSpot
            continue
        pid = ((journaux.get(l["_page"]) or {}).get("personnes") or {}).get(l["_cle"]) \
            or ((anciens.get(l["_page"]) or {}).get("personnes") or {}).get(l["_cle"], "")
        contact(l, "p:" + l["_cle"], l["Société"], pid, "ajouter", props_contact(l), f"{l['_nom_complet']} · {l['Société']}", True)
    for l in t["exist"]:
        dec, pid = l.get("Décision admin"), l.get("ID contact CRM")
        if pid and dec == "changer de société":
            contact(l, f"x:{pid}", l["Nouvelle société"], pid, "changer", props_contact(l), f"{l['_nom_complet']} → {l['Nouvelle société']}", False)
        elif pid and dec == "deux sociétés":             # possible dans HubSpot : on ajoute la société sans toucher au reste
            contact(l, f"x:{pid}", l["Nouvelle société"], pid, "ajouter", {}, f"{l['_nom_complet']} + {l['Nouvelle société']}", False)
    for l in t["crm"]:
        pid, dec = str(l.get("ID contact CRM") or ""), l.get("Décision")
        if pid and dec == "garder" and (p := props_contact(l, nom=False)):
            contact(l, f"g:{pid}", l["Société"], pid, "garder", p, f"{l['_nom_complet']} · {l['Société']} (corrigé)", False)
        elif pid and dec == "à supprimer":
            ajouter(suppr, l["_page"], f"s:{pid}", "hs_supprimer", f"{l['_nom_complet']} ({l['Société']})", objet="contacts", ident=pid)
    vues = set()
    for l in t["suppr"]:
        i = str(l.get("ID CRM") or "")
        if i and i not in vues:                          # une même fiche peut figurer deux fois
            vues.add(i)
            ajouter(suppr, l["_page"], "suppr", "hs_supprimer", l["Société"], objet="companies", ident=i,
                    societe={"siren": l.get("SIREN") or "", "domaine": _domaine(l.get("Domaine", "")), "nom": l["Société"]})
    return [o for ops in par_page.values() for o in ops], suppr, deja, attente


def _tel(t: str) -> str:
    """« +33 1 42 00 00 00 », « 0033142000000 » et « 01 42 00 00 00 » sont le même numéro."""
    return re.sub(r"^(?:\+|00)33\(?0?\)?", "0", re.sub(r"[^\d+]", "", t or ""))


def _pareil(cle: str, a: str, b: str) -> bool:
    a, b = str(a or "").strip(), str(b or "").strip()
    if cle in ("siren", "annee_debut_de_bail"):
        return HS.entier(a).lstrip("0") == HS.entier(b).lstrip("0")
    if cle in ("phone", "telephone_2"):
        return _tel(a) == _tel(b)
    if cle in ("company", "firstname", "lastname", "city"):      # « PERRIN » et « Perrin » : on ne réécrit pas pour la casse
        return nom_normalise(a) == nom_normalise(b)
    if cle in ("linkedin_company_page", "hs_linkedin_url"):
        from urllib.parse import unquote
        n = lambda t: unquote(t.lower()).split("?")[0].split("linkedin.com", 1)[-1].strip("/")
        return n(a) == n(b)
    if cle in ("domain", "email", "website"):
        return _domaine(a) == _domaine(b) if cle != "email" else a.lower() == b.lower()
    if cle in ("adresse_verifiee", "date_debut_du_bail"):
        return a[:10] == b[:10]
    return a == b


def differences(voulu: dict, fiche: dict) -> dict:
    """Ce qui change vraiment sur la fiche. L'ancien téléphone passe en « Numéro de téléphone 2 » si la case est libre."""
    p = HS.props(fiche)
    d = {k: v for k, v in voulu.items() if not _pareil(k, v, p.get(k, "")) and not (k == "linkedin_company_page" and _pareil(k, v, HS.linkedin_de(p)))}
    if d.get("domain") and p.get("website") and _domaine(p["website"]) != d["domain"]:
        d["website"] = d["domain"]                       # sinon la fiche garde l'ancien site à côté du nouveau
    if "phone" in d and re.search(r"\d{6}", re.sub(r"\D", "", p.get("phone", ""))) and not p.get("telephone_2"):
        d["telephone_2"] = p["phone"]
    return d


class Photo:
    """Fiches HubSpot utiles à l'aperçu, lues par paquets de 100 (des milliers d'opérations en quelques dizaines d'appels)."""
    def __init__(self):
        self.fiches = {"companies": {}, "contacts": {}}
        self.index = {}
        self.liens = {}

    def ajouter(self, objet: str, fiches: list):
        for f in fiches:
            i, p = str(f["id"]), HS.props(f)
            if i in self.fiches[objet]:
                continue
            self.fiches[objet][i] = f
            cles = [("ancien", HS.ancien_id(p))]
            cles += [("siren", HS.siren_de(p)), ("domaine", p.get("domain", "").lower())] if objet == "companies" else [("email", p.get("email", "").lower())]
            for k, v in cles:
                if v:
                    self.index.setdefault((objet, k, v), []).append(f)

    def par(self, objet: str, cle: str, valeur: str) -> list:
        return self.index.get((objet, cle, valeur), []) if valeur else []

    def par_id(self, objet: str, ident: str) -> dict:
        if HS.est_hubspot(ident):
            return self.fiches[objet].get(str(ident), {})
        return next(iter(self.par(objet, "ancien", str(ident or ""))), {})

    async def charger(self, c, ops: list):
        idents = {o["ident"] for o in ops if o.get("ident")}
        self.ajouter("companies", await HS.lire_lot(c, "companies", [i for i in idents if HS.est_hubspot(i)], HS.PROPS_SOCIETE))
        for prop, vals in ((PROP_ID_PD, {i for i in idents if not HS.est_hubspot(i)}),
                           ("siren", {o["societe"]["siren"].lstrip("0") for o in ops}), ("domain", {o["societe"]["domaine"] for o in ops})):
            self.ajouter("companies", await HS.chercher_valeurs(c, "companies", prop, vals, HS.PROPS_SOCIETE))
        cts = [o for o in ops if o["type"] == "hs_contact"]
        pids = {o["personne_id"] for o in cts if o["personne_id"]}
        self.ajouter("contacts", await HS.lire_lot(c, "contacts", [i for i in pids if HS.est_hubspot(i)], PROPS_CONTACT))
        for prop, vals in ((PROP_ID_PD, {i for i in pids if not HS.est_hubspot(i)}), ("email", {o["props"].get("email", "") for o in cts})):
            self.ajouter("contacts", await HS.chercher_valeurs(c, "contacts", prop, vals, PROPS_CONTACT))
        self.liens = await HS.associations(c, "contacts", "companies", list(self.fiches["contacts"]))


def _meme_nom_societe(nom: str, fiche: dict) -> bool:
    import v3
    n = HS.props(fiche).get("name", "")
    return nom_normalise(nom) == nom_normalise(n) or v3.meme_societe_crm(nom, n) or nom_colle(nom, n)


async def _trouver_societe(c, photo: Photo, op: dict) -> tuple:
    """(fiche, comment, conflit). Conflit = le SIREN est porté par une fiche d'un tout autre nom : à trancher par Marie."""
    s = op["societe"]
    if (f := photo.par_id("companies", op.get("ident", ""))):
        return f, "par son identifiant", ""
    for cle, quoi in (("siren", "SIREN"), ("domaine", "domaine")):
        fiches = photo.par("companies", cle, s[cle])
        bonnes = [f for f in fiches if _meme_nom_societe(s["nom"], f)]
        if bonnes:
            plus = f", {len(bonnes)} fiches" if len(bonnes) > 1 else ""
            return HS.meilleure(bonnes, s["domaine"]), f"par {quoi}{plus}", ""
        if fiches and cle == "siren":
            return {}, "", f"SIREN {s['siren']} déjà porté par « {HS.props(fiches[0]).get('name', '')} » ({fiches[0]['id']}) : à vérifier dans HubSpot"
    cible = nom_normalise(s["nom"])
    egales = [f for f in await HS.chercher_texte(c, "companies", s["nom"], HS.PROPS_SOCIETE) if nom_normalise(HS.props(f).get("name")) == cible]
    # même nom mais autre SIREN = homonyme, pas la même société
    egales = [f for f in egales if not (s["siren"] and HS.siren_de(HS.props(f)) and HS.siren_de(HS.props(f)) != s["siren"])]
    if egales:
        photo.ajouter("companies", egales)
        return HS.meilleure(egales, s["domaine"]), "par nom" + (f", {len(egales)} fiches" if len(egales) > 1 else ""), ""
    return {}, "", ""


async def _trouver_contact(c, photo: Photo, op: dict, sid: str) -> tuple:
    """(fiche, comment, conflit)."""
    from v3 import ressemblance
    if (f := photo.par_id("contacts", op["personne_id"])):
        return f, "par son identifiant", ""
    for f in photo.par("contacts", "email", op["props"].get("email", "")):
        nom = HS.contact_outil(f)["nom_complet"]
        if not nom or ressemblance(op["nom_complet"], nom) >= 0.8:
            return f, "par e-mail", ""
        return {}, "", f"e-mail {op['props']['email']} déjà porté par « {nom} » ({f['id']}) : à vérifier dans HubSpot"
    if not op["creer"]:
        return {}, "", "contact absent de HubSpot (ni par son identifiant ni par l'e-mail)"
    slug = lambda u: (re.search(r"linkedin\.com/in/([^/?#]+)", (u or "").lower()) or ["", ""])[1]
    for x in await HS.contacts_du_nom(c, op["nom_complet"], ressemblance, 0.92):
        li, voulu = slug(x["contact"]["linkedin"]), slug(op["props"].get("hs_linkedin_url"))
        if (li and li == voulu) or (not (li and voulu) and any(i == sid or nom_normalise(n) == nom_normalise(op["societe"]["nom"]) for i, n in x["societes"])):
            photo.ajouter("contacts", [x["fiche"]])
            photo.liens[str(x["fiche"]["id"])] = [i for i, _ in x["societes"]]
            return x["fiche"], "par nom", ""
    return {}, "", ""


async def etudier(c, ops: list, journaux: dict, avance=lambda n: None) -> tuple:
    """(opérations à faire, mises de côté, nombre déjà à jour dans HubSpot). Rien n'est écrit.
    Chaque opération reçoit : cible (Record ID ou "" = à créer), change (différences), avant (fiche lue), sid, comment."""
    photo = Photo()
    await photo.charger(c, ops)
    a_faire, conflits, a_jour, societes, creees, a_creer = [], [], 0, {}, set(), set()
    for n, op in enumerate(ops, 1):
        avance(n)
        page = op["page"]
        if page not in societes:                         # la société de la page, trouvée une seule fois
            societes[page] = await _trouver_societe(c, photo, op)
        fs, comment, conflit = societes[page]
        op["sid"] = str(fs.get("id") or "")
        if conflit:
            conflits.append(op | {"conflit": conflit})
            continue
        if op["type"] == "hs_soc" and not fs:
            s = op["societe"]                            # même société deux fois dans la mémoire : une seule création
            cles = {("siren", s["siren"])} if s["siren"] else {("nom", nom_normalise(s["nom"]), s["domaine"])}
            if cles & a_creer:
                societes[page] = ({}, "", "déjà à créer depuis une autre fiche de l'outil : elle sera reconnue au prochain aperçu")
                conflits.append(op | {"conflit": societes[page][2]})
                continue
            a_creer |= cles
        if op["type"] == "hs_soc":
            op.update(cible=op["sid"], comment=comment, avant=fs)
            op["change"] = differences(op["props"], fs) if fs else {"name": op["societe"]["nom"], **{k: v for k, v in op["props"].items() if v}}
            if not fs:
                creees.add(page)
        else:
            if not op["sid"] and page not in creees and op["mode"] != "garder":
                conflits.append(op | {"conflit": f"société « {op['societe']['nom']} » absente de HubSpot et pas encore validée"})
                continue
            f, comment, conflit = await _trouver_contact(c, photo, op, op["sid"])
            if conflit:
                conflits.append(op | {"conflit": conflit})
                continue
            liens = photo.liens.get(str(f.get("id") or ""), [])
            op.update(cible=str(f.get("id") or ""), comment=comment, avant=f)
            op["change"] = differences(op["props"], f) if f else dict(op["props"])
            op["rattacher"] = op["mode"] != "garder" and (not op["sid"] or op["sid"] not in liens)
            op["retirer"] = [i for i in liens if i != op["sid"]] if op["mode"] == "changer" else []
        if op["cible"] and not op["change"] and not op.get("rattacher") and not op.get("retirer"):
            a_jour += 1
            continue
        a_faire.append(op)
    return a_faire, conflits, a_jour


async def etudier_suppressions(c, ops: list, gardees: set) -> tuple:
    """(fiches encore dans HubSpot à supprimer, mises de côté). Retrouvées par leur identifiant seulement, jamais par le SIREN :
    pour un doublon écarté, le SIREN mènerait à la bonne fiche. Mises de côté : fiche validée par ailleurs dans l'outil,
    ou société avec une transaction."""
    photo, a_faire, cote = Photo(), [], []
    for objet, props in (("companies", HS.PROPS_SOCIETE), ("contacts", PROPS_CONTACT)):
        ids = {o["ident"] for o in ops if o["objet"] == objet}
        photo.ajouter(objet, await HS.lire_lot(c, objet, [i for i in ids if HS.est_hubspot(i)], props))
        photo.ajouter(objet, await HS.chercher_valeurs(c, objet, PROP_ID_PD, {i for i in ids if not HS.est_hubspot(i)}, props))
    for o in ops:
        f = photo.par_id(o["objet"], o["ident"])
        if not f:
            continue                                     # déjà supprimée, ou jamais migrée
        o = o | {"cible": str(f["id"])}
        n = int(HS.entier(HS.props(f).get("num_associated_deals")) or 0) if o["objet"] == "companies" else 0
        if o["cible"] in gardees:
            cote.append(o | {"conflit": "à supprimer, mais la même fiche HubSpot est validée ailleurs dans l'outil : non supprimée"})
        elif n:
            cote.append(o | {"conflit": f"à supprimer, mais {n} transaction(s) dans HubSpot : non supprimée"})
        else:
            a_faire.append(o)
    return a_faire, cote


def sorte(op: dict) -> str:
    """Type affiché : hs_soc et hs_contact se partagent entre mises à jour et créations."""
    return op["type"] + ("" if op["type"] not in ("hs_soc", "hs_contact") else "_maj" if op.get("cible") else "_creer")


def _avant_apres_fiche(op: dict) -> tuple:
    p, change = HS.props(op.get("avant")), op.get("change") or {}
    lib = lambda k: LIBELLES.get(k, k)
    clair = lambda k, v: HS.BASE_QUALI.get(v, v) if k == "base_quali" else v        # « YES » plutôt que « true »
    avant = {lib(k): clair(k, p.get(k, "")) or "(vide)" for k in change} if op.get("cible") else {}
    apres = {lib(k): clair(k, v) if v != "" else "(vidé)" for k, v in change.items()}
    if op.get("rattacher"):
        apres["Société associée"] = op["societe"]["nom"] + (" (en plus des autres)" if op.get("mode") == "ajouter" else "")
    if op.get("retirer"):
        apres["Sociétés retirées"] = str(len(op["retirer"]))
    contact, soc = op["type"] == "hs_contact" or op.get("objet") == "contacts", op.get("societe") or {}
    comment = f"trouvé{'' if contact else 'e'} {op.get('comment', 'par son identifiant')}" if op.get("cible") else "" if op.get("conflit") else "à créer"
    ligne = {"Contact": op.get("nom_complet") or op["libelle"] if contact else "", "Opération": TYPES_LIBELLES[op["type"]], "ID CRM": op.get("personne_id", ""),
             "Record ID contact": op.get("cible", "") if contact else "", "E-mail HubSpot actuel": p.get("email", "") if contact else "",
             "Nouvel e-mail": change.get("email", ""), "Ancienne société": "", "Nouvelle société": soc.get("nom", ""),
             "Société HubSpot": "" if contact else p.get("name", ""), "Trouvée / à créer": comment, "Record ID société": op.get("sid", ""),
             "Domaine": soc.get("domaine", ""), "Changements": " ; ".join(f"{k} : {avant.get(k, '')} → {v}" if avant else f"{k} : {v}" for k, v in apres.items()),
             "Remarque": op.get("conflit") or " ; ".join(op.get("notes") or [])}
    return avant, apres, list(op.get("notes") or []), ligne


async def _executer_societe(c, op: dict, journal: dict) -> str:
    if op["cible"]:
        if op["change"]:
            await _req(c, "PATCH", f"/crm/v3/objects/companies/{op['cible']}", json={"properties": op["change"]})
        journal["org"] = op["cible"]
        return f"société {op['cible']} mise à jour ({', '.join(LIBELLES.get(k, k) for k in op['change'])})"
    d = await _req(c, "POST", "/crm/v3/objects/companies", json={"properties": op["change"]})
    journal["org"], op["cree"] = str(d["id"]), True
    return f"société créée : {d['id']}"


async def _executer_contact(c, op: dict, journal: dict) -> str:
    sid = op.get("sid") or journal.get("org", "")
    if op["rattacher"] and not sid:
        raise RuntimeError("sa société n'a pas pu être créée dans HubSpot")
    change, note, cid = dict(op["change"]), "", op["cible"]
    if cid:
        email = change.pop("email", "")
        if change or email:
            note = await _ecrire_contact(c, op["avant"], change, email)
        fait = f"contact {cid} mis à jour"
    else:
        try:
            cid = str((await _req(c, "POST", "/crm/v3/objects/contacts", json={"properties": change}))["id"])
        except RuntimeError as e:                        # e-mail connu en secondaire d'une fiche : HubSpot refuse et donne son ID
            m = re.search(r"Existing ID: (\d+)", str(e))
            raise RuntimeError(f"e-mail déjà porté par la fiche {m[1]} : à vérifier dans HubSpot" if m else str(e))
        op["cree"], fait = True, f"contact créé : {cid}"
    if op["cle"].startswith("p:"):
        journal.setdefault("personnes", {})[op["cle"][2:]] = cid
    if op["rattacher"]:
        await _req(c, "PUT", f"/crm/v4/objects/contacts/{cid}/associations/default/companies/{sid}")
        fait += f", rattaché à {op['societe']['nom']}"
    for i in op["retirer"]:                              # après le rattachement : jamais de contact sans société si l'envoi est coupé
        await _req(c, "DELETE", f"/crm/v4/objects/contacts/{cid}/associations/companies/{i}", ok_404=True)
    return fait + note


async def _executer_suppression(c, op: dict, journal: dict) -> str:
    if op["objet"] == "companies":                       # relu juste avant : une transaction a pu être créée depuis l'aperçu
        f = await _req(c, "GET", f"/crm/v3/objects/companies/{op['cible']}", ok_404=True, params={"properties": "num_associated_deals"})
        if int(HS.entier(HS.props(f).get("num_associated_deals")) or 0):
            raise RuntimeError("une transaction existe maintenant dans HubSpot : non supprimée")
    await _req(c, "DELETE", f"/crm/v3/objects/{op['objet']}/{op['cible']}", ok_404=True)
    return f"fiche {op['cible']} supprimée (corbeille HubSpot)"


FICHES = {"hs_soc": _executer_societe, "hs_contact": _executer_contact, "hs_supprimer": _executer_suppression}


# ───────────────────────── aperçu, envoi ─────────────────────────
async def _avant_apres(c, op: dict, detail: bool, cache: dict) -> tuple:
    """(aujourd'hui dans HubSpot, après l'envoi, remarques, ligne du CSV). Rien n'est écrit.
    detail=False : seulement ce qu'il faut pour le CSV (pas les sociétés associées aujourd'hui)."""
    ligne = {"Contact": op["libelle"].split(" → ")[0].split(" · ")[0], "Opération": TYPES_LIBELLES[op["type"]],
             "ID CRM": op["personne_id"], "Record ID contact": "", "E-mail HubSpot actuel": "", "Nouvel e-mail": op.get("nouvel_email", ""),
             "Ancienne société": op.get("ancienne_societe", ""), "Nouvelle société": op.get("org_nom", ""),
             "Société HubSpot": "", "Trouvée / à créer": "", "Record ID société": "", "Domaine": "", "Changements": "", "Remarque": ""}
    try:
        contact = await trouver_contact(c, op)
        if not contact:
            ligne["Remarque"] = "contact absent de HubSpot : sera en erreur"
            return {}, {}, [ligne["Remarque"]], ligne
        p = contact.get("properties") or {}
        ligne.update({"Record ID contact": contact["id"], "E-mail HubSpot actuel": p.get("email") or ""})
        avant = {}
        if detail:
            soc = await _noms_societes(c, await _societes_du_contact(c, str(contact["id"])))
            avant = {"Fiche HubSpot": contact["id"], "E-mail": p.get("email") or "", "Poste": p.get("jobtitle") or "",
                     "Sociétés associées": ", ".join(soc) or "(aucune)"}
        if op["type"] == "hs_detacher":
            ligne["Trouvée / à créer"] = "sans objet (retiré de ses sociétés)"
            return avant, {"Sociétés associées": "(aucune)"}, [], ligne
        cle = (op.get("org_domaine"), domaine_email(op.get("nouvel_email")), domaine_email(op.get("ancien_email")),
               op["org_nom"], op.get("ancienne_societe"), op.get("org_hs_id"))
        if cle not in cache:
            cache[cle] = await societe_du_parti(c, op, creer=False)
        sid, comment, nom_hs, dom = cache[cle]
        ligne.update({"Société HubSpot": nom_hs, "Trouvée / à créer": comment, "Record ID société": sid, "Domaine": dom})
        if op.get("ancienne_societe") and nom_colle(op["org_nom"], op["ancienne_societe"]):
            ligne["Remarque"] = "nouvelle société proche de l'ancienne : vraiment parti ?"
        lib = f"{nom_hs} ({comment}, {sid})" if sid else f"{op['org_nom']} (à créer)"
        apres = {"E-mail": op.get("nouvel_email") or p.get("email") or "", "Poste": op.get("poste") or p.get("jobtitle") or "",
                 "Sociétés associées": lib}
        return avant, apres, [], ligne
    except RuntimeError as e:
        ligne["Remarque"] = f"erreur de lecture : {e}"
        return {"_erreur": str(e)}, {}, [], ligne


TYPES_LIBELLES = {"hs_supprimer": "suppression", "hs_soc": "société", "hs_contact": "contact", "hs_detacher": "retiré de sa société", "hs_parti": "rattaché à sa nouvelle société"}


async def _journaliser(page: str, journal: dict):
    if not await VALID.assurer_colonne(COLONNE):
        raise RuntimeError(f"Notion refuse de créer la colonne « {COLONNE} »")
    maj = await VALID._maj(page, {COLONNE: MEM._txts(json.dumps(journal, ensure_ascii=False))})
    if isinstance(maj, JSONResponse):
        raise RuntimeError("Notion a refusé le journal d'envoi")


async def _envoyer(ops: list, journaux: dict):
    ETAT.update(actif=True, fait=0, total=len(ops), erreurs=[], journal=[], fin="", phase="envoi dans HubSpot")
    sales = set()
    try:
        async with httpx.AsyncClient(timeout=30) as c:
            for op in ops:
                j = journaux.setdefault(op["page"], {})
                try:
                    ETAT["journal"].append(f"{op['libelle']} : {await executer(op, c, j)}")
                    j.setdefault("sig", {})[op["cle"]] = op["sig"]
                    j["le"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
                    sales.add(op["page"])
                    if op.get("cree"):                   # identifiant créé : noté tout de suite, même si l'envoi est coupé
                        await _journaliser(op["page"], j)
                        sales.discard(op["page"])
                except LI.FournisseurEnPanne:                # jeton refusé : inutile d'essayer les suivantes
                    raise
                except Exception as e:
                    ETAT["erreurs"].append(f"{op['libelle']} : {e}")
                ETAT["fait"] += 1
        ETAT["phase"] = "journal Notion"
        for page in sales:
            await _journaliser(page, journaux[page])
        ETAT["phase"] = "terminé"
    except Exception as e:
        ETAT.update(phase="erreur", erreurs=ETAT["erreurs"] + [f"arrêt : {e}"])
    finally:
        ETAT.update(actif=False, fin=datetime.now(timezone.utc).isoformat(timespec="seconds"), apercu=None)


def _melanger(fiches: list, partis: list) -> list:
    """Les ESSAI premières opérations montrent de tout : 40 fiches (société puis ses contacts) et 10 partis."""
    n = ESSAI - min(10, len(partis))
    return fiches[:n] + partis[:ESSAI - min(n, len(fiches))] + fiches[n:] + partis[ESSAI - min(n, len(fiches)):]


async def _faire_apercu():
    ETAT.update(actif=True, phase="aperçu : lecture de la mémoire Notion", erreurs=[], journal=[], fait=0, total=0, fin="", apercu=None)
    try:
        import v3_export as EX
        socs = await EX._donnees()
        journaux = {s["page"]: VALID._json(s.get("hubspot_envoye"), {}) for s in socs}
        t = EX._tables(socs)
        partis, deja = operations(t, journaux)
        brutes, suppr, deja_f, attente = operations_fiches(t, journaux, EX.anciens_envois(socs))
        async with httpx.AsyncClient(timeout=30) as c:
            ETAT.update(phase="aperçu : lecture des fiches HubSpot", total=len(brutes) + len(partis))
            fiches, conflits, a_jour = await etudier(c, brutes, journaux, lambda n: ETAT.update(fait=n))
            validees = {str((journaux.get(l["_page"]) or {}).get("org") or l.get("ID CRM") or "") for l in t["soc"]}
            gardees = validees | {o.get(k) for o in brutes for k in ("sid", "cible")}
            suppr, cote = await etudier_suppressions(c, suppr, gardees - {"", None})
            conflits += cote
            ops = _melanger(fiches, partis)
            detail, lignes, cache = [], [], {}
            for i, op in enumerate(ops):                  # tous (CSV), le détail pour les ESSAI premières
                if op["type"] in ("hs_soc", "hs_contact"):
                    avant, apres, notes, ligne = _avant_apres_fiche(op)
                else:
                    avant, apres, notes, ligne = await _avant_apres(c, op, i < ESSAI, cache)
                    ETAT["fait"] += 1
                lignes.append(ligne)
                if i < ESSAI:
                    detail.append({"libelle": op["libelle"], "type": sorte(op), "avant": avant, "apres": apres, "notes": notes})
        par_type = {}
        for o in ops:
            par_type[sorte(o)] = par_type.get(sorte(o), 0) + 1
        bilan = {}
        for l in lignes:
            if l["Opération"] == TYPES_LIBELLES["hs_parti"]:
                k = "à créer" if l["Trouvée / à créer"] == "à créer" else ("trouvée" if l["Record ID société"] else "illisible")
                bilan[k] = bilan.get(k, 0) + 1
        absents = sum(1 for o, l in zip(ops, lignes) if o["type"] in ("hs_detacher", "hs_parti") and not l["Record ID contact"])
        lignes += [_avant_apres_fiche(o)[3] for o in conflits]
        vue = {"operations": len(ops), "par_type": par_type, "deja_envoyees": deja + deja_f, "a_jour": a_jour, "attente": attente,
               "essai": ESSAI, "detail": detail, "societes": bilan, "absents": absents,
               "conflits": [{"libelle": o["libelle"], "remarque": o["conflit"]} for o in conflits],
               "suppressions": [{"libelle": o["libelle"]} for o in suppr]}
        ETAT.update(apercu={"ops": ops, "suppr": suppr, "journaux": journaux, "vue": vue, "lignes": lignes}, apercu_le=time.time(),
                    phase="aperçu prêt")
    except Exception as e:
        ETAT.update(phase="erreur", erreurs=[f"aperçu impossible : {type(e).__name__} : {e}"])
    finally:
        ETAT["actif"] = False


@router.post("/v3/validation/api/hubspot/apercu")
async def apercu(req: Request):
    if (x := VALID._refus(req, "admin")):
        return x
    if not HS.actif():
        return JSONResponse({"erreur": "jeton HubSpot absent du serveur (variable Render HUBSPOT_TOKEN)"}, 500)
    if ETAT["actif"]:
        return JSONResponse({"erreur": "un aperçu ou un envoi est en cours"}, 409)
    asyncio.create_task(_faire_apercu())
    return {"lance": True}


@router.post("/v3/validation/api/hubspot/envoyer")
async def envoyer(req: Request):
    """{"lot": "essai"} (les ESSAI premières de l'aperçu), {"lot": "tout"} ou {"lot": "suppressions", "confirmer": true}
    (corbeille HubSpot). Aperçu de moins d'une heure exigé : on envoie ce qui a été montré."""
    if (x := VALID._refus(req, "admin")):
        return x
    if ETAT["actif"]:
        return JSONResponse({"erreur": "un envoi est déjà en cours"}, 409)
    p = ETAT.get("apercu")
    if not p or time.time() - ETAT["apercu_le"] > 3600:
        return JSONResponse({"erreur": "refaites l'aperçu avant d'envoyer"}, 409)
    b = await req.json()
    lot = b.get("lot")
    if lot == "essai":
        ops = p["ops"][:ESSAI]
        ETAT["essai_fait"] = True
    elif lot == "tout":
        if not ETAT["essai_fait"]:
            return JSONResponse({"erreur": f"envoyez d'abord les {ESSAI} premières opérations et vérifiez-les dans HubSpot"}, 409)
        ops = p["ops"]
    elif lot == "suppressions":
        if b.get("confirmer") is not True:
            return JSONResponse({"erreur": "confirmation manquante"}, 400)
        ops = p.get("suppr") or []
    else:
        return JSONResponse({"erreur": "lot inconnu"}, 400)
    if not ops:
        return JSONResponse({"erreur": "rien à envoyer"}, 400)
    asyncio.create_task(_envoyer(ops, p["journaux"]))
    return {"lance": True, "operations": len(ops)}


@router.get("/v3/validation/api/hubspot/etat")
async def etat(req: Request):
    if (x := VALID._refus(req, "admin")):
        return x
    frais = ETAT.get("apercu") and time.time() - ETAT["apercu_le"] < 3600
    return {k: ETAT[k] for k in ("actif", "phase", "fait", "total", "erreurs", "fin")} | {
        "journal": ETAT["journal"][-40:], "essai_fait": ETAT["essai_fait"], "apercu": ETAT["apercu"]["vue"] if frais else None}


@router.get("/v3/validation/api/hubspot/apercu.csv")
async def apercu_csv(req: Request):
    """L'aperçu complet (toutes les opérations et celles mises de côté, pas seulement les 50 premiers), pour vérification avant l'envoi."""
    if (x := VALID._refus(req, "admin")):
        return x
    p = ETAT.get("apercu")
    if not p or time.time() - ETAT["apercu_le"] > 3600:
        return JSONResponse({"erreur": "préparez d'abord l'aperçu"}, 409)
    import csv, io
    from fastapi.responses import Response
    f = io.StringIO()
    lignes = p["lignes"]
    w = csv.DictWriter(f, fieldnames=list(lignes[0]) if lignes else ["Contact"], delimiter=";")
    w.writeheader()
    w.writerows(lignes)
    nom = f"apercu-envoi-hubspot-{datetime.now().strftime('%Y-%m-%d-%Hh%M')}.csv"
    return Response("\ufeff" + f.getvalue(), media_type="text/csv; charset=utf-8",
                    headers={"Content-Disposition": f'attachment; filename="{nom}"'})
