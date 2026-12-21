"""Enrichisseur v3 — envoi direct des contacts « partis » dans HubSpot (18/12/2026, décisions de Marie).

Les partis ne vont plus dans Pipedrive : ils sont écrits dans HubSpot seulement, y compris tous ceux déjà traités
(reprise de l'historique : rien n'a encore été envoyé à HubSpot, donc tout part au premier envoi).
Deux sortes d'opérations :
  · hs_detacher : contact marqué « parti » sur l'écran de validation → ses associations aux sociétés sont retirées ;
  · hs_parti    : parti retrouvé et validé → nouvelle société (trouvée par domaine, puis par nom, sinon créée),
                  poste, profil LinkedIn, nouvel e-mail en principal (l'ancien gardé en e-mail secondaire),
                  anciennes associations retirées, nouvelle société en association principale.
Le contact HubSpot est retrouvé par la propriété « ID pipedrive LOC ( A garder) » (identifiant Pipedrive de la
migration, même compte Pipedrive que l'outil), à défaut par son ancien e-mail. Il n'est jamais créé.

Même déroulé que l'envoi Pipedrive : aperçu, 50 premières, puis le reste. Signatures par opération dans la colonne
Notion « HubSpot envoyé » : rien n'est renvoyé à l'identique.
Jeton : variable Render HUBSPOT_TOKEN (app privée, droits lecture/écriture contacts et sociétés).
"""
import asyncio, json, os, re, time
from datetime import datetime, timezone

import httpx
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

import v3_memoire as MEM
import v3_validation as VALID
from v3_envoi_pipedrive import _sig

router = APIRouter()
API = "https://api.hubapi.com"
ESSAI = 50
COLONNE = "HubSpot envoyé"
PAUSE = 0.15                      # app privée HubSpot : 100 appels / 10 s
PROP_ID_PD = "id_pipedrive_loc__a_garder"
ETAT = {"essai_fait": False, "actif": False, "phase": "", "fait": 0, "total": 0, "erreurs": [], "journal": [], "fin": "", "apercu": None, "apercu_le": 0.0}
TYPES = ("hs_detacher", "hs_parti")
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


def _jeton() -> str:
    import v3
    return v3.HUBSPOT_TOKEN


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
    retrouves = {str(l.get("ID personne Pipedrive") or "") for l in t["partis"] if l.get("Nouvelle société")}
    for l in t["crm"]:
        pid = str(l.get("ID personne Pipedrive") or "")
        if l.get("Décision") == "marquer parti" and pid and pid not in retrouves and pid not in exclus:   # retrouvé : plus bas
            ajouter(l["_page"], f"c:{pid}", "hs_detacher", f"{l['_nom_complet']} · parti de {l['Société']}",
                    personne_id=pid, emails=[e for e in [l.get("Email")] if e], ancienne_societe=l.get("Société", ""))
    for l in t["partis"]:
        pid = str(l.get("ID personne Pipedrive") or "")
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
    await asyncio.sleep(PAUSE)
    h = {"Authorization": f"Bearer {_jeton()}"}
    r = await c.request(methode, f"{API}{chemin}", headers=h, **kw)
    if r.status_code == 429:
        await asyncio.sleep(10)
        r = await c.request(methode, f"{API}{chemin}", headers=h, **kw)
    if ok_404 and r.status_code == 404:
        return {}
    if r.status_code >= 300:
        try:
            msg = r.json().get("message") or r.text
        except ValueError:
            msg = r.text
        raise RuntimeError(f"HubSpot {r.status_code} : {str(msg)[:200]}")
    return r.json() if r.content and r.headers.get("content-type", "").startswith("application/json") else {}


async def _chercher(c, objet: str, filtres: list, proprietes: list) -> list:
    d = await _req(c, "POST", f"/crm/v3/objects/{objet}/search",
                   json={"filterGroups": [{"filters": filtres}], "properties": proprietes, "limit": 10})
    return d.get("results") or []


PROPS_CONTACT = ["firstname", "lastname", "email", "jobtitle", "company", "hs_linkedin_url", PROP_ID_PD]


async def trouver_contact(c, op: dict) -> dict:
    """Le contact HubSpot de la personne Pipedrive ; {} s'il n'y est pas."""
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


def nom_normalise(n: str) -> str:
    """Nom comparé strictement (21/12, Marie) : sans casse, accents, ponctuation (& | . -) ni espaces.
    « Zadig&Voltaire » = « Zadig & Voltaire », mais ACOR ≠ ALCOR et ODI ≠ CDI : aucun rapprochement approximatif."""
    import unicodedata
    n = unicodedata.normalize("NFKD", (n or "").lower()).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]", "", n)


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


async def executer(op: dict, c: httpx.AsyncClient) -> str:
    contact = await trouver_contact(c, op)
    if not contact:
        raise RuntimeError("contact absent de HubSpot (ni par l'ID Pipedrive LOC ni par l'e-mail)")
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
    actuel = ((contact.get("properties") or {}).get("email") or "").lower()
    nouvel = (op.get("nouvel_email") or "").strip()
    note = ""
    if nouvel and nouvel.lower() != actuel:
        try:
            await _req(c, "PATCH", f"/crm/v3/objects/contacts/{cid}", json={"properties": {**props, "email": nouvel}})
            props = {}
            if actuel:                                  # ancien e-mail gardé derrière, comme dans Pipedrive (non bloquant)
                try:
                    await _req(c, "PUT", f"/contacts/v1/secondary-email/{cid}/email/{actuel}")
                except RuntimeError:
                    note = ", ancien e-mail non gardé en secondaire"
        except RuntimeError as e:
            if "409" not in str(e):
                raise
            note = f", nouvel e-mail {nouvel} déjà porté par une autre fiche HubSpot : non écrit"
    if props:
        await _req(c, "PATCH", f"/crm/v3/objects/contacts/{cid}", json={"properties": props})
    for s in anciennes:
        if s != sid:
            await _req(c, "DELETE", f"/crm/v4/objects/contacts/{cid}/associations/companies/{s}", ok_404=True)
    await _req(c, "PUT", f"/crm/v4/objects/contacts/{cid}/associations/default/companies/{sid}")
    return f"contact {cid} rattaché à {op['org_nom']} ({sid}, {comment}){note}"


# ───────────────────────── aperçu, envoi ─────────────────────────
async def _avant_apres(c, op: dict, detail: bool, cache: dict) -> tuple:
    """(aujourd'hui dans HubSpot, après l'envoi, remarques, ligne du CSV). Rien n'est écrit.
    detail=False : seulement ce qu'il faut pour le CSV (pas les sociétés associées aujourd'hui)."""
    ligne = {"Contact": op["libelle"].split(" → ")[0].split(" · ")[0], "Opération": TYPES_LIBELLES[op["type"]],
             "ID Pipedrive": op["personne_id"], "Record ID contact": "", "E-mail HubSpot actuel": "", "Nouvel e-mail": op.get("nouvel_email", ""),
             "Ancienne société": op.get("ancienne_societe", ""), "Nouvelle société": op.get("org_nom", ""),
             "Société HubSpot": "", "Trouvée / à créer": "", "Record ID société": "", "Domaine": "", "Remarque": ""}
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


TYPES_LIBELLES = {"hs_detacher": "retiré de sa société", "hs_parti": "rattaché à sa nouvelle société"}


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
                    ETAT["journal"].append(f"{op['libelle']} : {await executer(op, c)}")
                    j.setdefault("sig", {})[op["cle"]] = op["sig"]
                    j["le"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
                    sales.add(op["page"])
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


async def _faire_apercu():
    ETAT.update(actif=True, phase="aperçu : lecture de la mémoire Notion", erreurs=[], journal=[], fait=0, total=0, apercu=None)
    try:
        import v3_export as EX
        socs = await EX._donnees()
        journaux = {s["page"]: VALID._json(s.get("hubspot_envoye"), {}) for s in socs}
        ops, deja = operations(EX._tables(socs), journaux)
        ETAT.update(phase="aperçu : lecture des fiches HubSpot", total=len(ops))
        detail, lignes, cache = [], [], {}
        async with httpx.AsyncClient(timeout=30) as c:
            for i, op in enumerate(ops):                  # tous les contacts (CSV), le détail pour les ESSAI premiers
                avant, apres, notes, ligne = await _avant_apres(c, op, i < ESSAI, cache)
                lignes.append(ligne)
                if i < ESSAI:
                    detail.append({"libelle": op["libelle"], "type": op["type"], "avant": avant, "apres": apres, "notes": notes})
                ETAT["fait"] = i + 1
        par_type = {}
        for o in ops:
            par_type[o["type"]] = par_type.get(o["type"], 0) + 1
        bilan = {}
        for l in lignes:
            if l["Opération"] == TYPES_LIBELLES["hs_parti"]:
                k = "à créer" if l["Trouvée / à créer"] == "à créer" else ("trouvée" if l["Record ID société"] else "illisible")
                bilan[k] = bilan.get(k, 0) + 1
        absents = sum(1 for l in lignes if not l["Record ID contact"])
        vue = {"operations": len(ops), "par_type": par_type, "deja_envoyees": deja, "essai": ESSAI, "detail": detail,
               "societes": bilan, "absents": absents}
        ETAT.update(apercu={"ops": ops, "journaux": journaux, "vue": vue, "lignes": lignes}, apercu_le=time.time(), phase="aperçu prêt")
    except Exception as e:
        ETAT.update(phase="erreur", erreurs=[f"aperçu impossible : {type(e).__name__} : {e}"])
    finally:
        ETAT["actif"] = False


@router.post("/v3/validation/api/hubspot/apercu")
async def apercu(req: Request):
    if (x := VALID._refus(req, "admin")):
        return x
    if not _jeton():
        return JSONResponse({"erreur": "jeton HubSpot absent du serveur (variable Render HUBSPOT_TOKEN)"}, 500)
    if ETAT["actif"]:
        return JSONResponse({"erreur": "un aperçu ou un envoi est en cours"}, 409)
    asyncio.create_task(_faire_apercu())
    return {"lance": True}


@router.post("/v3/validation/api/hubspot/envoyer")
async def envoyer(req: Request):
    """{"lot": "essai"} (les ESSAI premières de l'aperçu) ou {"lot": "tout"}. Aperçu de moins d'une heure exigé."""
    if (x := VALID._refus(req, "admin")):
        return x
    if ETAT["actif"]:
        return JSONResponse({"erreur": "un envoi est déjà en cours"}, 409)
    p = ETAT.get("apercu")
    if not p or time.time() - ETAT["apercu_le"] > 3600:
        return JSONResponse({"erreur": "refaites l'aperçu avant d'envoyer"}, 409)
    lot = (await req.json()).get("lot")
    if lot == "essai":
        ops = p["ops"][:ESSAI]
        ETAT["essai_fait"] = True
    elif lot == "tout":
        if not ETAT["essai_fait"]:
            return JSONResponse({"erreur": f"envoyez d'abord les {ESSAI} premiers et vérifiez-les dans HubSpot"}, 409)
        ops = p["ops"]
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
    """L'aperçu complet (tous les contacts, pas seulement les 50 premiers), pour vérification avant l'envoi."""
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
    nom = f"apercu-partis-hubspot-{datetime.now().strftime('%Y-%m-%d-%Hh%M')}.csv"
    return Response("\ufeff" + f.getvalue(), media_type="text/csv; charset=utf-8",
                    headers={"Content-Disposition": f'attachment; filename="{nom}"'})
