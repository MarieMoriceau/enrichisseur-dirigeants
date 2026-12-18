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
import asyncio, json, re, time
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

    retrouves = {str(l.get("ID personne Pipedrive") or "") for l in t["partis"] if l.get("Nouvelle société")}
    for l in t["crm"]:
        pid = str(l.get("ID personne Pipedrive") or "")
        if l.get("Décision") == "marquer parti" and pid and pid not in retrouves:     # retrouvé : rattaché plus bas
            ajouter(l["_page"], f"c:{pid}", "hs_detacher", f"{l['_nom_complet']} · parti de {l['Société']}",
                    personne_id=pid, emails=[e for e in [l.get("Email")] if e], ancienne_societe=l.get("Société", ""))
    for l in t["partis"]:
        pid = str(l.get("ID personne Pipedrive") or "")
        if not (pid and l.get("Nouvelle société")):
            continue
        ancien = l.get("Email actuel (clé HubSpot)") or ""
        ajouter(l["_page"], f"d:{pid}", "hs_parti", f"{l['_nom_complet']} → {l['Nouvelle société']}", personne_id=pid,
                emails=[e for e in [ancien, l.get("Nouvel e-mail")] if e], ancien_email=ancien,
                nouvel_email=l.get("Nouvel e-mail") or "", poste=l.get("Job Title") or "", linkedin=l.get("LinkedIn URL") or "",
                ancienne_societe=l.get("Ancienne société", ""), org_nom=l["Nouvelle société"],
                org_domaine=_domaine(l.get("Company Domain Name", "")), org_linkedin=l.get("_linkedin_societe", ""),
                org_adresse=l.get("_adresse", ""))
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


async def societe_du_parti(c, op: dict, creer: bool = True) -> tuple:
    """(id, comment trouvée) : par domaine, puis par nom ; créée sinon (si creer)."""
    import v3
    if op.get("org_domaine"):
        r = await _chercher(c, "companies", [{"propertyName": "domain", "operator": "EQ", "value": op["org_domaine"]}], ["name", "domain"])
        if r:
            return str(r[0]["id"]), f"trouvée par domaine : {(r[0].get('properties') or {}).get('name')}"
    d = await _req(c, "POST", "/crm/v3/objects/companies/search",
                   json={"query": op["org_nom"], "properties": ["name", "domain"], "limit": 10})
    for x in d.get("results") or []:
        nom = (x.get("properties") or {}).get("name") or ""
        if v3.meme_societe_crm(op["org_nom"], nom):
            return str(x["id"]), f"trouvée par nom : {nom}"
    if not creer:
        return "", "à créer"
    from v3 import decouper_adresse
    rue, cp, ville = decouper_adresse(op.get("org_adresse") or "")
    props = {k: v for k, v in {"name": op["org_nom"], "domain": op.get("org_domaine"), "linkedin_company_page": op.get("org_linkedin"),
                               "address": rue, "zip": cp, "city": ville}.items() if v}
    cree = await _req(c, "POST", "/crm/v3/objects/companies", json={"properties": props})
    return str(cree["id"]), "créée"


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
    sid, comment = await societe_du_parti(c, op)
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
async def _avant_apres(c, op: dict) -> tuple:
    """(aujourd'hui dans HubSpot, après l'envoi, remarques) pour le tableau de l'aperçu. Rien n'est écrit."""
    try:
        contact = await trouver_contact(c, op)
        if not contact:
            return {}, {}, ["contact absent de HubSpot : sera en erreur"]
        p = contact.get("properties") or {}
        soc = await _noms_societes(c, await _societes_du_contact(c, str(contact["id"])))
        avant = {"Fiche HubSpot": contact["id"], "E-mail": p.get("email") or "", "Poste": p.get("jobtitle") or "",
                 "Sociétés associées": ", ".join(soc) or "(aucune)"}
        if op["type"] == "hs_detacher":
            return avant, {"Sociétés associées": "(aucune)"}, []
        sid, comment = await societe_du_parti(c, op, creer=False)
        apres = {"E-mail": op.get("nouvel_email") or p.get("email") or "", "Poste": op.get("poste") or p.get("jobtitle") or "",
                 "Sociétés associées": f"{op['org_nom']} ({comment})"}
        return avant, apres, []
    except RuntimeError as e:
        return {"_erreur": str(e)}, {}, []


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
        ETAT["phase"] = "aperçu : lecture des fiches HubSpot"
        detail = []
        async with httpx.AsyncClient(timeout=30) as c:
            for op in ops[:ESSAI]:
                avant, apres, notes = await _avant_apres(c, op)
                detail.append({"libelle": op["libelle"], "type": op["type"], "avant": avant, "apres": apres, "notes": notes})
        par_type = {}
        for o in ops:
            par_type[o["type"]] = par_type.get(o["type"], 0) + 1
        vue = {"operations": len(ops), "par_type": par_type, "deja_envoyees": deja, "essai": ESSAI, "detail": detail}
        ETAT.update(apercu={"ops": ops, "journaux": journaux, "vue": vue}, apercu_le=time.time(), phase="aperçu prêt")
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
