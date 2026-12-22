"""Enrichisseur v3 — doublons de la société dans HubSpot (22/12/2026 ; dans l'ancien CRM depuis le 01/12).

Sur la fiche d'une société de l'écran de validation : les sociétés HubSpot qui portent le même nom qu'elle (nom
identique ou presque, règle `meme_societe_crm`), avec pour chacune l'adresse, le site, la page LinkedIn et les
dirigeants associés. On choisit la fiche à garder et on fusionne les autres dedans, ou on note que ce ne sont pas
des doublons.

Fusion = POST /crm/v3/objects/companies/merge {"primaryObjectId": gardée, "objectIdToMerge": autre}. Contacts,
transactions, notes et activités passent sur la fiche gardée ; en cas de conflit, sa valeur l'emporte. Irréversible :
confirmation explicite exigée. HubSpot peut donner un nouvel identifiant à la fiche fusionnée : on prend celui de la
réponse. Décisions dans la colonne Notion « Doublons HubSpot » ; celles de l'ancien CRM (« Doublons Pipedrive ») sont
encore lues, jamais réécrites.
"""
import json
from datetime import datetime, timezone

import httpx
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

import v3_hubspot as HS
import v3_memoire as MEM
import v3_validation as VALID

router = APIRouter()
MAX_FICHES = 8
COLONNE = "Doublons HubSpot"


async def _fiche(c: httpx.AsyncClient, f: dict) -> dict:
    p = HS.props(f)
    contacts = sorted(await HS.contacts_societe(c, str(f["id"])), key=lambda x: (not x["role"] or x["role"].startswith("8"), x["role"]))
    # sans dirigeant reconnu, on montre quand même les contacts avec leur poste (Ngo Jung & Partners, 01/12)
    dirigeants = [x for x in contacts if x["role"] and not x["role"].startswith("8")] or contacts
    sites = list(dict.fromkeys(p[k] for k in ("domain", "website", "site_web") if p.get(k)))
    return {"id": str(f["id"]), "ancien_id": HS.ancien_id(p), "nom": p.get("name", ""), "adresse": HS.adresse_de(p),
            "sites": sites[:1] + [s for s in sites[1:] if sites[0] not in s], "linkedin": [x for x in [HS.linkedin_de(p)] if x],
            "siren": HS.siren_de(p), "dirigeants": [{"nom": x["nom_complet"], "fonction": x["fonction"]} for x in dirigeants[:6]],
            "autres_personnes": max(0, len(contacts) - len(dirigeants[:6])), "affaires": int(HS.entier(p.get("num_associated_deals")) or 0),
            "creee_le": p.get("createdate", "")[:10]}


async def _societe_connue(c, info: dict, data: dict) -> dict:
    """Fiche HubSpot de la société, même si la mémoire porte encore l'identifiant de l'ancien CRM."""
    ident = id_garde(info, str((data or {}).get("id") or ""))
    return await HS.resoudre_societe(c, ident, info.get("siren", ""), info.get("domaine", ""), info["nom"])


async def candidats(nom: str, connue: dict) -> list:
    """Sociétés HubSpot du même nom (dont la fiche connue de la société, en premier)."""
    async with httpx.AsyncClient(timeout=20) as c:
        brutes = [connue] if connue else []
        brutes += [f for f in await HS.societes_du_nom(c, nom) if not connue or str(f["id"]) != str(connue["id"])]
        fiches = []
        for f in brutes[:MAX_FICHES]:
            fiches.append(await _fiche(c, f) | {"connue": bool(connue) and str(f["id"]) == str(connue["id"])})
    return fiches


def decisions_de(info: dict) -> list:
    return VALID._json(info.get("doublons_ancien"), []) + VALID._json(info.get("doublons_hs"), [])


def id_garde(s: dict, ident: str) -> str:
    """Identifiant à utiliser pour la société : la fiche gardée si l'une de ses fiches a été fusionnée."""
    for x in decisions_de(s):                            # dans l'ordre : une fiche gardée a pu être fusionnée à son tour
        if x.get("action") == "fusionné" and (not ident or str(ident) in [str(i) for i in x.get("fusionnes", []) + x.get("alias", [])]):
            ident = x.get("garde", "") or ident
    return ident


@router.get("/v3/validation/api/doublons/{page_id}")
async def lire(page_id: str, req: Request):
    if (x := await VALID.refus_societe(req, page_id)):     # négos : leurs sociétés (03/12)
        return x
    if not VALID.RE_PAGE.fullmatch(page_id):
        return JSONResponse({"erreur": "identifiant invalide"}, 400)
    if not HS.actif():
        return JSONResponse({"erreur": "jeton HubSpot absent du serveur (variable Render HUBSPOT_TOKEN)"}, 500)
    info = await VALID._une(page_id)
    if not info:
        return JSONResponse({"erreur": "société introuvable"}, 404)
    data = await MEM.lire(page_id)
    try:
        async with httpx.AsyncClient(timeout=20) as c:
            connue = await _societe_connue(c, info, data)
        fiches = await candidats(info["nom"], connue)
    except Exception as e:
        return JSONResponse({"erreur": f"lecture HubSpot impossible : {e}"}, 502)
    notes = {str(i) for x in decisions_de(info) if x.get("action") == "pas un doublon" for i in x.get("ids", [])}
    return {"fiches": fiches, "id_connu": str(connue.get("id") or ""), "decisions": decisions_de(info),
            "pas_doublons": sorted(f["id"] for f in fiches if f["id"] in notes or f["ancien_id"] in notes)}


@router.post("/v3/validation/api/doublons/{page_id}")
async def decider(page_id: str, req: Request):
    """Corps : {"action": "fusionner", "garder": "123", "fusionner": ["456"], "confirmer": true}
    ou {"action": "pas un doublon", "ids": ["456"]}."""
    if (x := await VALID.refus_societe(req, page_id)):     # négos : leurs sociétés (03/12)
        return x
    if not VALID.RE_PAGE.fullmatch(page_id):
        return JSONResponse({"erreur": "identifiant invalide"}, 400)
    if not HS.actif():
        return JSONResponse({"erreur": "jeton HubSpot absent du serveur (variable Render HUBSPOT_TOKEN)"}, 500)
    b = await req.json()
    info = await VALID._une(page_id)
    if not info:
        return JSONResponse({"erreur": "société introuvable"}, 404)
    data = await MEM.lire(page_id)
    # Chaque fiche demandée est relue seule (la recherche refaite au clic peut en perdre une, La Française, 15/12) :
    # encore dans HubSpot et du même nom = acceptée.
    import v3
    demandes = [str(i) for i in (b.get("ids") or []) + (b.get("fusionner") or []) + [b.get("garder") or ""] if HS.est_hubspot(i)]
    noms, refus = {}, {}
    try:
        async with httpx.AsyncClient(timeout=20) as c:
            connue = str((await _societe_connue(c, info, data)).get("id") or "")
            for i in dict.fromkeys(demandes):
                f = await HS.lire_societe(c, i)
                nom = HS.props(f).get("name", "")
                if not f or str(f["id"]) != i:           # une fiche fusionnée renvoie celle qui l'a remplacée
                    refus[i] = "supprimée ou déjà fusionnée dans HubSpot"
                elif i == connue or v3.meme_societe_crm(info["nom"], nom):
                    noms[i] = nom
                else:
                    refus[i] = f"nom différent ({nom})"
    except RuntimeError as e:
        return JSONResponse({"erreur": f"lecture HubSpot impossible : {e}"}, 502)
    le = datetime.now(timezone.utc).isoformat(timespec="seconds")
    qui = VALID.utilisateur(req)
    action = b.get("action")
    if action == "pas un doublon":
        ids = [str(i) for i in b.get("ids") or [] if str(i) in noms]
        if not ids:
            return JSONResponse({"erreur": "aucune fiche choisie"}, 400)
        decision = {"action": "pas un doublon", "ids": ids, "le": le, "par": qui}
    elif action == "fusionner":
        garder = str(b.get("garder") or "")
        autres = [str(i) for i in b.get("fusionner") or [] if str(i) != garder]
        if garder not in noms or not autres or any(i not in noms for i in autres):
            detail = " ; ".join(f"{i} {m}" for i, m in refus.items())
            return JSONResponse({"erreur": (f"fiche(s) refusée(s) : {detail}. " if detail else "fiches inconnues : ") + "Rechargez la société."}, 400)
        if b.get("confirmer") is not True:
            return JSONResponse({"erreur": "confirmation manquante"}, 400)
        # colonne de suivi d'abord : une fusion est irréversible, elle doit pouvoir être notée
        if not await VALID.assurer_colonne(COLONNE):
            return JSONResponse({"erreur": f"Notion refuse de créer la colonne « {COLONNE} » : rien n'a été fusionné"}, 502)
        faits, erreurs, gardee = [], [], garder
        async with httpx.AsyncClient(timeout=30) as c:
            for i in autres:
                try:
                    r = await HS.req(c, "POST", "/crm/v3/objects/companies/merge", json={"primaryObjectId": gardee, "objectIdToMerge": i})
                    gardee = str(r.get("id") or gardee)
                    faits.append(i)
                except RuntimeError as e:
                    erreurs.append(f"{i} : {e}")
        if not faits:
            return JSONResponse({"erreur": "aucune fusion faite : " + " ; ".join(erreurs)}, 502)
        # alias : tous les identifiants que la mémoire peut encore porter pour cette société
        propre = str((data or {}).get("id") or "") if connue in faits + [garder] else ""
        decision = {"action": "fusionné", "garde": gardee, "fusionnes": faits, "noms": {i: noms[i] for i in faits},
                    "alias": [x for x in dict.fromkeys([garder, propre]) if x and x != gardee], "le": le, "par": qui,
                    **({"erreurs": erreurs} if erreurs else {})}
    else:
        return JSONResponse({"erreur": "action inconnue"}, 400)
    if not await VALID.assurer_colonne(COLONNE):
        return JSONResponse({"erreur": f"Notion refuse de créer la colonne « {COLONNE} »"}, 502)
    liste = VALID._json(info.get("doublons_hs"), []) + [decision]
    maj = await VALID._maj(page_id, {COLONNE: MEM._txts(json.dumps(liste, ensure_ascii=False))})
    if isinstance(maj, JSONResponse):
        return maj
    return {"ok": True, "decision": decision}
