"""Enrichisseur v3 — doublons de la société dans Pipedrive (01/12/2026, demande de Marie).

Sur la fiche d'une société de l'écran de validation : les organisations Pipedrive qui portent le même nom qu'elle
(nom identique ou presque, règle `meme_societe_crm`) mais un autre ID, avec pour chacune l'adresse, le site, la page
LinkedIn et les dirigeants rattachés. L'administratrice choisit la fiche à garder et fusionne les autres dedans, ou note
que ce ne sont pas des doublons.

Fusion = API Pipedrive PUT /organizations/{id}/merge {"merge_with_id": fiche gardée}. La fiche {id} disparaît ; ses
personnes, affaires, notes et activités passent sur la fiche gardée ; en cas de conflit sur un champ, la valeur de la
fiche gardée l'emporte. Irréversible : la page demande une confirmation explicite. Décisions gardées dans la colonne
Notion « Doublons Pipedrive » (JSON) ; l'export Pipedrive prend la fiche gardée comme ID de l'organisation.
"""
import json, re
from datetime import datetime, timezone

import httpx
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

import v3_memoire as MEM
import v3_validation as VALID
import v3_linkedin as LI

router = APIRouter()
API = "https://api.pipedrive.com/v1"
MAX_FICHES = 8
_CHAMPS = {}


def _cle_pd() -> str:
    import v3
    return v3.PIPEDRIVE_KEY


async def _champs(c: httpx.AsyncClient) -> dict:
    """Clés des champs d'organisation utiles (lues une fois) : sites et pages LinkedIn, SIREN."""
    if not _CHAMPS:
        r = await c.get(f"{API}/organizationFields", params={"api_token": _cle_pd(), "limit": 500})
        for f in r.json().get("data") or []:
            n = (f.get("name") or "").strip().lower()
            if n in ("site web", "site internet", "website"):
                _CHAMPS.setdefault("sites", []).append(f["key"])
            elif "linkedin" in n:
                _CHAMPS.setdefault("linkedin", []).append(f["key"])
            elif n == "siren":
                _CHAMPS["siren"] = f["key"]
        _CHAMPS["ok"] = True
    return _CHAMPS


async def _cle_fonction(c: httpx.AsyncClient) -> str:
    """Clé du champ personne « FONCTION INTITULE » (lue une fois)."""
    if "fonction" not in _CHAMPS:
        _CHAMPS["fonction"] = ""
        r = await c.get(f"{API}/personFields", params={"api_token": _cle_pd(), "limit": 500})
        for f in r.json().get("data") or []:
            if "fonction" in (f.get("name") or "").lower() and "code" not in (f.get("name") or "").lower():
                _CHAMPS["fonction"] = f["key"]
                break
    return _CHAMPS["fonction"]


async def _personnes(c: httpx.AsyncClient, org_id: str, champs: dict) -> list:
    """Personnes de l'organisation, avec leur fonction (poste standard, sinon « FONCTION INTITULE »)."""
    cle = await _cle_fonction(c)
    out, debut = [], 0
    while True:
        r = await c.get(f"{API}/organizations/{org_id}/persons", params={"api_token": _cle_pd(), "start": debut, "limit": 100})
        j = r.json() if r.status_code == 200 else {}
        for p in j.get("data") or []:
            fonction = str(p.get("job_title") or (p.get(cle) if cle else "") or "").strip()
            out.append({"nom_complet": p.get("name", ""), "fonction": fonction, "role": LI.role(fonction) if fonction else ""})
        pag = (j.get("additional_data") or {}).get("pagination") or {}
        if not pag.get("more_items_in_collection"):
            return sorted(out, key=lambda p: (not p["role"] or p["role"].startswith("8"), p["role"]))
        debut = pag.get("next_start", debut + 100)


def _valeurs(d: dict, cles: list) -> list:
    out = []
    for k in cles or []:
        v = d.get(k)
        if isinstance(v, dict):
            v = v.get("value") or v.get("url") or ""
        v = str(v or "").strip()
        if v and v.lower() not in ("v", "-") and v not in out:
            out.append(v)
    return out


def _adresse(d: dict) -> str:
    a = d.get("address")
    if isinstance(a, dict):
        a = a.get("value") or a.get("formatted_address") or ""
    return str(a or "").strip()


async def _fiche(c: httpx.AsyncClient, org_id: str, champs: dict) -> dict:
    r = await c.get(f"{API}/organizations/{org_id}", params={"api_token": _cle_pd()})
    d = r.json().get("data") or {} if r.status_code == 200 else {}
    if not d or d.get("active_flag") is False:
        return {}
    personnes = await _personnes(c, str(org_id), champs)
    dirigeants = [p for p in personnes if p.get("role") and not p["role"].startswith("8")]
    # chez Equation la fonction est souvent dans « FONCTION INTITULE », pas dans le poste standard : sans dirigeant
    # reconnu, on montre quand même les personnes avec leur fonction (Ngo Jung & Partners, 01/12)
    if not dirigeants:
        dirigeants = personnes
    return {"id": str(d.get("id")), "nom": d.get("name", ""), "adresse": _adresse(d),
            "sites": _valeurs(d, champs.get("sites")), "linkedin": _valeurs(d, champs.get("linkedin")),
            "siren": re.sub(r"\D", "", str(d.get(champs.get("siren", ""), "") or ""))[:9],
            "dirigeants": [{"nom": p["nom_complet"], "fonction": p.get("fonction", "")} for p in dirigeants[:6]],
            "autres_personnes": max(0, len(personnes) - len(dirigeants)),
            "affaires": (d.get("open_deals_count") or 0) + (d.get("closed_deals_count") or 0),
            "proprietaire": (d.get("owner_id") or {}).get("name", "") if isinstance(d.get("owner_id"), dict) else "",
            "creee_le": str(d.get("add_time") or "")[:10]}


async def candidats(nom: str, org_id: str) -> list:
    """Organisations Pipedrive du même nom (dont la fiche connue de la société, en premier)."""
    import v3
    ids = [str(org_id)] if str(org_id or "").isdigit() else []
    async with httpx.AsyncClient(timeout=20) as c:
        champs = await _champs(c)
        for terme in dict.fromkeys([nom, v3.norm_nom(nom)]):
            if not terme:
                continue
            r = await c.get(f"{API}/organizations/search",
                            params={"term": terme, "fields": "name", "limit": 30, "api_token": _cle_pd()})
            for i in (r.json().get("data") or {}).get("items", []):
                it = i.get("item") or {}
                if v3.meme_societe_crm(nom, it.get("name", "")) and str(it.get("id")) not in ids:
                    ids.append(str(it.get("id")))
        fiches = []
        for i in ids[:MAX_FICHES]:
            f = await _fiche(c, i, champs)
            if f:
                f["connue"] = i == str(org_id)
                fiches.append(f)
    return fiches


def decisions_de(info: dict) -> list:
    return VALID._json(info.get("doublons_pd"), [])


def id_garde(s: dict, org_id: str) -> str:
    """ID Pipedrive à utiliser pour la société : la fiche gardée si l'une de ses fiches a été fusionnée."""
    for x in reversed(decisions_de(s)):
        if x.get("action") == "fusionné" and (str(org_id) in x.get("fusionnes", []) or not org_id):
            return x.get("garde", "") or org_id
    return org_id


@router.get("/v3/validation/api/doublons/{page_id}")
async def lire(page_id: str, req: Request):
    if (x := await VALID.refus_societe(req, page_id)):     # négos : leurs sociétés (03/12)
        return x
    if not VALID.RE_PAGE.fullmatch(page_id):
        return JSONResponse({"erreur": "identifiant invalide"}, 400)
    if not _cle_pd():
        return JSONResponse({"erreur": "clé Pipedrive absente du serveur"}, 500)
    info = await VALID._une(page_id)
    if not info:
        return JSONResponse({"erreur": "société introuvable"}, 404)
    data = await MEM.lire(page_id)
    org_id = id_garde(info, str((data or {}).get("id") or ""))
    try:
        fiches = await candidats(info["nom"], org_id)
    except Exception as e:
        return JSONResponse({"erreur": f"lecture Pipedrive impossible : {e}"}, 502)
    pas_doublons = {i for x in decisions_de(info) if x.get("action") == "pas un doublon" for i in x.get("ids", [])}
    return {"fiches": fiches, "id_connu": org_id, "pas_doublons": sorted(pas_doublons), "decisions": decisions_de(info)}


@router.post("/v3/validation/api/doublons/{page_id}")
async def decider(page_id: str, req: Request):
    """Corps : {"action": "fusionner", "garder": "123", "fusionner": ["456"], "confirmer": true}
    ou {"action": "pas un doublon", "ids": ["456"]}."""
    if (x := await VALID.refus_societe(req, page_id)):     # négos : leurs sociétés (03/12)
        return x
    if not VALID.RE_PAGE.fullmatch(page_id):
        return JSONResponse({"erreur": "identifiant invalide"}, 400)
    b = await req.json()
    info = await VALID._une(page_id)
    if not info:
        return JSONResponse({"erreur": "société introuvable"}, 404)
    data = await MEM.lire(page_id)
    org_id = id_garde(info, str((data or {}).get("id") or ""))
    fiches = {f["id"]: f for f in await candidats(info["nom"], org_id)}
    # La liste est refaite au clic : plafond de MAX_FICHES et ordre de la recherche Pipedrive variable, une fiche affichée
    # peut en sortir (La Française, 15/12). Chaque fiche demandée absente est relue seule : active et du même nom = acceptée.
    import v3
    demandes = [str(i) for i in (b.get("ids") or []) + (b.get("fusionner") or []) + [b.get("garder") or ""] if str(i).isdigit()]
    absentes = {}
    manquantes = [i for i in dict.fromkeys(demandes) if i not in fiches]
    if manquantes:
        async with httpx.AsyncClient(timeout=20) as c:
            champs = await _champs(c)
            for i in manquantes:
                f = await _fiche(c, i, champs)
                if f and (i == str(org_id) or v3.meme_societe_crm(info["nom"], f["nom"])):
                    fiches[i] = f
                else:
                    absentes[i] = "supprimée ou déjà fusionnée dans Pipedrive" if not f else f"nom différent ({f['nom']})"
    le = datetime.now(timezone.utc).isoformat(timespec="seconds")
    qui = VALID.utilisateur(req)
    action = b.get("action")
    if action == "pas un doublon":
        ids = [str(i) for i in b.get("ids") or [] if str(i) in fiches]
        if not ids:
            return JSONResponse({"erreur": "aucune fiche choisie"}, 400)
        decision = {"action": "pas un doublon", "ids": ids, "le": le, "par": qui}
    elif action == "fusionner":
        garder = str(b.get("garder") or "")
        autres = [str(i) for i in b.get("fusionner") or [] if str(i) != garder]
        if garder not in fiches or not autres or any(i not in fiches for i in autres):
            if absentes:
                return JSONResponse({"erreur": "fiche(s) refusée(s) : " + " ; ".join(f"{i} {m}" for i, m in absentes.items())
                                               + ". Rechargez la société."}, 400)
            return JSONResponse({"erreur": "fiches inconnues : rechargez la société"}, 400)
        if b.get("confirmer") is not True:
            return JSONResponse({"erreur": "confirmation manquante"}, 400)
        faits, erreurs = [], []
        async with httpx.AsyncClient(timeout=30) as c:
            for i in autres:                          # chaque fiche fusionnée disparaît dans la fiche gardée
                r = await c.put(f"{API}/organizations/{i}/merge", params={"api_token": _cle_pd()},
                                json={"merge_with_id": int(garder)})
                if r.status_code == 200 and (r.json() or {}).get("success"):
                    faits.append(i)
                else:
                    erreurs.append(f"{i} : Pipedrive {r.status_code} {r.text[:150]}")
        if not faits:
            return JSONResponse({"erreur": "aucune fusion faite : " + " ; ".join(erreurs)}, 502)
        decision = {"action": "fusionné", "garde": garder, "fusionnes": faits, "noms": {i: fiches[i]["nom"] for i in faits},
                    "le": le, "par": qui, **({"erreurs": erreurs} if erreurs else {})}
    else:
        return JSONResponse({"erreur": "action inconnue"}, 400)
    if not await VALID.assurer_colonne("Doublons Pipedrive"):
        return JSONResponse({"erreur": "Notion refuse de créer la colonne « Doublons Pipedrive »"
                                       + (" (la fusion est faite dans Pipedrive)" if action == "fusionner" else "")}, 502)
    liste = decisions_de(info) + [decision]
    maj = await VALID._maj(page_id, {"Doublons Pipedrive": MEM._txts(json.dumps(liste, ensure_ascii=False))})
    if isinstance(maj, JSONResponse):
        return maj
    return {"ok": True, "decision": decision}
