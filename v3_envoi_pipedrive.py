"""Enrichisseur v3 — envoi direct des validations dans Pipedrive (01/12/2026, décisions de Marie).

Pipedrive reste le CRM quelques semaines de plus : ce qui est validé dans l'outil est écrit directement dans Pipedrive,
avec un bouton de l'écran de validation, au lieu de passer par un fichier d'import.
Règles de Marie : envoi par bouton (aperçu, puis les 50 premières opérations, puis le reste) ; la valeur validée
écrase celle de Pipedrive ; suppressions faites par l'outil après une confirmation à part ; contact « parti » =
détaché de son organisation.

Les opérations partent des mêmes lignes que l'export (`v3_export._tables`). Chaque opération a une clé et une
signature : ce qui a déjà été envoyé à l'identique n'est pas renvoyé. Journal par société dans la colonne Notion
« Pipedrive envoyé » (JSON : signatures, organisation créée, personnes créées).
"""
import asyncio, hashlib, json, re, time
from datetime import datetime, timezone

import httpx
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

import v3_memoire as MEM
import v3_validation as VALID

router = APIRouter()
API = "https://api.pipedrive.com/v1"
ESSAI = 50                       # taille du premier envoi (test à blanc validé par Marie avant le reste)
COLONNE = "Pipedrive envoyé"
PAUSE = 0.25                     # entre deux appels Pipedrive

# Champs Pipedrive d'Equation, cherchés par leur nom (clés lues au premier envoi)
ORG_CHAMPS = {"site": "SITE INTERNET", "linkedin": "Linkedin", "siren": "SIREN", "activite": "ACTIVITE",
              "croissance": "CROISSANCE", "base_quali": "BASE QUALI", "operateur": "OPERATEUR FLEX",
              "debut_bail": "DATE DE DEBUT DE BAIL", "annee_bail": "ANNEE DEBUT DE BAIL", "adresse_verifiee": "ADRESSE VERIFIEE",
              "effectif": "Effectif LinkedIn"}           # champ créé par Marie le 01/12 (texte)
PERS_CHAMPS = {"fonction": "FONCTION INTITULE", "linkedin": "URL LINK"}
ALIAS_OPERATEUR = {"lesnouveauxbureaux": "lnb", "comeandwork": "comeandwork", "imaginoffice": "imaginoffice"}
_CLES = {}
ETAT = {"essai_fait": False, "actif": False, "phase": "", "fait": 0, "total": 0, "erreurs": [], "journal": [], "fin": "", "apercu": None, "apercu_le": 0.0}


def _cle_pd() -> str:
    import v3
    return v3.PIPEDRIVE_KEY


def _sans(x: str) -> str:
    import unicodedata
    return re.sub(r"[^a-z0-9]", "", unicodedata.normalize("NFKD", str(x or "")).encode("ascii", "ignore").decode().lower())


async def _champs(c: httpx.AsyncClient) -> dict:
    """Clés et options des champs utiles (lues une fois par démarrage du serveur)."""
    if not _CLES:
        for genre, voulus in (("organizationFields", ORG_CHAMPS), ("personFields", PERS_CHAMPS)):
            r = await c.get(f"{API}/{genre}", params={"api_token": _cle_pd(), "limit": 500})
            champs = r.json().get("data") or []
            for k, nom in voulus.items():
                f = next((f for f in champs if (f.get("name") or "").strip().lower() == nom.lower()), None)
                if f:
                    _CLES[(genre, k)] = {"cle": f["key"], "type": f.get("field_type"),
                                         "options": {_sans(o.get("label")): o.get("id") for o in f.get("options") or []},
                                         "libelles": {str(o.get("id")): o.get("label") for o in f.get("options") or []}}
        _CLES["ok"] = True
    return _CLES


def _option(champ: dict, valeur: str):
    """Libellé → identifiant d'une liste déroulante Pipedrive ; None si la valeur n'y est pas."""
    v = _sans(re.sub(r"\(.*?\)", "", valeur or ""))
    v = ALIAS_OPERATEUR.get(v, v)
    return (champ.get("options") or {}).get(v)


def _sig(x) -> str:
    return hashlib.sha1(json.dumps(x, sort_keys=True, ensure_ascii=False, default=str).encode()).hexdigest()[:12]


# ───────────────────────── opérations ─────────────────────────
def _org_corps(l: dict, champs: dict, creation: bool) -> tuple:
    """Champs d'organisation à écrire depuis une ligne « Sociétés » de l'export ; (corps, champs non repris)."""
    def ch(k):
        return champs.get(("organizationFields", k))
    corps, absents = {}, []
    if creation:
        corps["name"] = l.get("Name", "")
    if l.get("_adresse"):
        corps["address"] = l["_adresse"]
    dom = l.get("Company Domain Name") or ""
    if dom:
        corps["website"] = dom
    simples = {"site": dom, "linkedin": l.get("LinkedIn Company Page"), "croissance": l.get("Croissance effectif (%)"),
               "effectif": l.get("Effectif LinkedIn"),
               "activite": " ".join(x for x in [l.get("ACTIVITÉ") or "", f"({l['CODE NAF']})" if l.get("CODE NAF") else ""] if x).strip()}
    for k, v in simples.items():
        if v not in (None, "") and ch(k):
            corps[ch(k)["cle"]] = str(v)
    if re.fullmatch(r"\d{9}", str(l.get("SIREN") or "")) and ch("siren"):
        corps[ch("siren")["cle"]] = int(l["SIREN"])
    for k, v in (("base_quali", l.get("Base quali")), ("operateur", l.get("Opérateur flex"))):
        if v and ch(k):
            o = _option(ch(k), v)
            if o is not None:
                corps[ch(k)["cle"]] = o
            else:
                absents.append(f"{ORG_CHAMPS[k]} « {v} » absent de la liste Pipedrive")
    bail = str(l.get("Début de bail") or "")
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", bail) and ch("debut_bail"):
        corps[ch("debut_bail")["cle"]] = bail
    elif re.fullmatch(r"\d{4}", bail) and ch("annee_bail"):
        corps[ch("annee_bail")["cle"]] = bail
    if l.get("Date validation société") and l.get("_adresse") and ch("adresse_verifiee"):
        corps[ch("adresse_verifiee")["cle"]] = l["Date validation société"]
    if l.get("_sans_site") and not creation:           # « pas de site » confirmé à la main (03/12) : on vide le site faux
        corps["website"] = None
        if ch("site"):
            corps[ch("site")["cle"]] = None
    if l.get("Effectif LinkedIn") not in (None, "") and not ch("effectif"):
        absents.append("Effectif LinkedIn (pas de champ dans Pipedrive)")
    return corps, absents


def _pers_corps(l: dict, champs: dict, org_id: str = None, email_cle: str = "Email") -> dict:
    corps = {}
    if l.get("_nom_complet"):
        corps["name"] = l["_nom_complet"]
    for k, cle in (("first_name", "First Name"), ("last_name", "Last Name")):
        if l.get(cle):
            corps[k] = l[cle]
    if l.get(email_cle):
        corps["_email"] = l[email_cle]
    if l.get("Phone Number"):
        corps["_tel"] = str(l["Phone Number"])
    if l.get("Job Title"):
        corps["job_title"] = l["Job Title"]
        if champs.get(("personFields", "fonction")):
            corps[champs[("personFields", "fonction")]["cle"]] = l["Job Title"]
    if l.get("LinkedIn URL") and champs.get(("personFields", "linkedin")):
        corps[champs[("personFields", "linkedin")]["cle"]] = l["LinkedIn URL"]
    if org_id:
        corps["org_id"] = int(org_id)
    return corps


def operations(t: dict, journaux: dict, champs: dict) -> tuple:
    """(opérations à faire, suppressions, déjà envoyées). Chaque opération : page, clé, signature, type, libellé, données."""
    ops, suppr, deja = [], [], 0

    def ajouter(liste, page, cle, type_, libelle, equivalents=(), **donnees):
        """equivalents : signatures qui valent celle-ci (création déjà faite, qui revient en mise à jour, 01/12)."""
        nonlocal deja
        sig = _sig([type_, donnees])
        if (journaux.get(page) or {}).get("sig", {}).get(cle) in (sig, *equivalents):
            deja += 1
            return
        liste.append({"page": page, "cle": cle, "sig": sig, "type": type_, "libelle": libelle, **donnees})

    org_de = {}                                      # page → ID de l'organisation (connue, ou créée par un envoi précédent)
    for l in t["soc"]:
        org_de[l["_page"]] = str(l.get("ID Pipedrive") or (journaux.get(l["_page"]) or {}).get("org") or "")
    for l in t["soc"]:
        oid = org_de[l["_page"]]
        corps, absents = _org_corps(l, champs, creation=not oid)
        cree_ici = oid and not str(l.get("ID Pipedrive") or "").strip()      # organisation créée par un envoi précédent
        equiv = [_sig(["org_creer", {"org_id": "", "corps": _org_corps(l, champs, creation=True)[0], "notes": absents}])] if cree_ici else []
        ajouter(ops, l["_page"], "org", "org_maj" if oid else "org_creer", l["Name"], equivalents=equiv,
                org_id=oid, corps=corps, notes=absents)
    for l in t["new"]:
        oid = org_de.get(l["_page"]) or str(l.get("_org_id") or "")
        if not oid and not any(o["page"] == l["_page"] and o["type"] == "org_creer" for o in ops):
            continue                                 # société pas encore validée ni connue de Pipedrive : attendra
        pid = ((journaux.get(l["_page"]) or {}).get("personnes") or {}).get(l["_cle"], "")
        corps = _pers_corps(l, champs)
        equiv = [_sig(["pers_creer", {"personne_id": "", "org_id": o, "corps": corps}]) for o in (oid, "")] if pid else []
        ajouter(ops, l["_page"], "p:" + l["_cle"], "pers_maj" if pid else "pers_creer", f"{l['_nom_complet']} · {l['Société']}",
                equivalents=equiv, personne_id=pid, org_id=oid, corps=corps)
    for l in t["exist"]:
        if l.get("Décision admin") == "changer de société" and l.get("ID personne Pipedrive"):
            oid = org_de.get(l["_page"]) or str(l.get("_org_id") or "")
            if oid:
                ajouter(ops, l["_page"], f"x:{l['ID personne Pipedrive']}", "pers_maj", f"{l['_nom_complet']} → {l['Nouvelle société']}",
                        personne_id=str(l["ID personne Pipedrive"]), org_id=oid, corps=_pers_corps(l, champs, oid))
    for l in t["crm"]:
        pid, dec = str(l.get("ID personne Pipedrive") or ""), l.get("Décision")
        if not pid:
            continue
        if dec == "garder":
            corps = {k: v for k, v in _pers_corps(l, champs).items() if k not in ("name", "first_name", "last_name")}
            if corps:          # rien de saisi ni de connu : rien à écrire (Pipedrive refuse un envoi vide, 400, 01/12)
                ajouter(ops, l["_page"], f"c:{pid}", "pers_maj", f"{l['_nom_complet']} · {l['Société']} (corrigé)", personne_id=pid,
                        org_id="", corps=corps)
        elif dec == "marquer parti":
            ajouter(ops, l["_page"], f"c:{pid}", "pers_detacher", f"{l['_nom_complet']} · parti de {l['Société']}", personne_id=pid)
        elif dec == "à supprimer":
            ajouter(suppr, l["_page"], f"c:{pid}", "pers_supprimer", f"{l['_nom_complet']} ({l['Société']})", personne_id=pid)
    for l in t["partis"]:
        pid = str(l.get("ID personne Pipedrive") or "")
        if pid and l.get("Nouvelle société"):
            corps = {k: v for k, v in _pers_corps(l, champs, email_cle="Nouvel e-mail").items() if k not in ("name", "first_name", "last_name")}
            ajouter(ops, l["_page"], f"d:{pid}", "parti_maj", f"{l['_nom_complet']} → {l['Nouvelle société']}", personne_id=pid,
                    org_nom=l["Nouvelle société"], org_site=l.get("Company Domain Name", ""), org_adresse=l.get("_adresse", ""),
                    ancien_email=l.get("Email actuel (clé HubSpot)", ""), corps=corps)
    vues = set()
    for l in t["suppr"]:
        if l.get("ID Pipedrive") and str(l["ID Pipedrive"]) not in vues:     # une même fiche peut figurer deux fois
            vues.add(str(l["ID Pipedrive"]))
            ajouter(suppr, l["_page"], "suppr", "org_supprimer", f"{l['Société']} (ID {l['ID Pipedrive']})", org_id=str(l["ID Pipedrive"]))
    return ops, suppr, deja


# ───────────────────────── écriture dans Pipedrive ─────────────────────────
async def _req(c, methode, chemin, **kw):
    await asyncio.sleep(PAUSE)
    r = await c.request(methode, f"{API}{chemin}", params={"api_token": _cle_pd()}, **kw)
    if r.status_code == 429:
        await asyncio.sleep(5)
        r = await c.request(methode, f"{API}{chemin}", params={"api_token": _cle_pd()}, **kw)
    j = r.json() if r.headers.get("content-type", "").startswith("application/json") else {}
    if methode == "DELETE" and r.status_code in (404, 410):
        return {"deja_supprimee": True}          # fiche déjà supprimée (doublon dans la liste, MARKUS le 01/12)
    if r.status_code >= 300 or not j.get("success", True):
        raise RuntimeError(f"Pipedrive {r.status_code} : {(' · '.join(x for x in (j.get('error'), j.get('error_info')) if x) or r.text)[:200]}")
    return j.get("data") or {}


async def _coordonnees(c, corps: dict, personne_id: str = "", ancien_email: str = "") -> dict:
    """E-mail et téléphone validés en premier ; les autres valeurs de la fiche gardées derrière (« v » = case vide)."""
    corps = dict(corps)
    email, tel = corps.pop("_email", ""), corps.pop("_tel", "")
    if not (email or tel):
        return corps
    avant = await _req(c, "GET", f"/persons/{personne_id}") if personne_id else {}
    def liste(nouveau, anciens, label):
        vus = [x.get("value", "") for x in anciens or [] if isinstance(x, dict)]
        vus = [v for v in vus if v and v.strip().lower() not in ("v", nouveau.lower())]
        return [{"value": nouveau, "primary": True, "label": label}] + [{"value": v, "primary": False, "label": "other"} for v in vus]
    if email:
        corps["email"] = liste(email, avant.get("email"), "work")
    if tel:
        corps["phone"] = liste(tel, avant.get("phone"), "work")
    return corps


async def _org_du_parti(c, op: dict) -> str:
    """Nouvelle société d'un contact parti : la fiche Pipedrive du même nom, sinon une fiche créée."""
    import v3
    rep = await c.get(f"{API}/organizations/search", params={"term": op["org_nom"], "fields": "name", "limit": 10, "api_token": _cle_pd()})
    for i in (rep.json().get("data") or {}).get("items", []):
        it = i.get("item") or {}
        if v3.meme_societe_crm(op["org_nom"], it.get("name", "")):
            return str(it["id"])
    corps = {"name": op["org_nom"], **({"address": op["org_adresse"]} if op.get("org_adresse") else {}),
             **({"website": op["org_site"]} if op.get("org_site") else {})}
    return str((await _req(c, "POST", "/organizations", json=corps))["id"])


async def executer(op: dict, c: httpx.AsyncClient, journal: dict) -> str:
    """Fait une opération ; renvoie une ligne de compte rendu. Met à jour le journal de la société."""
    ty = op["type"]
    if ty == "org_maj":
        await _req(c, "PUT", f"/organizations/{op['org_id']}", json=op["corps"])
        return f"organisation {op['org_id']} mise à jour"
    if ty == "org_creer":
        d = await _req(c, "POST", "/organizations", json=op["corps"])
        journal["org"] = str(d["id"])
        return f"organisation créée : {d['id']}"
    if ty in ("pers_creer", "pers_maj"):
        oid = op.get("org_id") or journal.get("org", "")
        corps = await _coordonnees(c, op["corps"], op.get("personne_id", ""))
        if oid:
            corps["org_id"] = int(oid)
        if ty == "pers_creer":
            if not oid:
                raise RuntimeError("organisation inconnue dans Pipedrive")
            d = await _req(c, "POST", "/persons", json=corps)
            journal.setdefault("personnes", {})[op["cle"][2:]] = str(d["id"])
            return f"personne créée : {d['id']}"
        if not corps:
            return "rien à changer"
        await _req(c, "PUT", f"/persons/{op['personne_id']}", json=corps)
        return f"personne {op['personne_id']} mise à jour"
    if ty == "pers_detacher":
        await _req(c, "PUT", f"/persons/{op['personne_id']}", json={"org_id": None})
        return f"personne {op['personne_id']} détachée"
    if ty == "parti_maj":
        oid = await _org_du_parti(c, op)
        corps = await _coordonnees(c, op["corps"], op["personne_id"], op.get("ancien_email", ""))
        await _req(c, "PUT", f"/persons/{op['personne_id']}", json={**corps, "org_id": int(oid)})
        return f"personne {op['personne_id']} rattachée à {op['org_nom']} ({oid})"
    if ty == "pers_supprimer":
        await _req(c, "DELETE", f"/persons/{op['personne_id']}")
        return f"personne {op['personne_id']} supprimée"
    if ty == "org_supprimer":
        await _req(c, "DELETE", f"/organizations/{op['org_id']}")
        return f"organisation {op['org_id']} supprimée"
    raise RuntimeError(f"opération inconnue {ty}")


# ───────────────────────── préparation, aperçu, envoi ─────────────────────────
async def _preparer(c) -> dict:
    import v3_export as EX
    socs = await EX._donnees()
    t = EX._tables(socs)
    journaux = {s["page"]: VALID._json(s.get("pipedrive_envoye"), {}) for s in socs}
    champs = await _champs(c)
    ops, suppr, deja = operations(t, journaux, champs)
    return {"ops": ops, "suppr": suppr, "deja": deja, "journaux": journaux, "le": time.time(),
            "champs_absents": sorted({n for k, n in {**{("organizationFields", k): v for k, v in ORG_CHAMPS.items()},
                                                     **{("personFields", k): v for k, v in PERS_CHAMPS.items()}}.items()
                                      if k not in champs})}


async def _avant(c, op: dict) -> dict:
    """Valeurs actuelles dans Pipedrive des champs que l'opération va écrire (pour l'aperçu)."""
    try:
        if op["type"] in ("org_maj",):
            d = await _req(c, "GET", f"/organizations/{op['org_id']}")
        elif op.get("personne_id") and op["type"] != "pers_supprimer":
            d = await _req(c, "GET", f"/persons/{op['personne_id']}")
        else:
            return {}
    except RuntimeError as e:
        return {"_erreur": str(e)}
    def lisible(v):
        if isinstance(v, list):
            return ", ".join(str(x.get("value", "")) for x in v if isinstance(x, dict))
        if isinstance(v, dict):
            return v.get("name") or v.get("value") or ""
        return v
    out = {}
    for k in list(op.get("corps") or {}) + (["org_id"] if op["type"] == "pers_detacher" else []):
        out[k] = lisible(d.get({"_email": "email", "_tel": "phone"}.get(k, k)))
    return out


def _lisible(op: dict, champs: dict) -> dict:
    noms = {v["cle"]: n for (g, k), v in champs.items() if isinstance(v, dict)
            for n in [(ORG_CHAMPS if g == "organizationFields" else PERS_CHAMPS)[k]]}
    noms.update({"address": "Adresse", "website": "Site web", "name": "Nom", "job_title": "Poste", "org_id": "Organisation",
                 "_email": "E-mail", "_tel": "Téléphone", "first_name": "Prénom", "last_name": "Nom de famille"})
    # listes déroulantes : le libellé (« LNB ») plutôt que le numéro interne de Pipedrive (« 242 »), 01/12
    libelles = {v["cle"]: v.get("libelles") or {} for v in champs.values() if isinstance(v, dict) and v.get("libelles")}
    def texte(k, v):
        if v is None:
            return "(vidé)"
        if k in libelles and v not in (None, ""):
            return ", ".join(libelles[k].get(x.strip(), x.strip()) for x in str(v).split(","))
        return v
    return {noms.get(k, k): texte(k, v) for k, v in (op.get("corps") or {}).items()}


async def _journaliser(page: str, journal: dict):
    if not await VALID.assurer_colonne(COLONNE):
        raise RuntimeError(f"Notion refuse de créer la colonne « {COLONNE} »")
    maj = await VALID._maj(page, {COLONNE: MEM._txts(json.dumps(journal, ensure_ascii=False))})
    if isinstance(maj, JSONResponse):
        raise RuntimeError("Notion a refusé le journal d'envoi")


async def _envoyer(ops: list, journaux: dict):
    ETAT.update(actif=True, fait=0, total=len(ops), erreurs=[], journal=[], fin="", phase="envoi dans Pipedrive")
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
                except Exception as e:
                    ETAT["erreurs"].append(f"{op['libelle']} : {e}")
                ETAT["fait"] += 1
                if op["type"] in ("org_creer", "pers_creer") and op["page"] in sales:   # ID créé : noté tout de suite
                    await _journaliser(op["page"], j)
                    sales.discard(op["page"])
        ETAT["phase"] = "journal Notion"
        for page in sales:
            await _journaliser(page, journaux[page])
        ETAT["phase"] = "terminé"
    except Exception as e:
        ETAT.update(phase="erreur", erreurs=ETAT["erreurs"] + [f"arrêt : {e}"])
    finally:
        ETAT.update(actif=False, fin=datetime.now(timezone.utc).isoformat(timespec="seconds"), apercu=None)


def _resume_ops(ops: list) -> dict:
    out = {}
    for o in ops:
        out[o["type"]] = out.get(o["type"], 0) + 1
    return out


async def _faire_apercu():
    """Lecture de la mémoire (plusieurs minutes) puis aperçu, en tâche de fond."""
    ETAT.update(actif=True, phase="aperçu : lecture de la mémoire Notion", erreurs=[], journal=[], fait=0, total=0, apercu=None)
    try:
        async with httpx.AsyncClient(timeout=30) as c:
            p = await _preparer(c)
            champs = await _champs(c)
            ETAT["phase"] = "aperçu : lecture des fiches Pipedrive"
            detail = []
            for op in p["ops"][:ESSAI]:
                detail.append({"libelle": op["libelle"], "type": op["type"], "apres": _lisible(op, champs),
                               "avant": _lisible({"corps": await _avant(c, op)}, champs), "notes": op.get("notes", [])})
        p["vue"] = {"operations": len(p["ops"]), "par_type": _resume_ops(p["ops"]), "deja_envoyees": p["deja"], "essai": ESSAI,
                    "detail": detail, "suppressions": [{"libelle": x["libelle"], "type": x["type"]} for x in p["suppr"]],
                    "champs_absents": p["champs_absents"]}
        ETAT.update(apercu=p, apercu_le=time.time(), phase="aperçu prêt")
    except Exception as e:
        ETAT.update(phase="erreur", erreurs=[f"aperçu impossible : {type(e).__name__} : {e}"])
    finally:
        ETAT["actif"] = False


@router.post("/v3/validation/api/pipedrive/apercu")
async def apercu(req: Request):
    """Lance l'aperçu (tâche de fond) : opérations par type, avant / après des ESSAI premières, suppressions à part."""
    if (x := VALID._refus(req, "admin")):
        return x
    if not _cle_pd():
        return JSONResponse({"erreur": "clé Pipedrive absente du serveur"}, 500)
    if ETAT["actif"]:
        return JSONResponse({"erreur": "un aperçu ou un envoi est en cours"}, 409)
    asyncio.create_task(_faire_apercu())
    return {"lance": True}


@router.post("/v3/validation/api/pipedrive/envoyer")
async def envoyer(req: Request):
    """Corps : {"lot": "essai"} (les ESSAI premières de l'aperçu), {"lot": "tout"} ou {"lot": "suppressions", "confirmer": true}.
    Exige un aperçu de moins d'une heure : on envoie exactement ce qui a été montré."""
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
            return JSONResponse({"erreur": f"envoyez d'abord les {ESSAI} premières et vérifiez-les dans Pipedrive"}, 409)
        ops = p["ops"]
    elif lot == "suppressions":
        if b.get("confirmer") is not True:
            return JSONResponse({"erreur": "confirmation manquante"}, 400)
        ops = p["suppr"]
    else:
        return JSONResponse({"erreur": "lot inconnu"}, 400)
    if not ops:
        return JSONResponse({"erreur": "rien à envoyer"}, 400)
    asyncio.create_task(_envoyer(ops, p["journaux"]))
    return {"lance": True, "operations": len(ops)}


@router.get("/v3/validation/api/pipedrive/etat")
async def etat(req: Request):
    if (x := VALID._refus(req, "admin")):
        return x
    frais = ETAT.get("apercu") and time.time() - ETAT["apercu_le"] < 3600
    return {k: ETAT[k] for k in ("actif", "phase", "fait", "total", "erreurs", "fin")} | {
        "journal": ETAT["journal"][-40:], "essai_fait": ETAT["essai_fait"], "apercu": ETAT["apercu"]["vue"] if frais else None}
