"""Enrichisseur v3 — accès à HubSpot, le CRM d'Equation depuis le 22/12/2026 (remplace Pipedrive partout).

Lecture : société déjà connue, contacts rattachés, « Base quali », dirigeant fiché ailleurs.
Identifiants : les nouvelles fiches portent le Record ID HubSpot. Les fiches mémoire d'avant le 22/12 portent un ancien
identifiant (6 chiffres au plus), retrouvé par la propriété « ID pipedrive LOC ( A garder) » de la migration.
`resoudre_societe` et `lire_contact` acceptent les deux.
Jeton : variable Render HUBSPOT_TOKEN (app privée, contacts et sociétés en lecture / écriture).
"""
import asyncio, re, time, unicodedata

import httpx

API = "https://api.hubapi.com"
PORTAIL = "148319060"
PROP_ANCIEN_ID = "id_pipedrive_loc__a_garder"
PAUSE = 0.11                      # app privée : 100 appels / 10 s
PAUSE_RECHERCHE = 0.26            # recherches : 5 par seconde pour tout le compte
LOT = 100                         # valeurs par recherche « IN », fiches par lecture groupée
PROPS_SOCIETE = ["name", "domain", "website", "site_web", "siren", "linkedin_company_page", "linkedin", "url_linkedin", "address", "zip",
                 "city", "base_quali", "operateur_flex", "activite", "effectf", "date_debut_du_bail", "annee_debut_de_bail",
                 "adresse_verifiee", "a_supprimer", "createdate", "num_associated_contacts", "num_associated_deals", PROP_ANCIEN_ID]
PROPS_CONTACT = ["firstname", "lastname", "email", "phone", "mobilephone", "telephone_2", "jobtitle", "company", "hs_linkedin_url",
                 "a_supprimer", PROP_ANCIEN_ID]
# « Base quali » : valeur interne HubSpot → libellé de l'outil (celui de l'ancien CRM, déjà enregistré dans la mémoire)
BASE_QUALI = {"true": "YES", "CFN": "CFN", "false": "NO"}
_SUIVANT = [0.0]


def jeton() -> str:
    import v3
    return v3.HUBSPOT_TOKEN


def actif() -> bool:
    return bool(jeton())


def est_hubspot(ident) -> bool:
    """Record ID HubSpot (10 chiffres et plus), par opposition à un identifiant de l'ancien CRM."""
    i = str(ident or "")
    return i.isdigit() and len(i) >= 9


def url_societe(i) -> str:
    return f"https://app.hubspot.com/contacts/{PORTAIL}/record/0-2/{i}"


async def _cadence(pause: float):
    """Espace les appels de tout le serveur (plusieurs lancements et un envoi peuvent tourner ensemble)."""
    if pause <= 0:
        return
    t = time.monotonic()
    depart = max(t, _SUIVANT[0])
    _SUIVANT[0] = depart + pause
    await asyncio.sleep(depart - t)


async def req(c: httpx.AsyncClient, methode: str, chemin: str, ok_404: bool = False, pause: float = None, **kw) -> dict:
    if pause is None:
        pause = PAUSE_RECHERCHE if chemin.endswith("/search") else PAUSE
    h = {"Authorization": f"Bearer {jeton()}"}
    for essai in range(4):
        await _cadence(pause)
        r = await c.request(methode, f"{API}{chemin}", headers=h, **kw)
        if r.status_code != 429 or essai == 3:
            break
        await asyncio.sleep((2, 5, 10)[essai] if pause else 0)
    if ok_404 and r.status_code == 404:
        return {}
    if r.status_code in (401, 403):       # jeton refusé ou droit manquant : même traitement qu'une panne Kaspr (arrêt net)
        import v3_linkedin as LI
        raise LI.FournisseurEnPanne("HubSpot", r.status_code, LI._detail_erreur(r))
    if r.status_code >= 300:
        try:
            msg = r.json().get("message") or r.text
        except ValueError:
            msg = r.text
        raise RuntimeError(f"HubSpot {r.status_code} : {str(msg)[:200]}")
    return r.json() if r.content and r.headers.get("content-type", "").startswith("application/json") else {}


# ───────────────────────── petites conversions ─────────────────────────
def props(fiche: dict) -> dict:
    return {k: ("" if v is None else str(v)) for k, v in ((fiche or {}).get("properties") or {}).items()}


def nom_normalise(n: str) -> str:
    """Nom comparé strictement (21/12, Marie) : sans casse, accents, ponctuation ni espaces. ACOR ≠ ALCOR, ODI ≠ CDI."""
    n = unicodedata.normalize("NFKD", (n or "").lower()).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]", "", n)


def entier(v) -> str:
    """HubSpot rend un champ nombre en texte (« 845050202 », parfois « 845050202.0 »)."""
    return re.sub(r"\D", "", re.sub(r"\.0+$", "", str(v or "")))


def siren_de(p: dict) -> str:
    """SIREN d'une fiche : champ nombre, le zéro de tête est perdu (« 70803903 » = 070803903)."""
    s = entier(p.get("siren"))
    return s.zfill(9) if 7 <= len(s) <= 9 else ""


def ancien_id(p: dict) -> str:
    return entier(p.get(PROP_ANCIEN_ID))


def adresse_de(p: dict) -> str:
    """Adresse en une ligne ; la rue contient parfois déjà le code postal et la ville (fiches de la migration)."""
    rue, cp, ville = p.get("address", "").strip(), p.get("zip", "").strip(), p.get("city", "").strip()
    if re.search(r"\b\d{5}\b", rue) or not (cp or ville):
        return rue
    return ", ".join(x for x in (rue, " ".join(x for x in (cp, ville) if x)) if x)


def linkedin_de(p: dict) -> str:
    """Page LinkedIn : trois propriétés coexistent depuis la migration."""
    return next((p[k].strip() for k in ("linkedin_company_page", "linkedin", "url_linkedin") if "linkedin.com/" in p.get(k, "").lower()), "")


def base_quali_de(p: dict) -> str:
    v = p.get("base_quali", "").strip()
    return BASE_QUALI.get(v, v)


def base_quali_vers(valeur: str) -> str:
    """Valeur retenue dans l'outil → valeur interne HubSpot ; "" si la liste HubSpot ne la connaît pas."""
    v = nom_normalise(valeur)
    return "true" if v in ("yes", "oui", "true") else "false" if v in ("no", "non", "false") else "CFN" if v == "cfn" else ""


# ───────────────────────── lecture ─────────────────────────
async def chercher(c, objet: str, filtres: list, proprietes: list, limite: int = 10) -> list:
    d = await req(c, "POST", f"/crm/v3/objects/{objet}/search",
                  json={"filterGroups": [{"filters": filtres}], "properties": proprietes, "limit": limite})
    return d.get("results") or []


async def chercher_texte(c, objet: str, texte: str, proprietes: list, limite: int = 100) -> list:
    if len((texte or "").strip()) < 2:
        return []
    d = await req(c, "POST", f"/crm/v3/objects/{objet}/search",
                  json={"query": texte.strip()[:200], "properties": proprietes, "limit": limite})
    return d.get("results") or []


async def chercher_valeurs(c, objet: str, propriete: str, valeurs, proprietes: list) -> list:
    """Toutes les fiches dont la propriété vaut l'une des valeurs (par paquets de 100, pages de 200)."""
    out, valeurs = [], sorted({str(v).lower() for v in valeurs if str(v or "").strip()})
    for i in range(0, len(valeurs), LOT):
        apres = None
        while True:
            corps = {"filterGroups": [{"filters": [{"propertyName": propriete, "operator": "IN", "values": valeurs[i:i + LOT]}]}],
                     "properties": proprietes, "limit": 200, **({"after": apres} if apres else {})}
            d = await req(c, "POST", f"/crm/v3/objects/{objet}/search", json=corps)
            out += d.get("results") or []
            apres = ((d.get("paging") or {}).get("next") or {}).get("after")
            if not apres:
                break
    return out


async def lire_lot(c, objet: str, ids, proprietes: list) -> list:
    out, ids = [], [str(i) for i in dict.fromkeys(ids) if i]
    for i in range(0, len(ids), LOT):
        d = await req(c, "POST", f"/crm/v3/objects/{objet}/batch/read",
                      json={"inputs": [{"id": x} for x in ids[i:i + LOT]], "properties": proprietes})
        out += d.get("results") or []
    return out


async def associations(c, de: str, vers: str, ids) -> dict:
    """{id: [ids associés]} (contacts → companies, ou l'inverse)."""
    out, ids = {}, [str(i) for i in dict.fromkeys(ids) if i]
    for i in range(0, len(ids), LOT):
        d = await req(c, "POST", f"/crm/v4/associations/{de}/{vers}/batch/read", json={"inputs": [{"id": x} for x in ids[i:i + LOT]]})
        for r in d.get("results") or []:
            cle = str((r.get("from") or {}).get("id"))
            vus = [str(x.get("toObjectId")) for x in r.get("to") or []]
            apres = ((r.get("paging") or {}).get("next") or {}).get("after")
            while apres:                                 # plus de 100 associations sur une fiche
                s = await req(c, "GET", f"/crm/v4/objects/{de}/{cle}/associations/{vers}", params={"limit": 500, "after": apres})
                vus += [str(x.get("toObjectId")) for x in s.get("results") or []]
                apres = ((s.get("paging") or {}).get("next") or {}).get("after")
            out[cle] = list(dict.fromkeys(vus))
    return out


async def lire_societe(c, ident: str) -> dict:
    """Fiche société par Record ID, ou par l'identifiant de l'ancien CRM ; {} si elle n'y est pas."""
    ident = str(ident or "")
    if est_hubspot(ident):                               # une fiche fusionnée renvoie vers la fiche gardée
        return await req(c, "GET", f"/crm/v3/objects/companies/{ident}", ok_404=True, params={"properties": ",".join(PROPS_SOCIETE)})
    if not ident.isdigit():
        return {}
    r = await chercher(c, "companies", [{"propertyName": PROP_ANCIEN_ID, "operator": "EQ", "value": ident}], PROPS_SOCIETE)
    return r[0] if r else {}


def meilleure(fiches: list, domaine: str = "") -> dict:
    """Plusieurs fiches pour une même société : celle au bon domaine, puis celle qui a le plus de contacts."""
    def note(f):
        p = props(f)
        return (bool(domaine) and p.get("domain", "").lower() == domaine.lower(), int(entier(p.get("num_associated_contacts")) or 0),
                bool(p.get("siren")), bool(p.get("domain")))
    return max(fiches, key=note) if fiches else {}


async def resoudre_societe(c, ident: str = "", siren: str = "", domaine: str = "", nom: str = "") -> dict:
    """Identifiant, puis SIREN, puis domaine. Par SIREN ou domaine, le nom doit coller (marques d'un même groupe)."""
    import v3
    if ident and (f := await lire_societe(c, ident)):
        return f
    for propriete, valeur in (("siren", entier(siren).lstrip("0")), ("domain", (domaine or "").lower())):
        if not (valeur and nom):
            continue
        fiches = await chercher(c, "companies", [{"propertyName": propriete, "operator": "EQ", "value": valeur}], PROPS_SOCIETE, 50)
        bonnes = [f for f in fiches if v3.meme_societe_crm(nom, props(f).get("name", ""))]
        if bonnes:
            return meilleure(bonnes, domaine)
    return {}


async def societes_du_nom(c, nom: str) -> list:
    """Fiches du même nom ou presque (règle `meme_societe_crm`)."""
    import v3
    vues, out = set(), []
    for q in dict.fromkeys([nom, v3.norm_nom(nom)]):
        for f in await chercher_texte(c, "companies", q, PROPS_SOCIETE):
            if str(f["id"]) not in vues and v3.meme_societe_crm(nom, props(f).get("name", "")):
                vues.add(str(f["id"]))
                out.append(f)
    return out


async def chercher_societe(c, nom: str, cp: str = "") -> dict:
    """Étape 0 d'un lancement : la société est-elle déjà dans HubSpot ? Doublons : celle qui a un SIREN, puis un site."""
    cands = await societes_du_nom(c, nom)
    if cp:
        cands = [f for f in cands if cp in adresse_de(props(f))] or cands
    if not cands:
        return {}
    import v3
    def note(f):
        p = props(f)
        return (v3.luhn_ok(siren_de(p)), bool(p.get("domain")), int(entier(p.get("num_associated_contacts")) or 0))
    choix = max(cands, key=note)
    p, siren = props(choix), siren_de(props(choix))
    return {"id": str(choix["id"]), "autres_fiches": ", ".join(str(f["id"]) for f in cands if f["id"] != choix["id"]),
            "nom_crm": p.get("name", ""), "siren": siren if v3.luhn_ok(siren) else "",
            "site": p.get("domain") or p.get("website") or p.get("site_web", ""), "adresse": adresse_de(p),
            "base_quali": base_quali_de(p), "doublons": len(cands)}


def contact_outil(f: dict) -> dict:
    """Fiche contact HubSpot → format de l'outil (contacts_crm)."""
    import v3_linkedin as LI
    p = props(f)
    li = p.get("hs_linkedin_url", "").strip()
    if "linkedin.com/in/" in li.lower() and not li.lower().startswith("http"):
        li = "https://" + li
    tel = next((p[k] for k in ("phone", "mobilephone", "telephone_2") if re.search(r"\d{6}", re.sub(r"\D", "", p.get(k, "")))), "")
    poste = p.get("jobtitle", "").strip()
    return {"id": str(f.get("id")), "ancien_id": ancien_id(p), "nom_complet": f"{p.get('firstname', '')} {p.get('lastname', '')}".strip(),
            "fonction": poste, "role": LI.role(poste), "email": p.get("email", "") if "@" in p.get("email", "") else "", "telephone": tel,
            "linkedin": li if "linkedin.com/in/" in li.lower() else "", "statut": "", "detail": ""}


async def contacts_societe(c, societe_id: str) -> list:
    """Contacts associés à la société (Record ID)."""
    ids = (await associations(c, "companies", "contacts", [societe_id])).get(str(societe_id), [])
    fiches = {str(f["id"]): f for f in await lire_lot(c, "contacts", ids, PROPS_CONTACT)}
    return [contact_outil(fiches[i]) for i in ids if i in fiches and props(fiches[i]).get("a_supprimer") != "Oui"]


async def contacts_du_nom(c, nom_complet: str, ressemblance, seuil: float) -> list:
    """Contacts du même nom, chacun avec ses sociétés : {"fiche", "contact", "societes": [(id, nom)]}."""
    fiches = [f for f in await chercher_texte(c, "contacts", nom_complet, PROPS_CONTACT, 20)
              if ressemblance(nom_complet, contact_outil(f)["nom_complet"]) >= seuil]
    if not fiches:
        return []
    liens = await associations(c, "contacts", "companies", [f["id"] for f in fiches])
    noms = {str(s["id"]): props(s).get("name", "") for s in await lire_lot(c, "companies", [i for l in liens.values() for i in l], ["name"])}
    return [{"fiche": f, "contact": contact_outil(f), "societes": [(i, noms.get(i, "")) for i in liens.get(str(f["id"]), [])]} for f in fiches]
