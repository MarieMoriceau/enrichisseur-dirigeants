"""Format des e-mails par domaine (07/12/2026).

Idée : beaucoup de sociétés écrivent toutes leurs adresses de la même façon (prenom.nom@, pnom@…). Quand le format
d'un domaine est sûr, on déduit l'adresse d'un dirigeant au lieu de payer Kaspr. Captain Verify la vérifie ensuite :
« ok » = gardée (source « Format »), sinon elle repart vers Kaspr comme avant.

Référentiel
  • graine : data/referentiel_formats_email.csv (export Pipedrive du 07/12/2026, ~8 550 domaines) ;
  • apprentissages : base Notion « Formats email » (NOTION_FORMATS_DB_ID), car le disque de Render est effacé
    à chaque déploiement. Notion l'emporte sur la graine pour un même domaine.
  • cache en mémoire : REF[domaine] = {votes, nb, exemples, source, page, …}

Règles de confiance (recalculées à chaque apprentissage) :
  FIABLE    ≥ 2 exemples et ≥ 80 % sur le même format
  MIXTE     ≥ 2 exemples et ≥ 50 %
  PLAUSIBLE sinon
Seul un domaine FIABLE produit une adresse.

Jamais d'apprentissage à partir d'une adresse déduite par le format (pas d'auto-renforcement).
Les adresses du CRM d'un domaine déjà dans la graine ne sont pas recomptées (la graine vient de l'ancien CRM, migré dans HubSpot).
"""
import asyncio, csv, json, os, re, unicodedata
from collections import Counter
from datetime import datetime, timezone

import httpx

ACTIF = os.getenv("FORMAT_EMAIL", "1") != "0"                       # FORMAT_EMAIL=0 dans Render : étape coupée
NOTION_KEY = os.getenv("NOTION_API_KEY", "")
FORMATS_DB = os.getenv("NOTION_FORMATS_DB_ID", "").strip()
CHEMIN_CSV = os.path.join(os.path.dirname(os.path.abspath(__file__)), "data", "referentiel_formats_email.csv")

FORMATS = ("prenom.nom", "prenomnom", "prenom_nom", "prenom-nom", "p.nom", "pnom", "nom.prenom", "nomprenom",
           "nom.p", "nomp", "prenom.n", "prenomn", "pn", "prenom", "nom")
COURTS = {"prenom", "nom", "pn"}                                    # risque d'homonyme dans la société

WEBMAILS = {"gmail.com", "googlemail.com", "hotmail.com", "hotmail.fr", "outlook.com", "outlook.fr", "live.com", "live.fr",
            "msn.com", "yahoo.com", "yahoo.fr", "ymail.com", "orange.fr", "wanadoo.fr", "free.fr", "sfr.fr", "neuf.fr",
            "laposte.net", "icloud.com", "me.com", "mac.com", "aol.com", "aol.fr", "gmx.fr", "gmx.com", "protonmail.com",
            "proton.me", "club-internet.fr", "bbox.fr", "numericable.fr", "noos.fr", "cegetel.net", "tiscali.fr"}
GENERIQUES = {"contact", "info", "infos", "rh", "commercial", "hello", "bonjour", "direction", "accueil", "admin", "sales",
              "office", "support", "service", "equipe", "team", "general", "post", "courrier", "secretariat", "agence",
              "compta", "comptabilite", "facturation", "recrutement", "jobs", "job", "careers", "press", "presse",
              "communication", "marketing", "noreply", "no-reply", "reception", "standard"}
# confrères et opérateurs de flex (onglet « Sociétés retirées » de l'extrapolation du 07/12/2026) + nous
EXCLUS = {"equation-sie.com", "equation-sie.fr",
          "6si.fr", "advenis.com", "agenceactifs.com", "alouerbureaux.com", "alvaimmobilier.com", "amundietf.com",
          "bellman.immo", "bnpparibas.com", "bonjour-oscar.com", "cbre.fr", "cocoon-immo.io", "comeandwork.com",
          "creditfoncierimmobilier.fr", "cushwake.com", "dataimmo.fr", "deskeo.fr", "duoimmobilier.fr", "eu.jll.com",
          "evolis.fr", "jll.com", "junot.fr", "la-ruche.net", "latourimmo.com", "nexity.fr", "office-immo.com",
          "rbmg-immo.fr", "realestate.bnpparibas", "savills.fr", "snapdesk.co", "thebureau.fr", "transactionconnect.com",
          "transactionsetcie.com", "utopiaimmobilier.com", "vaneau.fr", "wojo.com"}

CIVILITES = re.compile(r"^(monsieur|madame|mademoiselle|mlle|mme|mr|dr|me|m)\.?\s+", re.I)
PARTICULES = {"de", "du", "des", "la", "le", "d", "van", "von", "der", "den", "da", "di", "del", "dos", "el", "ben", "ibn"}
CRM = ("HubSpot", "Pipedrive")      # « Pipedrive » : adresses apprises avant le passage à HubSpot (22/12/2026)
SOURCES = CRM + ("Kaspr", "Fullenrich", "PhantomBuster")
EXEMPLES_MAX = 40                                                   # adresses gardées par domaine (contre les doublons)

REF: dict = {}                                                      # domaine -> règle
GRAINE: set = set()                                                 # domaines présents dans le CSV
ETAT = {"csv": 0, "notion": 0, "notion_erreur": "", "appris": 0, "sales": set(), "charge": False}


# ───────────────────────── normalisation ─────────────────────────
def ascii_min(x: str) -> str:
    x = unicodedata.normalize("NFKD", str(x or "")).encode("ascii", "ignore").decode().lower()
    return re.sub(r"\s+", " ", x).strip()


def nettoyer_prenom(prenom: str) -> str:
    """'M Denis' → 'Denis', 'Florian, Paul' → 'Florian' (prénoms composés Pappers), comme main.nettoyer_prenom."""
    p = str(prenom or "").split(",")[0].strip()
    while True:
        q = CIVILITES.sub("", p).strip()
        if q == p:
            return p
        p = q


def _mots(x: str) -> list:
    return [m for m in re.split(r"[\s\-'’.]+", ascii_min(x)) if m]


def variantes_prenom(prenom: str) -> list:
    """« Jean-Pierre » → ['jean-pierre', 'jeanpierre', 'jean'] ; la première est celle qu'on écrit."""
    m = _mots(nettoyer_prenom(prenom))
    if not m:
        return []
    v = ["-".join(m), "".join(m)] + ([m[0]] if len(m) > 1 else [])
    return list(dict.fromkeys(re.sub(r"[^a-z\-]", "", x) for x in v if x))


def variantes_nom(nom: str) -> list:
    """« de la Tour » → ['delatour', 'de-la-tour', 'tour'] ; « Marty-Debat » → ['martydebat', 'marty-debat', 'marty'].
    La première est celle qu'on écrit (usage le plus courant dans le référentiel)."""
    m = _mots(nom)
    if not m:
        return []
    v = ["".join(m), "-".join(m)]
    sans_part = [x for x in m if x not in PARTICULES]
    if sans_part and sans_part != m:
        v += ["".join(sans_part)]
    if len(sans_part) > 1:
        v += [sans_part[0]]
    return list(dict.fromkeys(re.sub(r"[^a-z\-]", "", x) for x in v if x))


def compose(fmt: str, p: str, n: str) -> str:
    pi, ni = p[:1], n.replace("-", "")[:1]
    return {"prenom.nom": f"{p}.{n}", "prenomnom": f"{p}{n}", "prenom_nom": f"{p}_{n}", "prenom-nom": f"{p}-{n}",
            "p.nom": f"{pi}.{n}", "pnom": f"{pi}{n}", "nom.prenom": f"{n}.{p}", "nomprenom": f"{n}{p}",
            "nom.p": f"{n}.{pi}", "nomp": f"{n}{pi}", "prenom.n": f"{p}.{ni}", "prenomn": f"{p}{ni}",
            "pn": f"{pi}{ni}", "prenom": p, "nom": n}[fmt]


def compose_nom_complet(nom_complet: str) -> list:
    """« Jean Pierre Martin » sans découpage connu → [(prénom, nom)] possibles."""
    m = str(nom_complet or "").split()
    m = [x for x in m if not CIVILITES.match(x + " ")] if len(m) > 2 else m
    return [(" ".join(m[:i]), " ".join(m[i:])) for i in range(1, len(m))] if len(m) > 1 else []


def formats_de(local: str, prenom: str, nom: str) -> list:
    """Formats qui reconstruisent exactement la partie locale de l'adresse."""
    local = ascii_min(local)
    out = []
    for f in FORMATS:
        if any(compose(f, p, n) == local for p in variantes_prenom(prenom) for n in variantes_nom(nom)):
            out.append(f)
    # « pn » et « prenom » ne prouvent rien quand ils tombent sur 1-2 lettres partagées par d'autres formats
    return [f for f in out if not (len(local) <= 2 and f != "pn")]


def compose_complexe(prenom: str, nom: str) -> bool:
    return len(_mots(nettoyer_prenom(prenom))) > 1 or len(_mots(nom)) > 1


def domaine_email(email: str) -> str:
    return str(email or "").strip().lower().rsplit("@", 1)[-1] if "@" in str(email or "") else ""


def domaine_propre(d: str) -> str:
    d = str(d or "").strip().lower()
    d = re.sub(r"^https?://", "", d).split("/")[0].split("?")[0]
    return d[4:] if d.startswith("www.") else d


def exclu(dom: str) -> bool:
    return not dom or dom in WEBMAILS or dom in EXCLUS or "equation-sie" in dom or "." not in dom


# ───────────────────────── règle d'un domaine ─────────────────────────
def confiance(nb: int, coherence: float) -> str:
    if nb >= 2 and coherence >= 0.8:
        return "FIABLE"
    if nb >= 2 and coherence >= 0.5:
        return "MIXTE"
    return "PLAUSIBLE"


def regle(dom: str) -> dict | None:
    """{domaine, format, nb, coherence, confiance, exemples, source} ou None."""
    e = REF.get(domaine_propre(dom))
    if not e or not e["votes"] or e["nb"] <= 0:
        return None
    fmt, v = max(((f, v) for f, v in e["votes"].items() if f in FORMATS), key=lambda t: t[1], default=("", 0))
    if not fmt:
        return None
    coh = round(min(v / e["nb"], 1.0), 2)
    return {"domaine": domaine_propre(dom), "format": fmt, "nb": e["nb"], "coherence": coh,
            "confiance": confiance(e["nb"], coh), "exemples": e["exemples"][:5], "source": e["source"]}


def deviner(prenom: str, nom: str, domaine: str) -> dict | None:
    """{email, format, confiance, alerte} si le domaine est FIABLE, sinon None."""
    dom = domaine_propre(domaine)
    if exclu(dom):
        return None
    r = regle(dom)
    ps, ns = variantes_prenom(prenom), variantes_nom(nom)
    if not r or r["confiance"] != "FIABLE" or not ps:
        return None
    if not ns and r["format"] != "prenom":
        return None
    local = compose(r["format"], ps[0], ns[0] if ns else "")
    if not re.fullmatch(r"[a-z0-9][a-z0-9._\-]*", local or ""):
        return None
    alertes = (["nom composé"] if compose_complexe(prenom, nom) else []) + \
              (["format court (risque homonyme)"] if r["format"] in COURTS else [])
    return {"email": f"{local}@{dom}", "format": r["format"], "confiance": r["confiance"], "alerte": ", ".join(alertes)}


# ───────────────────────── apprentissage ─────────────────────────
def apprendre(email: str, prenom: str, nom: str, source: str) -> str:
    """Compte une adresse nominative connue. Renvoie le(s) format(s) reconnu(s) ou "" (ignorée).
    Synchrone et sans réseau : l'écriture Notion se fait plus tard (enregistrer())."""
    email = str(email or "").strip().lower()
    if "@" not in email or source == "Format":
        return ""
    local, dom = email.rsplit("@", 1)
    dom = domaine_propre(dom)
    if exclu(dom) or local in GENERIQUES or any(local.startswith(g + ".") or local.startswith(g + "-") for g in GENERIQUES):
        return ""
    e = REF.get(dom)
    if e and email in e["exemples"]:
        return ""                                                   # déjà comptée
    if source in CRM and dom in GRAINE:
        return ""                                                   # la graine vient déjà du CRM
    fmts = formats_de(local, prenom, nom)
    if not fmts:
        return ""
    if not e:
        e = REF[dom] = {"votes": Counter(), "nb": 0, "exemples": [], "source": source, "page": "", "sources": set()}
    for f in fmts:
        e["votes"][f] += 1
    e["nb"] += 1
    e["exemples"] = ([email] + e["exemples"])[:EXEMPLES_MAX]
    e.setdefault("sources", set()).add(source)
    e["source"] = source if e["source"] == "CSV" else e["source"]
    e["sale"] = True
    ETAT["sales"].add(dom)
    ETAT["appris"] += 1
    return ", ".join(fmts)


def apprendre_nom_complet(email: str, nom_complet: str, source: str) -> str:
    """Contacts du CRM : seul le nom complet est connu ; on essaie chaque découpage prénom / nom."""
    for p, n in compose_nom_complet(nom_complet):
        if formats_de(str(email or "").split("@")[0], p, n):
            return apprendre(email, p, n, source)
    return ""


# ───────────────────────── chargement (CSV + Notion) ─────────────────────────
def charger_csv(chemin: str = CHEMIN_CSV) -> int:
    n = 0
    try:
        with open(chemin, encoding="utf-8") as f:
            for l in csv.DictReader(f):
                dom = domaine_propre(l.get("domaine"))
                fmt = (l.get("format") or "").strip()
                if exclu(dom) or fmt not in FORMATS:
                    continue
                nb = int(float(l.get("nb_mails_connus") or 0))
                coh = float(l.get("coherence") or 0)
                bons = max(1, round(nb * coh)) if nb else 0
                votes = Counter({fmt: bons})
                if nb - bons > 0:
                    votes["?"] = nb - bons                          # autres formats, non détaillés dans la graine
                REF[dom] = {"votes": votes, "nb": nb, "exemples": [], "source": "CSV", "page": "", "sources": set()}
                GRAINE.add(dom)
                n += 1
    except FileNotFoundError:
        print(f"[FORMAT] référentiel absent : {chemin}")
    ETAT["csv"] = n
    return n


def _txt(p: dict, nom: str) -> str:
    v = p.get(nom) or {}
    t = v.get("type")
    if t in ("title", "rich_text"):
        return "".join(x.get("plain_text", "") for x in v.get(t) or [])
    if t == "select":
        return (v.get("select") or {}).get("name", "")
    if t == "number":
        return "" if v.get("number") is None else str(v["number"])
    return ""


def _h() -> dict:
    return {"Authorization": f"Bearer {NOTION_KEY}", "Notion-Version": "2022-06-28", "Content-Type": "application/json"}


async def charger_notion() -> int:
    """Lit la base « Formats email » ; une fiche Notion remplace la ligne de la graine."""
    if not (NOTION_KEY and FORMATS_DB):
        ETAT["notion_erreur"] = "NOTION_FORMATS_DB_ID absente : apprentissages gardés en mémoire seulement"
        return 0
    import notion_debit as ND
    n, curseur = 0, None
    async with httpx.AsyncClient(timeout=30) as c:
        while True:
            corps = {"page_size": 100} | ({"start_cursor": curseur} if curseur else {})
            r = await ND.requete(c, "POST", f"https://api.notion.com/v1/databases/{FORMATS_DB}/query", headers=_h(), json=corps)
            if r.status_code != 200:
                ETAT["notion_erreur"] = f"base « Formats email » illisible ({r.status_code}) : connecter l'intégration Notion à la base"
                print(f"[FORMAT] {ETAT['notion_erreur']} {r.text[:200]}")
                return n
            j = r.json()
            for pg in j.get("results", []):
                p = pg["properties"]
                dom = domaine_propre(_txt(p, "Domaine"))
                if exclu(dom):
                    continue
                try:
                    votes = Counter({k: int(v) for k, v in json.loads(_txt(p, "Votes") or "{}").items()})
                except (ValueError, AttributeError):
                    votes = Counter()
                nb = int(float(_txt(p, "Nb exemples") or 0))
                if not votes and _txt(p, "Format") in FORMATS and nb:
                    votes = Counter({_txt(p, "Format"): nb})
                exemples = [x.strip() for x in _txt(p, "Exemples").split(",") if "@" in x]
                REF[dom] = {"votes": votes, "nb": nb, "exemples": exemples, "source": _txt(p, "Source") or "Notion",
                            "page": pg["id"], "sources": set()}
                n += 1
            if not j.get("has_more"):
                break
            curseur = j.get("next_cursor")
    ETAT["notion"], ETAT["notion_erreur"] = n, ""
    return n


async def charger():
    """Au démarrage du serveur : graine puis Notion (Notion prioritaire)."""
    if not ETAT["charge"]:
        charger_csv()
        ETAT["charge"] = True
    try:
        await charger_notion()
    except Exception as e:
        ETAT["notion_erreur"] = f"lecture Notion en échec : {e}"
        print(f"[FORMAT] {ETAT['notion_erreur']}")


def _props(dom: str) -> dict:
    e, r = REF[dom], regle(dom) or {}
    txt = lambda s: [{"text": {"content": s[:1900]}}]
    src = e["source"] if e["source"] in SOURCES else next(iter(e.get("sources") or []), "HubSpot")
    return {"Domaine": {"title": txt(dom)},
            "Format": {"select": {"name": r["format"]} if r.get("format") else None},
            "Confiance": {"select": {"name": r["confiance"]} if r.get("confiance") else None},
            "Nb exemples": {"number": e["nb"]},
            "Cohérence": {"number": r.get("coherence")},
            "Votes": {"rich_text": txt(json.dumps(dict(e["votes"]), ensure_ascii=False))},
            "Exemples": {"rich_text": txt(", ".join(e["exemples"]))},
            "Source": {"select": {"name": src}},
            "Mis à jour": {"date": {"start": datetime.now(timezone.utc).date().isoformat()}}}


async def enregistrer(journal=lambda m: None) -> int:
    """Écrit dans Notion les domaines appris depuis le dernier passage. Jamais bloquant : erreurs journalisées."""
    sales = [d for d in list(ETAT["sales"]) if d in REF]
    ETAT["sales"].clear()
    if not (sales and NOTION_KEY and FORMATS_DB):
        return 0
    import notion_debit as ND
    ok = 0
    async with httpx.AsyncClient(timeout=30) as c:
        for dom in sales:
            try:
                e = REF[dom]
                if e.get("page"):
                    r = await ND.requete(c, "PATCH", f"https://api.notion.com/v1/pages/{e['page']}", headers=_h(),
                                         json={"properties": _props(dom)})
                else:
                    r = await ND.requete(c, "POST", "https://api.notion.com/v1/pages", headers=_h(),
                                         json={"parent": {"database_id": FORMATS_DB}, "properties": _props(dom)})
                    if r.status_code == 200:
                        e["page"] = r.json().get("id", "")
                if r.status_code == 200:
                    ok += 1
                    e["sale"] = False
                else:
                    print(f"[FORMAT] Notion {dom} : {r.status_code} {r.text[:200]}")
            except Exception as ex:
                print(f"[FORMAT] Notion {dom} : {ex}")
    if ok:
        journal(f"formats d'e-mail : {ok} domaines mis à jour dans Notion")
    return ok


def enregistrer_plus_tard(journal=lambda m: None):
    """Lance l'écriture Notion en tâche de fond (le run n'attend pas)."""
    if ETAT["sales"]:
        try:
            asyncio.get_running_loop().create_task(enregistrer(journal))
        except RuntimeError:
            pass


def stats() -> dict:
    par = Counter()
    for dom in REF:
        r = regle(dom)
        par[r["confiance"] if r else "vide"] += 1
    return {"actif": ACTIF, "domaines": len(REF), "par_confiance": dict(par), "graine_csv": ETAT["csv"],
            "lus_dans_notion": ETAT["notion"], "appris_depuis_demarrage": ETAT["appris"],
            "en_attente_notion": len(ETAT["sales"]), "notion": ETAT["notion_erreur"] or ("ok" if FORMATS_DB else "")}


charger_csv()
ETAT["charge"] = True
