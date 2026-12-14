"""
Enrichisseur v3 — suivi des lancements
  • chaque lancement est noté dans la base Notion « Enrichisseur Dirigeants — Runs » (celle de l'ancien outil),
    avec l'Excel joint à la fin : c'est l'historique affiché dans l'outil
  • l'Excel est aussi envoyé par mail à la personne qui a lancé (SMTP OVH, comme l'ancien outil)
  • tant qu'un lancement tourne, le service se réveille lui-même : on peut fermer l'onglet
"""
import asyncio, os, re, smtplib, time
from datetime import datetime, timezone
from email import encoders
from email.mime.base import MIMEBase
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

import httpx

import notion_debit as DEBIT

NOTION_KEY = os.getenv("NOTION_API_KEY", "")
NOTION_DB = "0631870b-4265-4ccf-8284-d62d0633acdb"
SMTP_HOST = os.getenv("SMTP_HOST", "pro2.mail.ovh.net")
SMTP_PORT = int(os.getenv("SMTP_PORT", "587"))
SMTP_USER = os.getenv("SMTP_USER", "")
SMTP_PASS = os.getenv("SMTP_PASS", "")
URL_PUBLIQUE = os.getenv("RENDER_EXTERNAL_URL", "")   # fournie automatiquement par Render
XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
RE_MAIL = re.compile(r"^[\w.+\-']+@[\w\-]+(\.[\w\-]+)+$")
LIBELLES = {"siren": "SIREN et statut", "societes": "Sociétés", "dirigeants": "Sociétés + dirigeants", "tout": "Tout"}


async def _n(c, methode, url, **kw):
    """Requête Notion cadencée (débit partagé par tout le serveur)."""
    return await DEBIT.requete(c, methode, url, **kw)


def _h(json_=True):
    h = {"Authorization": f"Bearer {NOTION_KEY}", "Notion-Version": "2022-06-28"}
    if json_:
        h["Content-Type"] = "application/json"
    return h


def mails_valides(texte: str) -> list:
    return [m for m in re.split(r"[\s,;]+", texte or "") if RE_MAIL.match(m)]


def _txt(v):
    return {"rich_text": [{"text": {"content": str(v)[:2000]}}]}


# ───────────────────────── Notion ─────────────────────────
async def notion_creer(job: dict) -> str:
    if not NOTION_KEY:
        return ""
    props = {
        "Nom": {"title": [{"text": {"content": job["nom"][:100]}}]},
        "Statut": {"select": {"name": "EN_COURS"}},
        "Phases": _txt(f"v3 · {LIBELLES.get(job['perimetre'], job['perimetre'])}"),
        "Run ID": _txt(job["id"]),
        "Emails destinataires": _txt(", ".join(job.get("mails", []))),
        "Démarré le": {"date": {"start": datetime.now(timezone.utc).isoformat(timespec="seconds")}},
        "Nb sociétés": {"number": job["total"]},
        "Nb LinkedIn": {"number": 0},                   # fixé juste après, une fois la mémoire et le quota passés
        "Origine": {"select": {"name": ORIGINE_NOTION[job.get("origine", "negos")]}},
    }
    try:
        async with httpx.AsyncClient(timeout=15) as c:
            r = await _n(c, "POST", "https://api.notion.com/v1/pages", headers=_h(),
                             json={"parent": {"database_id": NOTION_DB}, "properties": props})
            if r.status_code == 200:
                return r.json()["id"]
            print(f"[V3 SUIVI] Notion création {r.status_code} {r.text[:200]}")
    except Exception as e:
        print(f"[V3 SUIVI] Notion création : {e}")
    return ""


async def notion_finir(job: dict, excel: bytes | None, nom_fichier: str):
    pid = job.get("notion_id")
    if not NOTION_KEY or not pid:
        return
    res = job["resultats"]
    statut = {"terminé": "TERMINE", "arrêté": "ARRETE", "interrompu": "INTERROMPU"}.get(job["etat"], "ERREUR")
    props = {
        "Statut": {"select": {"name": statut}},
        "Nb sociétés": {"number": len(res)},
        "Nb contacts": {"number": sum(len(r.get("dirigeants", [])) for r in res)},
        "Nb emails": {"number": sum(1 for r in res for d in r.get("dirigeants", []) if d.get("email"))},
        "Durée (min)": {"number": round(((job["fin"] or time.time()) - job["debut"]) / 60, 1)},
        "Nb LinkedIn": {"number": job.get("li_utilise", 0)},   # la réservation du départ est remplacée par l'usage réel
        "Terminé le": {"date": {"start": datetime.now(timezone.utc).isoformat(timespec="seconds")}},
        "Motif d'arrêt": _txt(job.get("motif_texte", "")),
        "Reliquat reporté": {"number": job.get("reliquat", 0)},
    }
    if job.get("erreur"):
        props["Erreur"] = _txt(job["erreur"])
    try:
        async with httpx.AsyncClient(timeout=60) as c:
            if excel:
                r1 = await _n(c, "POST", "https://api.notion.com/v1/file_uploads", headers=_h(),
                                  json={"filename": nom_fichier, "content_type": XLSX})
                fid = r1.json().get("id") if r1.status_code == 200 else None
                if fid:
                    r2 = await _n(c, "POST", f"https://api.notion.com/v1/file_uploads/{fid}/send", headers=_h(False),
                                      files={"file": (nom_fichier, excel, XLSX)})
                    if r2.status_code == 200:
                        props["Fichier Excel"] = {"files": [{"name": nom_fichier, "type": "file_upload",
                                                             "file_upload": {"id": fid}}]}
                    else:
                        print(f"[V3 SUIVI] Notion envoi fichier {r2.status_code} {r2.text[:200]}")
                else:
                    print(f"[V3 SUIVI] Notion upload {r1.status_code} {r1.text[:200]}")
            r = await _n(c, "PATCH", f"https://api.notion.com/v1/pages/{pid}", headers=_h(), json={"properties": props})
            if r.status_code != 200:
                print(f"[V3 SUIVI] Notion fin {r.status_code} {r.text[:200]}")
    except Exception as e:
        print(f"[V3 SUIVI] Notion fin : {e}")


def _val(p: dict, nom: str):
    x = p.get(nom) or {}
    t = x.get("type")
    if t in ("title", "rich_text"):
        return "".join(b.get("plain_text", "") for b in x[t])
    if t == "select":
        return (x["select"] or {}).get("name", "")
    if t == "number":
        return x["number"]
    if t == "date":
        return (x["date"] or {}).get("start", "")
    if t == "files":
        return bool(x["files"])
    return ""


async def historique(jobs: dict, n: int = 40) -> list:
    if not NOTION_KEY:
        return []
    async with httpx.AsyncClient(timeout=15) as c:
        r = await _n(c, "POST", f"https://api.notion.com/v1/databases/{NOTION_DB}/query", headers=_h(), json={
            "filter": {"property": "Phases", "rich_text": {"starts_with": "v3"}},
            "sorts": [{"timestamp": "created_time", "direction": "descending"}], "page_size": n})
        if r.status_code != 200:
            print(f"[V3 SUIVI] Notion historique {r.status_code} {r.text[:200]}")
            return []
        out = []
        for pg in r.json().get("results", []):
            p = pg["properties"]
            rid, statut = _val(p, "Run ID"), _val(p, "Statut")
            if statut == "EN_COURS" and rid not in jobs:
                # le service a redémarré pendant ce lancement : il ne reprendra pas
                statut = "ERREUR"
                await _n(c, "PATCH", f"https://api.notion.com/v1/pages/{pg['id']}", headers=_h(), json={"properties": {
                    "Statut": {"select": {"name": "ERREUR"}},
                    "Erreur": _txt("Interrompu : le service a redémarré pendant le traitement")}})
            out.append({"page": pg["id"], "job": rid, "nom": _val(p, "Nom"), "statut": statut,
                        "perimetre": _val(p, "Phases").replace("v3 · ", ""), "par": _val(p, "Emails destinataires"),
                        "debut": _val(p, "Démarré le"), "societes": _val(p, "Nb sociétés"),
                        "dirigeants": _val(p, "Nb contacts"), "emails": _val(p, "Nb emails"),
                        "duree": _val(p, "Durée (min)"), "fichier": _val(p, "Fichier Excel"),
                        "en_memoire": rid in jobs})
        return out


async def url_fichier(page_id: str) -> str:
    """Lien de téléchargement frais (Notion ne donne que des liens valables 1 heure)."""
    async with httpx.AsyncClient(timeout=15) as c:
        r = await _n(c, "GET", f"https://api.notion.com/v1/pages/{page_id}", headers=_h())
        if r.status_code != 200:
            return ""
        fs = r.json()["properties"].get("Fichier Excel", {}).get("files", [])
        if not fs:
            return ""
        f = fs[0]
        return (f.get("file") or f.get("external") or {}).get("url", "")


# ───────────────────────── mail ─────────────────────────
def _envoyer(dest: list, sujet: str, corps: str, excel: bytes | None, nom_fichier: str):
    msg = MIMEMultipart()
    msg["From"] = SMTP_USER
    msg["To"] = ", ".join(dest)
    msg["Subject"] = sujet
    msg.attach(MIMEText(corps, "plain", "utf-8"))
    if excel:
        part = MIMEBase("application", "vnd.openxmlformats-officedocument.spreadsheetml.sheet")
        part.set_payload(excel)
        encoders.encode_base64(part)
        part.add_header("Content-Disposition", f'attachment; filename="{nom_fichier}"')
        msg.attach(part)
    with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=30) as s:
        s.starttls()
        s.login(SMTP_USER, SMTP_PASS)
        s.sendmail(SMTP_USER, dest, msg.as_string())


COPIE_COMPLETE = mails_valides(os.getenv("COPIE_FICHIER_COMPLET", "mmoriceau@equation-sie.com"))


async def envoyer_resultat(job: dict, excel: bytes | None, nom_fichier: str, excel_nego: bytes | None = None, nom_nego: str = ""):
    """Le négo reçoit la version courte (contacts et e-mails) quand il y a des dirigeants ;
    l'adresse COPIE_FICHIER_COMPLET (Marie) reçoit toujours le fichier complet."""
    dest = job.get("mails") or []
    if not SMTP_USER or not SMTP_PASS:
        return
    res = job["resultats"]
    etat = {"terminé": "est terminé", "arrêté": "a été arrêté avant la fin"}.get(job["etat"], "s'est interrompu sur une erreur")
    base = (os.getenv("RENDER_EXTERNAL_URL", "") or "https://enrichisseur-dirigeants.onrender.com").rstrip("/")
    a_valider = job["perimetre"] in ("dirigeants", "tout") and bool(res)
    LIEN = {"negos": f"À valider ici (vos sociétés et leurs contacts) : {base}/v3/validation",
            "admin": f"À valider ici (écran administrateurs) : {base}/v3/validation"}

    def corps(version, ecran="negos"):
        l = ["Bonjour,", "", f"L'enrichissement « {job['nom']} » {etat}."]
        if a_valider:                                  # la validation passe avant l'Excel
            l += ["", LIEN[ecran]]
        l += ["",
             f"Choix : {LIBELLES.get(job['perimetre'], job['perimetre'])}",
             f"Sociétés : {len(res)}" + (f" (dont {job['nb_memoire']} reprises de la mémoire, sans nouvelle recherche)" if job.get("nb_memoire") else "")]
        if job["perimetre"] in ("dirigeants", "tout"):
            l.append(f"Dirigeants : {sum(len(r.get('dirigeants', [])) for r in res)}")
        if job["perimetre"] == "tout":
            l.append(f"E-mails : {sum(1 for r in res for d in r.get('dirigeants', []) if d.get('email'))}")
        if job.get("report"):
            l += ["", job["report"]]
        if job.get("erreur"):
            l += ["", f"Erreur : {job['erreur']}"]
        l += ["", ("Pour mémoire, " + version[0].lower() + version[1:]) if a_valider else version,
              "Rien n'a été modifié dans Pipedrive ni dans HubSpot.", "", "L'enrichisseur v3"]
        return "\n".join(l)
    def corps_nego():
        """Mail des négos : court, sans jargon, le lien de validation d'abord ; l'Excel n'est plus joint (lien discret)."""
        titre = {"terminé": "est prête", "arrêté": "a été arrêtée avant la fin"}.get(job["etat"], "s'est arrêtée sur une erreur")
        n_dir = sum(len(r.get("dirigeants", [])) for r in res)
        n_mail = sum(1 for r in res for d in r.get("dirigeants", []) if d.get("email"))
        l = ["Bonjour,", "", f"Votre liste « {job['nom']} » {titre}."]
        if res:
            ligne = f"{len(res)} sociétés"
            if job["perimetre"] in ("dirigeants", "tout"):
                ligne += f", {n_dir} dirigeants trouvés" + (f", dont {n_mail} avec un e-mail" if job["perimetre"] == "tout" else "")
            l += ["", ligne + "."]
        if a_valider:
            l += ["", f"Validez vos sociétés et leurs contacts ici : {base}/v3/validation"]
        if job.get("report_simple"):
            l += ["", job["report_simple"]]
        if job.get("erreur"):
            l += ["", "Relancez la liste. Si ça recommence, prévenez Marie."]
        if a_valider and job.get("notion_id"):
            l += ["", f"Si besoin, l'Excel est ici : {base}/v3/historique/{job['notion_id']}/excel"]
        elif res:
            l += ["", "Le résultat est dans l'Excel joint."]
        l += ["", "L'enrichisseur"]
        return "\n".join(l)

    envois = []
    if dest and job.get("origine", "negos") == "negos":
        envois.append((dest, "Votre liste est prête" if job["etat"] == "terminé" else "Votre liste", corps_nego(),
                       None if a_valider else excel, "" if a_valider else nom_fichier))
        complets = [m for m in COPIE_COMPLETE if m.lower() not in {d.lower() for d in dest}]
    elif dest and excel_nego:
        envois.append((dest, "Vos contacts", corps("En pièce jointe : les dirigeants et leurs e-mails."), excel_nego, nom_nego))
        complets = [m for m in COPIE_COMPLETE if m.lower() not in {d.lower() for d in dest}]
        # si la personne qui lance est aussi le destinataire du complet, elle reçoit les deux fichiers
        if any(m.lower() in {d.lower() for d in dest} for m in COPIE_COMPLETE):
            envois.append(([m for m in COPIE_COMPLETE if m.lower() in {d.lower() for d in dest}], "Fichier complet",
                           corps("En pièce jointe : le fichier complet (sociétés, adresses, effectifs, dirigeants).", "admin"), excel, nom_fichier))
    else:
        envois.append((dest, "Enrichissement terminé", corps("L'Excel est en pièce jointe. Il reste aussi dans l'outil, rubrique « Lancements précédents »."), excel, nom_fichier))
        complets = [m for m in COPIE_COMPLETE if m.lower() not in {d.lower() for d in dest}]
    if complets and excel:
        par = ", ".join(dest) or "un utilisateur"
        envois.append((complets, "Copie du fichier complet", corps(f"Copie du fichier complet, lancement fait par {par}.", "admin"), excel, nom_fichier))
    for qui, sujet, texte, fichier, nom in envois:
        if not qui:
            continue
        try:
            await asyncio.to_thread(_envoyer, qui, f"{sujet} : {job['nom']}", texte, fichier, nom)
            job.setdefault("journal", []).append(f"{sujet} envoyé à {', '.join(qui)}")
        except Exception as e:
            job.setdefault("journal", []).append(f"envoi du mail impossible ({', '.join(qui)}) : {e}")
            print(f"[V3 SUIVI] mail : {e}")


# ───────────────────────── rester éveillé ─────────────────────────
async def rester_eveille(jobs: dict):
    """Render (offre gratuite) endort le service après 15 min sans visite.
    Tant qu'un lancement tourne, on se rend visite à soi-même toutes les 4 minutes."""
    global _EVEIL
    if not URL_PUBLIQUE or _EVEIL:
        return
    _EVEIL = True
    try:
        async with httpx.AsyncClient(timeout=20) as c:
            while any(j["etat"] == "en cours" for j in jobs.values()):
                await asyncio.sleep(240)
                try:
                    await c.get(URL_PUBLIQUE.rstrip("/") + "/v3/config")
                except Exception:
                    pass
    finally:
        _EVEIL = False


_EVEIL = False


# ───────────────────────── quota LinkedIn par jour ─────────────────────────
import json
from datetime import timedelta
from zoneinfo import ZoneInfo

PARIS = ZoneInfo("Europe/Paris")
QUOTA_JOUR = int(os.getenv("QUOTA_LINKEDIN_JOUR", "150"))   # sociétés passées par LinkedIn par jour, tous négos confondus
# 14/12 : LinkedIn tique à 150/jour sur le profil de Marie → le compte « automatisations » est limité à part
QUOTA_AUTOMATISATIONS = int(os.getenv("QUOTA_LINKEDIN_AUTOMATISATIONS", "75"))


def quota_compte(c: str) -> int:
    """Quota du jour d'un compte LinkedIn : « outils » (automatisations, profil de Marie) = 75 ; « negos » ou compte
    unique = QUOTA_JOUR (150)."""
    return QUOTA_AUTOMATISATIONS if c == "outils" else QUOTA_JOUR
CRON_SECRET = os.getenv("CRON_SECRET", "")
ORIGINE_NOTION = {"negos": "Négos", "outils": "Outils"}


def _jour(d) -> tuple:
    debut = datetime(d.year, d.month, d.day, tzinfo=PARIS)
    return debut, debut + timedelta(days=1)


async def utilise_le(d, origine: str = "", exclure: set | None = None) -> int:
    """Sociétés passées (ou programmées) par LinkedIn le jour d, d'après la base Notion des lancements.
    origine « outils » ou « negos » : seulement ces lancements-là (sans origine renseignée = négos).
    Une liste SUSPENDU ne compte pas : elle ne partira pas ce jour-là (avant le 19/11, elle bloquait le quota du jour
    et repoussait toute relance derrière la dernière suite suspendue). `exclure` : pages Notion à ne pas compter."""
    if not NOTION_KEY:
        return 0
    exclure = {x.replace("-", "") for x in (exclure or set())}
    debut, fin = _jour(d)
    total, curseur = 0, None
    async with httpx.AsyncClient(timeout=15) as c:
        while True:
            corps = {"filter": {"and": [
                {"property": "Phases", "rich_text": {"starts_with": "v3"}},
                {"property": "Phases", "rich_text": {"does_not_contain": LIBELLES["siren"]}},
                {"property": "Démarré le", "date": {"on_or_after": debut.isoformat()}},
                {"property": "Démarré le", "date": {"before": fin.isoformat()}},
                {"property": "Statut", "select": {"does_not_equal": "ARRETE"}},
                {"property": "Statut", "select": {"does_not_equal": "SUSPENDU"}}]
                + ([{"property": "Origine", "select": {"equals": "Outils"}}] if origine == "outils" else
                   [{"property": "Origine", "select": {"does_not_equal": "Outils"}}] if origine == "negos" else [])},
                "page_size": 100}
            if curseur:
                corps["start_cursor"] = curseur
            r = await _n(c, "POST", f"https://api.notion.com/v1/databases/{NOTION_DB}/query", headers=_h(), json=corps)
            if r.status_code != 200:
                print(f"[V3 QUOTA] Notion {r.status_code} {r.text[:200]}")
                return total
            j = r.json()
            for p in j.get("results", []):
                if p.get("id", "").replace("-", "") in exclure:
                    continue
                nl = _val(p["properties"], "Nb LinkedIn")
                n = int(nl if nl is not None and nl != "" else (_val(p["properties"], "Nb sociétés") or 0))
                if _val(p["properties"], "Statut") in ("EN_ATTENTE", "EN_COURS"):
                    n = min(n, quota_compte(origine or "unique"))   # une liste plus grosse que le quota ne fait que le quota ce jour-là
                total += n
            if not j.get("has_more"):
                return total
            curseur = j.get("next_cursor")


def _filtre_compte(c: str) -> str:
    """Filtre d'origine pour compter le quota d'un compte : « outils », « negos », ou tout (compte unique)."""
    return "" if c == "unique" else c


async def utilise_compte(d, c: str, exclure: set | None = None) -> int:
    return await utilise_le(d, _filtre_compte(c), exclure)


async def listes_programmees(origine: str) -> list:
    """Listes EN_ATTENTE ou SUSPENDU d'une origine, dans l'ordre de départ prévu :
    [{page, nom, statut, depart, nb, erreur}]."""
    if not NOTION_KEY:
        return []
    out, curseur = [], None
    async with httpx.AsyncClient(timeout=30) as c:
        while True:
            corps = {"filter": {"and": [
                {"property": "Phases", "rich_text": {"starts_with": "v3"}},
                {"or": [{"property": "Statut", "select": {"equals": "EN_ATTENTE"}},
                        {"property": "Statut", "select": {"equals": "SUSPENDU"}}]},
                {"property": "Origine", "select": {"equals": "Outils"}} if origine == "outils" else
                {"property": "Origine", "select": {"does_not_equal": "Outils"}}]},
                "sorts": [{"property": "Démarré le", "direction": "ascending"}], "page_size": 100}
            if curseur:
                corps["start_cursor"] = curseur
            r = await _n(c, "POST", f"https://api.notion.com/v1/databases/{NOTION_DB}/query", headers=_h(), json=corps)
            if r.status_code != 200:
                raise RuntimeError(f"listes programmées illisibles (Notion {r.status_code})")
            j = r.json()
            for pg in j.get("results", []):
                p = pg["properties"]
                siren = LIBELLES["siren"] in (_val(p, "Phases") or "")
                out.append({"page": pg["id"], "nom": _val(p, "Nom"), "statut": _val(p, "Statut"), "depart": _val(p, "Démarré le"),
                            "nb": 0 if siren else int(_val(p, "Nb sociétés") or 0), "erreur": _val(p, "Erreur")})
            if not j.get("has_more"):
                return out
            curseur = j.get("next_cursor")


async def replanifier(listes: list, origine: str, des_demain: bool = False) -> list:
    """Nouveau départ de chaque liste, dans l'ordre reçu : le premier jour (à partir d'aujourd'hui, ou de demain avec
    des_demain) où elle tient entière dans le quota du compte. Aujourd'hui = tout de suite ; les jours suivants = heure
    de reprise. Jamais avant le jour de la liste précédente : l'ordre est gardé.
    Liste plus grosse que le quota (150 sociétés sur un quota de 75) : elle part un jour libre et garde les jours
    suivants pour sa suite (reportée automatiquement au lancement) ; la liste d'après part ensuite."""
    import v3_planning as PLAN
    c = PLAN.compte(origine)
    q = quota_compte(c)
    exclure = {x["page"] for x in listes}
    maintenant = PLAN.maintenant().astimezone(PARIS)
    jours = [maintenant] + [PLAN.reprise_du(maintenant + timedelta(days=i)) for i in range(1, 120)]
    pris = {}
    plan, debut = [], (1 if des_demain else 0)

    async def charge(i):
        if i not in pris:
            pris[i] = await utilise_compte(jours[i], c, exclure)
        return pris[i]

    for x in listes:
        for i, d in enumerate(jours):
            if i < debut:
                continue
            nb_jours = -(-x["nb"] // q) if x["nb"] > q else 1
            if i + nb_jours > len(jours):
                break
            if nb_jours == 1 and await charge(i) + x["nb"] <= q or \
               nb_jours > 1 and all([await charge(j) == 0 for j in range(i, i + nb_jours)]):
                reste = x["nb"]
                for j in range(i, i + nb_jours):
                    part = min(reste, q - pris[j])
                    pris[j] += part
                    reste -= part
                debut = i + nb_jours - 1
                plan.append(x | {"nouveau_depart": d.isoformat(timespec="minutes"), "jours": nb_jours})
                break
        else:
            plan.append(x | {"nouveau_depart": ""})
    return plan


async def quota_du_jour() -> dict:
    """Quota du jour, par compte LinkedIn (150 chacun) ; un seul compte = quota partagé."""
    import v3_planning as PLAN
    auj = datetime.now(PARIS)
    par = {}
    for c in PLAN.comptes():
        u = await utilise_compte(auj, c)
        par[PLAN.NOM_COMPTE[c]] = {"quota": quota_compte(c), "utilise": u, "reste": max(0, quota_compte(c) - u)}
    total = sum(v["utilise"] for v in par.values())
    return {"quota": QUOTA_JOUR, "utilise": total, "reste": sum(v["reste"] for v in par.values()), "comptes": par}


async def planifier_suite(reste: list, origine: str = "negos") -> list:
    """Répartit ce qui ne passe pas aujourd'hui sur les prochains jours, à l'heure de reprise (8 h par défaut) :
    [(date de départ, lot)]. Jamais plus que le quota du compte de l'origine par jour (quota_compte)."""
    import v3_planning as PLAN
    c = PLAN.compte(origine)
    lots, reste = [], list(reste)
    depart = PLAN.prochaine_reprise(PLAN.maintenant())                  # heure de Paris (simulée pendant un test)
    for _ in range(30):
        if not reste:
            break
        dispo = quota_compte(c) - await utilise_compte(depart, c)
        if dispo > 0:
            lots.append((depart, reste[:dispo]))
            reste = reste[dispo:]
        depart = PLAN.reprise_du(depart + timedelta(days=1))
    return lots


async def programmer(nom: str, perimetre: str, mails: list, orgs: list, depart, origine: str = "negos") -> str:
    """Enregistre un lancement reporté dans Notion (statut EN_ATTENTE), avec sa liste de sociétés dans la page."""
    if not NOTION_KEY:
        return ""
    data = json.dumps(orgs, ensure_ascii=False)
    blocs = [{"object": "block", "type": "code", "code": {"language": "json",
              "rich_text": [{"type": "text", "text": {"content": data[i:i + 1900]}}]}} for i in range(0, len(data), 1900)]
    props = {
        "Nom": {"title": [{"text": {"content": nom[:100]}}]},
        "Statut": {"select": {"name": "EN_ATTENTE"}},
        "Phases": _txt(f"v3 · {LIBELLES.get(perimetre, perimetre)}"),
        "Emails destinataires": _txt(", ".join(mails)),
        "Démarré le": {"date": {"start": depart.isoformat(timespec="minutes")}},
        "Nb sociétés": {"number": len(orgs)},
        "Nb LinkedIn": {"number": len(orgs)},           # réservation sur le quota du jour de départ
        "Origine": {"select": {"name": ORIGINE_NOTION.get(origine, "Négos")}},
    }
    async with httpx.AsyncClient(timeout=30) as c:
        r = await _n(c, "POST", "https://api.notion.com/v1/pages", headers=_h(),
                         json={"parent": {"database_id": NOTION_DB}, "properties": props, "children": blocs[:100]})
        if r.status_code != 200:
            print(f"[V3 QUOTA] programmation {r.status_code} {r.text[:200]}")
            return ""
        pid = r.json()["id"]
        for i in range(100, len(blocs), 100):                # au-delà de 100 blocs, on complète
            await _n(c, "PATCH", f"https://api.notion.com/v1/blocks/{pid}/children", headers=_h(), json={"children": blocs[i:i + 100]})
        return pid


async def a_lancer(jusqua=None) -> list:
    """Lancements reportés prévus au plus tard à `jusqua` (par défaut : maintenant), du plus ancien au plus récent :
    [(page_id, nom, perimetre, mails, orgs, depart, origine)]."""
    if not NOTION_KEY:
        return []
    out = []
    async with httpx.AsyncClient(timeout=30) as c:
        r = await _n(c, "POST", f"https://api.notion.com/v1/databases/{NOTION_DB}/query", headers=_h(), json={"filter": {"and": [
            {"property": "Phases", "rich_text": {"starts_with": "v3"}},
            {"property": "Statut", "select": {"equals": "EN_ATTENTE"}},
            {"property": "Démarré le", "date": {"on_or_before": (jusqua or datetime.now(PARIS)).isoformat()}}]},
            "sorts": [{"property": "Démarré le", "direction": "ascending"}], "page_size": 20})
        if r.status_code != 200:
            return []
        for pg in r.json().get("results", []):
            p = pg["properties"]
            texte, curseur = "", None
            while True:
                b = await _n(c, "GET", f"https://api.notion.com/v1/blocks/{pg['id']}/children", headers=_h(),
                                params={"page_size": 100, **({"start_cursor": curseur} if curseur else {})})
                bj = b.json()
                for bl in bj.get("results", []):
                    if bl.get("type") == "code":
                        texte += "".join(t.get("plain_text", "") for t in bl["code"]["rich_text"])
                if not bj.get("has_more"):
                    break
                curseur = bj.get("next_cursor")
            try:
                orgs = json.loads(texte)
            except ValueError:
                await _n(c, "PATCH", f"https://api.notion.com/v1/pages/{pg['id']}", headers=_h(), json={"properties": {
                    "Statut": {"select": {"name": "ERREUR"}}, "Erreur": _txt("liste de sociétés illisible")}})
                continue
            perim = next((k for k, v in LIBELLES.items() if v == _val(p, "Phases").replace("v3 · ", "")), "tout")
            out.append((pg["id"], _val(p, "Nom"), perim, mails_valides(_val(p, "Emails destinataires")), orgs, _val(p, "Démarré le"),
                        "outils" if _val(p, "Origine") == "Outils" else "negos"))
    return out


async def orgs_programmees() -> list:
    """Sociétés des listes déjà programmées (EN_ATTENTE ou SUSPENDU), tous comptes : pour ne pas les relancer deux fois."""
    if not NOTION_KEY:
        return []
    out, curseur = [], None
    async with httpx.AsyncClient(timeout=30) as c:
        while True:
            corps = {"filter": {"and": [{"property": "Phases", "rich_text": {"starts_with": "v3"}},
                                        {"or": [{"property": "Statut", "select": {"equals": "EN_ATTENTE"}},
                                                {"property": "Statut", "select": {"equals": "SUSPENDU"}}]}]}, "page_size": 100}
            if curseur:
                corps["start_cursor"] = curseur
            r = await _n(c, "POST", f"https://api.notion.com/v1/databases/{NOTION_DB}/query", headers=_h(), json=corps)
            if r.status_code != 200:
                raise RuntimeError(f"listes programmées illisibles (Notion {r.status_code})")
            j = r.json()
            for pg in j.get("results", []):
                texte, cur_b = "", None
                while True:
                    b = (await _n(c, "GET", f"https://api.notion.com/v1/blocks/{pg['id']}/children", headers=_h(),
                                     params={"page_size": 100, **({"start_cursor": cur_b} if cur_b else {})})).json()
                    texte += "".join(t.get("plain_text", "") for bl in b.get("results", []) if bl.get("type") == "code"
                                     for t in bl["code"]["rich_text"])
                    if not b.get("has_more"):
                        break
                    cur_b = b.get("next_cursor")
                try:
                    out += [o for o in json.loads(texte) if isinstance(o, dict)]
                except ValueError:
                    pass
            if not j.get("has_more"):
                return out
            curseur = j.get("next_cursor")


async def suspendre_attente(origine: str, motif: str) -> int:
    """Passe en SUSPENDU les listes programmées (EN_ATTENTE) d'une origine. Pour les relancer : remettre EN_ATTENTE dans Notion."""
    if not NOTION_KEY:
        return 0
    n = 0
    async with httpx.AsyncClient(timeout=30) as c:
        r = await _n(c, "POST", f"https://api.notion.com/v1/databases/{NOTION_DB}/query", headers=_h(), json={"filter": {"and": [
            {"property": "Statut", "select": {"equals": "EN_ATTENTE"}},
            {"property": "Origine", "select": {"equals": ORIGINE_NOTION.get(origine, "Négos")}}]}, "page_size": 100})
        for pg in (r.json().get("results", []) if r.status_code == 200 else []):
            rr = await _n(c, "PATCH", f"https://api.notion.com/v1/pages/{pg['id']}", headers=_h(), json={"properties": {
                "Statut": {"select": {"name": "SUSPENDU"}},
                "Erreur": _txt(f"Suspendu le {datetime.now(PARIS):%d/%m %H:%M} : {motif}. Remettre EN_ATTENTE une fois réparé.")}})
            n += rr.status_code == 200
    return n


async def alerte_phantom(job: dict, suspendues: int):
    """Mail à l'administratrice : un phantom indispensable est en panne, rien ne repartira tant qu'il n'est pas réparé."""
    if not SMTP_USER or not SMTP_PASS or not COPIE_COMPLETE:
        return
    import v3_planning as PLAN
    compte = PLAN.NOM_COMPTE.get(PLAN.compte(job.get("origine", "")), "")
    cause = ("Cause : le phantom est encore occupé par un lancement précédent. Arrêtez-le dans PhantomBuster (bouton Stop) "
             "ou attendez qu'il ait fini." if "occupé" in job["phantom_en_panne"] else
             "Causes les plus fréquentes : le cookie LinkedIn du phantom n'est plus valable (déconnexion de LinkedIn, "
             "changement de compte dans le même navigateur) ou Sales Navigator n'est pas actif sur ce compte.")
    corps = (f"Bonjour,\n\nLe lancement « {job['nom']} » s'est arrêté : {job['phantom_en_panne']}\n\n"
             f"Compte LinkedIn concerné : {compte}.\n"
             f"{cause}\n\n"
             f"{suspendues} liste(s) programmée(s) sur ce compte ont été suspendues pour ne pas consommer le quota à vide.\n"
             f"Une fois le phantom réparé, remettez-les EN_ATTENTE dans la base Notion « Enrichisseur Dirigeants — Runs » "
             f"et relancez les sociétés traitées sans dirigeants.\n")
    await asyncio.to_thread(_envoyer, COPIE_COMPLETE, f"⛔ Enrichisseur : phantom en panne ({compte})", corps, None, "")


async def alerte_fournisseur(job: dict, suspendues: int):
    """Mail à l'administratrice : Anthropic ou Kaspr refuse les demandes (paiement, crédits, clé). Lancement arrêté net."""
    if not SMTP_USER or not SMTP_PASS or not COPIE_COMPLETE:
        return
    cause = job["fournisseur_en_panne"]
    quoi = "Kaspr" if cause.startswith("Kaspr") else "Anthropic"
    ou = ("l'abonnement et les crédits Kaspr" if quoi == "Kaspr" else
          "la facturation et les crédits de la console Anthropic (console.anthropic.com, Billing)")
    corps = (f"Bonjour,\n\nLe lancement « {job['nom']} » s'est arrêté : {cause}.\n\n"
             f"À vérifier : {ou}.\n\n"
             f"Les résultats de ce lancement n'ont pas été enregistrés dans la mémoire : rien ne sera repris à tort.\n"
             f"{suspendues} liste(s) programmée(s) ont été suspendues pour ne pas consommer le quota LinkedIn à vide.\n\n"
             f"Une fois le paiement réglé :\n"
             f"  1. remettez les listes suspendues EN_ATTENTE dans la base Notion « Enrichisseur Dirigeants — Runs » ;\n"
             f"  2. relancez ce lancement depuis la page de lancement (case « Ignorer la mémoire ») "
             f"ou par /v3/validation/api/relancer-lancement?lancement=… (essai à blanc d'abord).\n")
    await asyncio.to_thread(_envoyer, COPIE_COMPLETE, f"⛔ Enrichisseur : {quoi} refuse les demandes", corps, None, "")


async def prevenir_report(mails: list, nom: str, lots: list, perimetre: str, motif: str = "quota", origine: str = "negos"):
    """Mail immédiat au négo : sa liste est coupée, la suite part demain (ou plus tard)."""
    if not mails or not SMTP_USER or not SMTP_PASS:
        return
    tout = sum(len(l) for _, l in lots)
    import v3_planning as PLAN
    qui = "" if PLAN.compte(origine) == "unique" else f" (compte LinkedIn « {PLAN.NOM_COMPTE[PLAN.compte(origine)]} »)"
    pourquoi = ("Elle est traitée en plusieurs fois :" if origine == "negos" else
                f"Pour ne pas dépasser le quota LinkedIn de {quota_compte(PLAN.compte(origine))} sociétés par jour{qui}, elle a été découpée :")
    lignes = ["Bonjour,", "", f"Votre liste « {nom} » compte {tout} sociétés. {pourquoi}", ""]
    for depart, lot in lots:
        quand = "tout de suite" if depart is None else depart.strftime("le %d/%m à %H h")
        lignes.append(f"  • {len(lot)} sociétés : {quand}")
    lignes += ["", "Vous recevrez un Excel par mail à la fin de chaque partie. Rien à faire de votre côté.",
               f"Choix : {LIBELLES.get(perimetre, perimetre)}", "", "L'enrichisseur v3"]
    try:
        await asyncio.to_thread(_envoyer, mails, f"Enrichissement programmé : {nom}", "\n".join(lignes), None, "")
    except Exception as e:
        print(f"[V3 QUOTA] mail : {e}")


async def journee() -> dict:
    """Runs du jour (heure de Paris) + prochain départ programmé, lus dans la base Notion des lancements."""
    if not NOTION_KEY:
        return {"runs": [], "prochain": None}
    debut, fin = _jour(datetime.now(PARIS))
    async with httpx.AsyncClient(timeout=15) as c:
        r = await _n(c, "POST", f"https://api.notion.com/v1/databases/{NOTION_DB}/query", headers=_h(), json={"filter": {"and": [
            {"property": "Phases", "rich_text": {"starts_with": "v3"}},
            {"property": "Statut", "select": {"does_not_equal": "EN_ATTENTE"}},
            {"property": "Démarré le", "date": {"on_or_after": debut.isoformat()}},
            {"property": "Démarré le", "date": {"before": fin.isoformat()}}]},
            "sorts": [{"property": "Démarré le", "direction": "ascending"}], "page_size": 50})
        runs = []
        if r.status_code == 200:
            for pg in r.json().get("results", []):
                p = pg["properties"]
                runs.append({"nom": _val(p, "Nom"), "debut": _val(p, "Démarré le"), "fin": _val(p, "Terminé le"),
                             "statut": _val(p, "Statut"), "motif": _val(p, "Motif d'arrêt"), "reliquat": _val(p, "Reliquat reporté"),
                             "societes": _val(p, "Nb sociétés"), "linkedin": _val(p, "Nb LinkedIn"), "par": _val(p, "Emails destinataires"),
                             "origine": _val(p, "Origine") or "Négos"})
        r = await _n(c, "POST", f"https://api.notion.com/v1/databases/{NOTION_DB}/query", headers=_h(), json={"filter": {"and": [
            {"property": "Phases", "rich_text": {"starts_with": "v3"}},
            {"property": "Statut", "select": {"equals": "EN_ATTENTE"}}]},
            "sorts": [{"property": "Démarré le", "direction": "ascending"}], "page_size": 50})
        prochains = []
        if r.status_code == 200:
            att = [(pg["properties"], _val(pg["properties"], "Démarré le")) for pg in r.json().get("results", [])]
            for orig in ("Outils", "Négos"):
                a = [(p, d) for p, d in att if (_val(p, "Origine") or "Négos") == orig]
                if a:
                    d0 = a[0][1]
                    meme = [p for p, d in a if d[:16] == d0[:16]]
                    prochains.append({"origine": orig, "depart": d0, "lots": len(meme),
                                      "societes": sum(int(_val(p, "Nb sociétés") or 0) for p in meme),
                                      "en_retard": d0[:10] < datetime.now(PARIS).date().isoformat()})
    return {"runs": runs, "prochains": prochains}


async def maj(page_id: str, props: dict):
    """Met à jour quelques propriétés d'un lancement dans Notion (valeurs simples : nombre, texte, statut)."""
    if not NOTION_KEY or not page_id:
        return
    p = {}
    for k, v in props.items():
        if k == "Statut":
            p[k] = {"select": {"name": v}}
        elif k == "Démarré le":
            p[k] = {"date": {"start": v}}
        elif isinstance(v, (int, float)):
            p[k] = {"number": v}
        else:
            p[k] = _txt(v)
    try:
        async with httpx.AsyncClient(timeout=15) as c:
            await _n(c, "PATCH", f"https://api.notion.com/v1/pages/{page_id}", headers=_h(), json={"properties": p})
    except Exception as e:
        print(f"[V3 SUIVI] maj : {e}")
