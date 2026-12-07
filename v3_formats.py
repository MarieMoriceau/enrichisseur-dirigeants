"""Format des e-mails : test à blanc et statistiques (admin). Rien n'est écrit nulle part (ni Notion, ni Pipedrive, ni run).

  GET  /v3/validation/format                       page : coller « Contact <tab> E-mail ou domaine » → comparaison
  POST /v3/validation/api/format/test              [{prenom, nom, domaine} ou {contact, email}] → deviner() + règle du domaine
  GET  /v3/validation/api/format/test?prenom=&nom=&domaine=   une seule personne
  GET  /v3/validation/api/format/stats             domaines par confiance, lus dans Notion, appris depuis le démarrage
"""
import asyncio, hmac, os

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse, JSONResponse

import formats_email as FE
import v3_validation as VALID

router = APIRouter()
API_CLE = os.getenv("ENRICHISSEUR_API_KEY", "")


def _refus(req: Request):
    """Admin connecté, ou en-tête X-Enrichisseur-Cle."""
    if API_CLE and hmac.compare_digest(req.headers.get("X-Enrichisseur-Cle", ""), API_CLE):
        return None
    return VALID._refus(req, "admin")


@router.on_event("startup")
async def _charger():
    asyncio.create_task(FE.charger())                   # graine CSV déjà en mémoire ; Notion lu en tâche de fond


def _decouper(contact: str) -> tuple:
    """« M Samir ASSAF » → ('Samir', 'ASSAF') : premier mot = prénom (après la civilité), le reste = nom."""
    m = FE.nettoyer_prenom(str(contact or "").strip()).split()
    return (m[0], " ".join(m[1:])) if m else ("", "")


def tester(x: dict) -> dict:
    prenom, nom = x.get("prenom", ""), x.get("nom", "")
    if not (prenom or nom) and x.get("contact"):
        prenom, nom = _decouper(x["contact"])
    attendu = str(x.get("email") or "").strip().lower()
    dom = FE.domaine_propre(x.get("domaine") or FE.domaine_email(attendu))
    g = FE.deviner(prenom, nom, dom)
    out = {"prenom": prenom, "nom": nom, "domaine": dom, "regle": FE.regle(dom), "exclu": FE.exclu(dom),
           "email": (g or {}).get("email", ""), "format": (g or {}).get("format", ""),
           "confiance": (g or {}).get("confiance", ""), "alerte": (g or {}).get("alerte", "")}
    if attendu and "@" in attendu:
        out["attendu"] = attendu
        out["identique"] = bool(g) and g["email"] == attendu
    return out


@router.post("/v3/validation/api/format/test")
async def format_test(req: Request):
    if (x := _refus(req)):
        return x
    try:
        corps = await req.json()
    except Exception:
        return JSONResponse({"erreur": "corps JSON attendu : [{prenom, nom, domaine}]"}, 400)
    liste = corps if isinstance(corps, list) else corps.get("contacts", [])
    res = [tester(x) for x in liste[:2000] if isinstance(x, dict)]
    comp = [r for r in res if "identique" in r]
    return {"resultats": res, "devinees": sum(1 for r in res if r["email"]),
            "comparees": len(comp), "identiques": sum(1 for r in comp if r["identique"])}


@router.get("/v3/validation/api/format/test")
async def format_test_un(req: Request, prenom: str = "", nom: str = "", domaine: str = ""):
    if (x := _refus(req)):
        return x
    return tester({"prenom": prenom, "nom": nom, "domaine": domaine})


@router.get("/v3/validation/api/format/stats")
async def format_stats(req: Request):
    if (x := _refus(req)):
        return x
    return FE.stats()


PAGE = """<!doctype html><html lang="fr"><head><meta charset="utf-8"><title>Format des e-mails : test à blanc</title>
<style>body{font:15px/1.45 Arial,sans-serif;margin:24px;color:#222;max-width:1200px}h1{color:#4A1E5C;font-size:22px}
textarea{width:100%;height:220px;font:13px monospace}button{background:#4A1E5C;color:#fff;border:0;padding:8px 18px;font-size:15px;cursor:pointer}
table{border-collapse:collapse;margin-top:16px;width:100%}td,th{border:1px solid #ddd;padding:4px 8px;font-size:13px;text-align:left}
th{background:#4A1E5C;color:#fff}.ok{background:#dcfce7}.ko{background:#fee2e2}.vide{color:#888}#bilan{font-weight:bold;margin-top:12px}</style></head>
<body><h1>Format des e-mails : test à blanc</h1>
<p>Collez deux colonnes d'Excel : <b>Contact</b> puis <b>Email deviné</b> (ou un domaine). Rien n'est écrit nulle part.</p>
<p id="stats" class="vide"></p>
<textarea id="t" placeholder="Benoit Rocher&#9;benoit.rocher@june-partners.com"></textarea><br><br>
<button onclick="go()">Tester</button><div id="bilan"></div><div id="res"></div>
<script>
fetch('/v3/validation/api/format/stats').then(r=>r.json()).then(s=>{document.getElementById('stats').textContent=
 `Référentiel : ${s.domaines} domaines (${Object.entries(s.par_confiance||{}).map(([k,v])=>k+' '+v).join(', ')}) · lus dans Notion : ${s.lus_dans_notion} · appris depuis le démarrage : ${s.appris_depuis_demarrage}` + (s.notion && s.notion!=='ok' ? ' · '+s.notion : '')});
const esc=x=>String(x??'').replace(/[&<>"]/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
async function go(){
 const lignes=document.getElementById('t').value.split('\\n').map(l=>l.split(/\\t|;/).map(x=>x.trim())).filter(l=>l[0]);
 const contacts=lignes.map(l=>{const b=l[l.length-1]||''; return b.includes('@')?{contact:l[0],email:b}:{contact:l[0],domaine:b}});
 const r=await fetch('/v3/validation/api/format/test',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(contacts)});
 const j=await r.json(); if(!r.ok){document.getElementById('bilan').textContent=j.erreur||'erreur';return}
 document.getElementById('bilan').textContent=`${j.devinees} adresses déduites sur ${j.resultats.length}`+(j.comparees?` · ${j.identiques} identiques sur ${j.comparees} comparées`:'');
 document.getElementById('res').innerHTML='<table><tr><th>Contact</th><th>Attendu</th><th>Déduit</th><th>Format</th><th>Exemples</th><th>Cohérence</th><th>Confiance</th><th>Alerte</th></tr>'+
  j.resultats.map(x=>{const g=x.regle||{};const cl=('identique' in x)?(x.identique?'ok':(x.email?'ko':'vide')):'';
   return `<tr class="${cl}"><td>${esc(x.prenom+' '+x.nom)}</td><td>${esc(x.attendu||x.domaine)}</td><td>${esc(x.email||(x.exclu?'domaine exclu':'—'))}</td>`+
   `<td>${esc(g.format||'')}</td><td>${esc(g.nb||'')}</td><td>${g.coherence!=null?Math.round(g.coherence*100)+' %':''}</td><td>${esc(g.confiance||'')}</td><td>${esc(x.alerte)}</td></tr>`}).join('')+'</table>';
}
</script></body></html>"""


@router.get("/v3/validation/format", response_class=HTMLResponse)
async def format_page(req: Request):
    if (x := _refus(req)):
        return x
    return HTMLResponse(PAGE)
