"""Export HubSpot : identifiants obtenus par l'envoi direct, et ceux de l'ancien CRM. Lancer : python3 -m pytest tests/"""
import io, json, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from openpyxl import load_workbook
import v3_export as EX
import export_fixture as F


def _feuilles(xl):
    out = {}
    for ws in load_workbook(io.BytesIO(xl)).worksheets[1:]:
        rows = list(ws.iter_rows(values_only=True))
        out[ws.title] = [dict(zip(rows[0], r)) for r in rows[1:]]
    return out


def test_ids_crees_par_l_envoi():
    socs, cle = F.socs(), "https://linkedin.com/in/amenard"
    socs[0]["hubspot_envoye"] = json.dumps({"org": "475000000001", "personnes": {cle: "944000000001"}, "sig": {"org": "a", "p:" + cle: "b"}})
    socs[1]["ancien_envoi"] = json.dumps({"org": "7702"})
    f = _feuilles(EX.construire(socs)[0])
    soc = {l["Name"]: l for l in f["Sociétés"]}
    assert soc["Botify"]["ID CRM"] == "475000000001" and soc["Botify"]["Dans HubSpot"] == "oui"
    assert soc["Atelier Sans Site"]["ID CRM"] == "7702" and soc["Atelier Sans Site"]["Dans HubSpot"] == "pas encore envoyée"
    c = f["Contacts à créer"][0]
    assert c["ID contact CRM"] == "944000000001" and c["ID société CRM"] == "475000000001" and c["Dans HubSpot"] == "oui"


def test_pas_encore_envoye():
    f = _feuilles(EX.construire(F.socs())[0])
    soc = {l["Name"]: l for l in f["Sociétés"]}
    assert soc["Botify"]["ID CRM"] == "4101" and soc["Botify"]["Dans HubSpot"] == "pas encore envoyée"
    assert f["Contacts à créer"][0]["ID contact CRM"] in (None, "")
    assert not any("Pipedrive" in (h or "") for l in f.values() for x in l[:1] for h in x)
