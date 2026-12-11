"""IDs obtenus par « Envoyer dans Pipedrive » repris dans les exports (11/12/2026). Lancer : python3 -m pytest tests/"""
import io, json, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from openpyxl import load_workbook
import v3_export as EX
import v3_envoi_pipedrive as ENVOI
import export_fixture as F


def _feuilles(xl):
    wb = load_workbook(io.BytesIO(xl))
    out = {}
    for ws in wb.worksheets[1:]:
        rows = list(ws.iter_rows(values_only=True))
        out[ws.title] = [dict(zip(rows[0], r)) for r in rows[1:]]
    return out


def _socs_envoyees():
    socs = F.socs()
    # Botify connue (4101) : son nouveau dirigeant a été créé par l'envoi ; Atelier Sans Site créée par l'envoi
    socs[0]["pipedrive_envoye"] = json.dumps({"personnes": {"https://linkedin.com/in/amenard": "8801"}})
    socs[1]["pipedrive_envoye"] = json.dumps({"org": "7702"})
    return socs


def test_hubspot_ids_crees():
    f = _feuilles(EX.construire(_socs_envoyees())[0])
    soc = {l["Name"]: l for l in f["Sociétés"]}
    assert str(soc["Atelier Sans Site"]["ID Pipedrive"]) == "7702" and soc["Atelier Sans Site"]["Dans Pipedrive"] == "oui"
    assert str(soc["Botify"]["ID Pipedrive"]) == "4101"
    c = f["Contacts à créer"][0]
    assert str(c["ID personne Pipedrive"]) == "8801" and str(c["ID Pipedrive société"]) == "4101" and c["Dans Pipedrive"] == "oui"


def test_pas_encore_envoye():
    f = _feuilles(EX.construire(F.socs())[0])
    soc = {l["Name"]: l for l in f["Sociétés"]}
    assert soc["Atelier Sans Site"]["ID Pipedrive"] in (None, "") and soc["Atelier Sans Site"]["Dans Pipedrive"] == "pas encore envoyée"
    c = f["Contacts à créer"][0]
    assert c["ID personne Pipedrive"] in (None, "") and c["Dans Pipedrive"] == "pas encore envoyé"


def test_pipedrive_organisation_creee_passe_en_mise_a_jour():
    xl, r = EX.construire_pipedrive(_socs_envoyees())
    f = _feuilles(xl)
    assert r["org_maj"] == 2 and r["org_neuves"] == 0
    assert "7702" in {str(l["ID Pipedrive (organisation)"]) for l in f["Organisations à mettre à jour"]}
    p = f["Personnes à créer"][0]
    assert str(p["ID Pipedrive (personne)"]) == "8801" and str(p["ID Pipedrive (organisation)"]) == "4101"


def test_envoi_inchange():
    """L'envoi lit _tables : une organisation créée par lui reste reconnue comme telle (ID Pipedrive vide)."""
    t = EX._tables(_socs_envoyees())
    assert not str({l["Name"]: l for l in t["soc"]}["Atelier Sans Site"].get("ID Pipedrive") or "")
    assert ENVOI  # module importable
