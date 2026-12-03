"""Écarter une société : décision (hors HubSpot / à supprimer) et motif enregistrés dans Notion."""
import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from fastapi import FastAPI
from fastapi.testclient import TestClient
import v3, v3_validation as VAL

PAGE = "0123456789abcdef0123456789abcdef"


class R:
    def __init__(self, code, j=None): self.status_code, self._j, self.text = code, j or {}, ""
    def json(self): return self._j


def _client(monkeypatch):
    envois = []
    async def faux_req(c, methode, url, json=None, **k):
        envois.append((methode, url, json))
        if "/databases/" in url:
            return R(200)
        props = json["properties"]
        sel = lambda n: {"type": "select", "select": props[n]["select"] if n in props else None}
        txt = lambda n: {"type": "rich_text", "rich_text": [{"plain_text": b["text"]["content"]}
                                                            for b in props.get(n, {}).get("rich_text", [])]}
        return R(200, {"id": PAGE, "properties": {"Validation": sel("Validation"), "Écartée pour": sel("Écartée pour"),
                       "Motif écart": txt("Motif écart"), "Repreneur": txt("Repreneur")}})
    monkeypatch.setattr(VAL.MEM, "_req", faux_req)
    monkeypatch.setattr(VAL, "_refus", lambda req, besoin: None)
    VAL._COLONNES_ECART["ok"] = False
    app = FastAPI(); app.include_router(v3.router)
    return TestClient(app), envois


def test_ecarter_a_supprimer(monkeypatch):
    c, envois = _client(monkeypatch)
    r = c.post(f"/v3/validation/api/societe/{PAGE}", json={"statut": "Écartée", "decision": "À supprimer de la base",
                                                         "motifs": ["Hors Île-de-France", "bidon"], "motif_libre": "  siège à Lyon "})
    assert r.status_code == 200, r.text
    assert envois[0][0] == "PATCH" and "/databases/" in envois[0][1]          # colonnes créées une fois
    props = next(e[2]["properties"] for e in envois if "/pages/" in e[1])     # (colonne « Validée par » créée avant, 03/12)
    assert props["Écartée pour"] == {"select": {"name": "À supprimer de la base"}}
    assert props["Motif écart"]["rich_text"][0]["text"]["content"] == "Hors Île-de-France · siège à Lyon"
    assert r.json()["decision_ecart"] == "À supprimer de la base"


def test_remettre_a_valider_efface(monkeypatch):
    c, envois = _client(monkeypatch)
    c.post(f"/v3/validation/api/societe/{PAGE}", json={"statut": "À valider"})
    props = envois[-1][2]["properties"]
    assert props["Écartée pour"] == {"select": None}


def test_decision_inconnue(monkeypatch):
    c, _ = _client(monkeypatch)
    assert c.post(f"/v3/validation/api/societe/{PAGE}", json={"statut": "Écartée", "decision": "n'importe"}).status_code == 400


def test_rachetee_avec_repreneur(monkeypatch):
    c, envois = _client(monkeypatch)
    r = c.post(f"/v3/validation/api/societe/{PAGE}", json={"statut": "Écartée", "motifs": ["Rachetée / renommée"],
                                                         "repreneur": "  BDO   Advisory "})
    assert r.status_code == 200, r.text
    assert "Repreneur" in envois[0][2]["properties"]                         # colonne créée avec les autres
    props = envois[1][2]["properties"]
    assert props["Motif écart"]["rich_text"][0]["text"]["content"] == "Rachetée / renommée"
    assert props["Repreneur"]["rich_text"][0]["text"]["content"] == "BDO Advisory"
    assert r.json()["repreneur"] == "BDO Advisory"


def test_rachetee_sans_repreneur_refusee(monkeypatch):
    c, envois = _client(monkeypatch)
    r = c.post(f"/v3/validation/api/societe/{PAGE}", json={"statut": "Écartée", "motifs": ["Rachetée / renommée"]})
    assert r.status_code == 400
    assert not any(m == "PATCH" and "/pages/" in u for m, u, _ in envois)


def test_repreneur_ignore_sans_le_motif(monkeypatch):
    c, envois = _client(monkeypatch)
    c.post(f"/v3/validation/api/societe/{PAGE}", json={"statut": "Écartée", "motifs": ["Société fermée"], "repreneur": "X"})
    assert envois[-1][2]["properties"]["Repreneur"]["rich_text"][0]["text"]["content"] == ""


def test_repreneur_lu_dans_un_ancien_motif():
    assert VAL.repreneur_de("", "RACHETEE PAR OH MY CREAM") == "OH MY CREAM"
    assert VAL.repreneur_de("", "Effectif trop faible · absorbée par BDO Advisory") == "BDO Advisory"
    assert VAL.repreneur_de("", "Rachetée / renommée") == ""
    assert VAL.repreneur_de("", "Société fermée · PAS ASSEZ D INFOS") == ""
    assert VAL.repreneur_de("Stax", "RACHETEE PAR AUTRE") == "Stax"
