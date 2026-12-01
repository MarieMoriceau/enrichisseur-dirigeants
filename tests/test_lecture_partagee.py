"""Lecture partagée de la mémoire (écran de validation lent, 01/12/2026). Lancer : python3 -m pytest tests/"""
import asyncio, os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import v3_memoire as MEM, v3_validation as VALID


def _page(pid, nom, db=None):
    return {"object": "page", "id": pid, "parent": {"database_id": db or MEM.MEMOIRE_DB},
            "properties": {"Société": {"type": "title", "title": [{"plain_text": nom}]}}}


def _brancher(monkeypatch, appels):
    VALID._LECTURE.update(tache=None, lignes=None, le=0.0)
    async def lire():
        appels.append(1)
        await asyncio.sleep(0.05)
        lignes = [VALID._props(_page("p1", "Botify")), VALID._props(_page("p2", "Wojo"))]
        import time
        VALID._LECTURE.update(lignes=lignes, le=time.time())
        return [dict(s) for s in lignes]
    monkeypatch.setattr(VALID, "_lire_tout", lire)


def test_lectures_simultanees_une_seule(monkeypatch):
    appels = []
    _brancher(monkeypatch, appels)
    async def deux():
        return await asyncio.gather(VALID._toutes(VALID.RECENT), VALID._toutes(VALID.RECENT), VALID._toutes())
    a, b, c = asyncio.run(deux())
    assert len(appels) == 1 and [s["nom"] for s in a] == ["Botify", "Wojo"] == [s["nom"] for s in c]
    a[0]["nom"] = "modifié"                                         # chaque appelant a sa copie
    assert b[0]["nom"] == "Botify"


def test_affichage_reutilise_traitement_relit(monkeypatch):
    appels = []
    _brancher(monkeypatch, appels)
    asyncio.run(VALID._toutes())
    asyncio.run(VALID._toutes(VALID.RECENT))
    assert len(appels) == 1
    asyncio.run(VALID._toutes())                                    # rattrapages, exports : toujours une lecture fraîche
    assert len(appels) == 2


def test_ecriture_tient_la_lecture_a_jour(monkeypatch):
    appels = []
    _brancher(monkeypatch, appels)
    asyncio.run(VALID._toutes())
    VALID._page_ecrite(_page("p2", "Wojo (IWG)"))
    assert [s["nom"] for s in asyncio.run(VALID._toutes(VALID.RECENT))] == ["Botify", "Wojo (IWG)"] and len(appels) == 1
    VALID._page_ecrite(_page("p9", "Ailleurs", db="autrebase"))     # autre base Notion : ignorée
    VALID._page_ecrite(_page("p3", "Nouvelle"))                     # fiche nouvelle : relecture au prochain affichage
    asyncio.run(VALID._toutes(VALID.RECENT))
    assert len(appels) == 2
