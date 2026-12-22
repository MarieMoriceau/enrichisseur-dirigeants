"""Faux HubSpot en mémoire pour les tests : recherches (EQ, IN, texte), lectures groupées, associations, écritures, fusion."""
import json, re, unicodedata
import httpx

VRAI = httpx.AsyncClient


def _plat(t):
    """HubSpot cherche sans tenir compte des accents ni de la casse (vérifié le 22/12)."""
    return unicodedata.normalize("NFKD", t).encode("ascii", "ignore").decode().lower()


class FauxHubspot:
    def __init__(self, societes=None, contacts=None, liens=None):
        self.o = {"companies": {str(k): {a: str(b) for a, b in v.items()} for k, v in (societes or {}).items()},
                  "contacts": {str(k): {a: str(b) for a, b in v.items()} for k, v in (contacts or {}).items()}}
        self.liens = {(str(c), str(s)) for c, s in (liens or [])}          # (contact, société)
        self.appels, self.fusionnes, self.suivant = [], {}, 990000000000
        self.refus = 0                                                     # code d'erreur renvoyé à tout

    def ecritures(self):
        lecture = lambda m, p: m == "GET" or p.endswith("/search") or p.endswith("/batch/read")
        return [(m, p, c) for m, p, c in self.appels if not lecture(m, p)]

    def _f(self, t, i):
        return {"id": i, "properties": self.o[t][i]}

    def _assoc(self, de, i):
        return [s for c, s in sorted(self.liens) if c == i] if de == "contacts" else [c for c, s in sorted(self.liens) if s == i]

    def __call__(self, req: httpx.Request):
        corps = json.loads(req.content) if req.content else None
        p, m = req.url.path, req.method
        self.appels.append((m, p, corps))
        if self.refus:
            return httpx.Response(self.refus, json={"message": "refus"})
        J = lambda x, code=200: httpx.Response(code, json=x)
        if x := re.fullmatch(r"/crm/v3/objects/(companies|contacts)/search", p):
            t, res = x[1], []
            for i, pr in self.o[t].items():
                if corps.get("query"):
                    champs = " ".join(pr.get(k, "") for k in ("name", "domain", "firstname", "lastname", "email", "company"))
                    ok = all(w in _plat(champs) for w in _plat(corps["query"]).split())
                else:
                    ok = all((pr.get(f["propertyName"], "").lower() == str(f["value"]).lower()) if f["operator"] == "EQ"
                             else pr.get(f["propertyName"], "").lower() in f["values"] for f in corps["filterGroups"][0]["filters"])
                if ok:
                    res.append(self._f(t, i))
            return J({"results": res[:corps.get("limit", 10)]})
        if x := re.fullmatch(r"/crm/v3/objects/(companies|contacts)/batch/read", p):
            return J({"results": [self._f(x[1], i["id"]) for i in corps["inputs"] if i["id"] in self.o[x[1]]]})
        if x := re.fullmatch(r"/crm/v4/associations/(\w+)/(\w+)/batch/read", p):
            return J({"results": [{"from": {"id": i["id"]}, "to": [{"toObjectId": int(a)} for a in self._assoc(x[1], i["id"])]}
                                  for i in corps["inputs"] if self._assoc(x[1], i["id"])]}, 207)
        if p == "/crm/v3/objects/companies/merge":
            g, a = corps["primaryObjectId"], corps["objectIdToMerge"]
            self.suivant += 1
            n = str(self.suivant)                                          # HubSpot donne un nouvel identifiant
            self.o["companies"][n] = {**self.o["companies"].pop(a), **self.o["companies"].pop(g)}
            self.fusionnes |= {a: n, g: n}
            self.liens = {(c, n if s in (a, g) else s) for c, s in self.liens}
            return J({"id": n})
        if x := re.fullmatch(r"/crm/v4/objects/contacts/(\d+)/associations/(default/)?companies(?:/(\d+))?", p):
            if m == "GET":
                return J({"results": [{"toObjectId": int(s)} for s in self._assoc("contacts", x[1])]})
            (self.liens.add if m == "PUT" else self.liens.discard)((x[1], x[3]))
            return J({})
        if x := re.fullmatch(r"/crm/v3/objects/(companies|contacts)(?:/(\d+))?", p):
            t, i = x[1], x[2]
            i = self.fusionnes.get(i, i)
            if m == "POST":
                e = corps["properties"].get("email")
                pris = next((k for k, v in self.o["contacts"].items() if e and v.get("email") == e), None) if t == "contacts" else None
                if pris:
                    return J({"message": f"Contact already exists. Existing ID: {pris}"}, 409)
                self.suivant += 1
                self.o[t][str(self.suivant)] = {k: str(v) for k, v in corps["properties"].items()}
                return J({"id": str(self.suivant)}, 201)
            if i not in self.o[t]:
                return J({"message": "absent"}, 404)
            if m == "DELETE":
                del self.o[t][i]
                return httpx.Response(204)
            if m == "PATCH":
                self.o[t][i] |= {k: str(v) for k, v in corps["properties"].items()}
            return J(self._f(t, i))
        return J({})


def brancher(monkeypatch, hs):
    """Tous les clients httpx des modules vont vers le faux HubSpot ; jeton présent, aucune attente."""
    import v3, v3_hubspot as HS, v3_envoi_hubspot as H
    monkeypatch.setattr(httpx, "AsyncClient", lambda **kw: VRAI(transport=httpx.MockTransport(hs)))
    monkeypatch.setattr(v3, "HUBSPOT_TOKEN", "jeton")
    monkeypatch.setattr(HS, "PAUSE", 0); monkeypatch.setattr(HS, "PAUSE_RECHERCHE", 0); monkeypatch.setattr(H, "PAUSE", 0)
    return hs


def lancer(fonction):
    """Exécute fonction(client) dans une boucle neuve."""
    import asyncio
    async def go():
        async with httpx.AsyncClient() as c:
            return await fonction(c)
    return asyncio.run(go())
