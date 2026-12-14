"""Texte envoyé à Notion : 2 000 unités UTF-16 au plus par morceau (un émoji compte pour 2). 14/12/2026."""
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import v3_memoire as MEM


def utf16(s):
    return len(s.encode("utf-16-le")) // 2


def test_morceaux_avec_emojis():
    lien = "www.linkedin.com/in/xavier-bailly-🧮🤝📈🔗-a14433"
    decisions = [{"nom": f"Contact {i}", "linkedin": lien, "statut": "absent des dirigeants Sales Navigator"}
                 for i in range(60)]
    texte = json.dumps(decisions, ensure_ascii=False)
    rt = MEM._txts(texte)["rich_text"]
    assert all(utf16(m["text"]["content"]) <= 2000 for m in rt)
    assert "".join(m["text"]["content"] for m in rt) == texte


def test_txt_court_et_long():
    assert MEM._txt("abc")["rich_text"][0]["text"]["content"] == "abc"
    long = "🔗" * 1500
    assert utf16(MEM._txt(long)["rich_text"][0]["text"]["content"]) <= 2000
    assert MEM._txt("")["rich_text"][0]["text"]["content"] == ""


if __name__ == "__main__":
    test_morceaux_avec_emojis()
    test_txt_court_et_long()
    print("ok")
