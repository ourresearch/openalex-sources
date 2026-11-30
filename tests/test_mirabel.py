from jobs.mirabel import rows

TITRES = [{
    "id": 324, "titre": "Politique africaine",
    "issns": [{"issn": "0244-7827"}, {"issn": "2271-7404"}, {"issn": "0244-7827"}],
    "liens": ["https://www.wikidata.org/wiki/Q3396707", "https://openalex.org/sources/S129050153"],
}]
ACCES = [
    {"id": 1, "titreid": 324, "revueid": 324, "ressource": "Cairn.info", "ressourceid": 3, "contenu": "Intégral",
     "diffusion": "libre", "datedebut": "1999", "datefin": "", "embargoinfo": "P1Y",
     "dateinfo": "Accès avant une date barrière mobile de 1 année", "lacunaire": False, "selection": False,
     "url": "https://shs.cairn.info/revue-politique-africaine"},
    {"id": 2, "titreid": 999, "revueid": 999, "ressource": "Persée", "contenu": "Intégral", "diffusion": "libre",
     "datedebut": "1981", "datefin": "1998", "lacunaire": True, "selection": False, "url": ""},
]


def test_rows():
    a, b = rows(TITRES, ACCES)
    assert a["issns"] == ["0244-7827", "2271-7404"] and a["mirabel_source_id"] == 129050153
    assert a["start_date"] == "1999" and a["end_date"] is None and a["embargo"] == "P1Y"
    assert a["platform"] == "Cairn.info" and a["content"] == "Intégral" and a["diffusion"] == "libre"
    assert b["title"] is None and b["issns"] == [] and b["mirabel_source_id"] is None
    assert b["is_incomplete"] and b["embargo"] is None and b["url"] is None and b["platform_id"] is None
