# Aktualizace knihoven (12. 12. 2026)

Větev `123-library-upgrade` z masteru. Jirka schválil 11. 12., začalo se po doběhnutí běhu 12. 12.

## Výchozí stav
Projekt neměl `requirements.txt`. První commit (3753fce) je `pip freeze` produkčního venvu na Mac mini, takže se dá kdykoli vrátit: `venv/bin/pip install -r requirements.txt` z tohoto commitu.

Mezi tím 12. 12. odpoledne `brew upgrade` na Mac mini zvedl Python 3.14.0 → 3.14.11. Bottle počítal s novější systémovou libexpat (chyběl symbol `_XML_SetAllocTrackerActivationThreshold`) a na macOS 26.2 nefungoval `pyexpat`, tedy ani `pip`. Vyřešila to aktualizace macOS na 27.2.1 (expat 2.7.4). Venv běží přes symlink na `/opt/homebrew/opt/python@3.14`, takže patch verzi Pythonu převezme sám.

## Co se zvedlo
- patch/minor: certifi, charset-normalizer, idna, urllib3 2.8, requests 2.34, mwparserfromhell 0.7.3, numpy 2.5, python-rapidjson 1.26, pytz, tzdata, packaging 26, PyJWT, pytest, pluggy
- major: pandas 3.1, oauthlib 4, ujson 6, simplejson 4, python-dateutil 4, pywikibot 11.10
- WikibaseIntegrator 0.15.0 už byl aktuální

## Úpravy kódu
- `tools.load_nkcr_items` čte všechny sloupce jako `str`. pandas 3 odmítne `fillna('')` na sloupci, který načetl jako float (prázdný sloupec v chunku, např. 151a). pandas 2 jen varoval – to byl ten FutureWarning v každém produkčním logu.
- `mySparql.py`: pywikibot 11 zrušil `pywikibot.backports.Dict`, místo něj vestavěný `dict`.

## Jak se ověřovalo
Scratch venvy s Pythonem 3.14, každá major verze nejdřív zvlášť, pak všechno dohromady.
- testy `test_cleaners`, `test_deferred_rows`, `test_api_retry`, `test_name_lookup`, `test_sparql_loader` (69) – všude prošly
- zkušební běh `main.py` nad 50 reálnými řádky z `output.csv` (konec souboru + náhodný vzorek) s `debug=False`, ale `tools.write_item` i `BaseEntity.write` nahrazené výpisem, takže se poskládají claimy, ale nic se nezapíše. Varianta s uměle přidanými hodnotami u 3 řádků dává na všech verzích stejné zápisy (P101, P106, P1412).
- celý `output.csv` (999 754 řádků) přes `iterate_rows`: hash řádků shodný pro původní kód na pandas 2, nový kód na pandas 2 i na pandas 3
- přihlášení na finální sadě (jen čtení): Frettiebot, práva bot a edit, CSRF token

## Neověřeno / známé
- skutečný zápis na Wikidata se zkoušel jen přes přihlášení a token; první ostrý běh po nasazení je potřeba zkontrolovat
- `test_tools.py` padá už na masteru (volá neexistující `tools.get_claim_from_item_by_property`), `test_property_processor.py` visí (živé API) – obojí bylo před upgradem
- pywikibot se za běhu reálně nevolá: `mySparql` a `pywikibot_extension` jsou jen importované (mrtvý kód), pywikibot tedy hlavně načte `user-config.py`

## Nasazení
Až po Jirkově potvrzení, mezi běhy:
```
cd ~/htdocs/nkcr_catmandu && git pull
venv/bin/python -m pip install -r requirements.txt
venv/bin/python -m pip check
```
Návrat: `git checkout 3753fce -- requirements.txt && venv/bin/python -m pip install -r requirements.txt` (a vrátit kód o commity caa0f57 a 86b8a36, pokud by se vracel i pandas nebo pywikibot – nový kód ale běží i na starých verzích).

## První ostrý běh (13. 12. 2026)
- `exit=0`, trvalo 13 h 6 min (12. 12.: 10 h 58 min). Prodloužení jde na SPARQL: 62 opakovaných dávek kvůli 502/429 z query služby (12. 12.: 20), dávka 1175/1289 o 1,5 h později.
- Uloženo 256 položek (12. 12.: 227), první zápis ve 12:13; všechny se summary „Update NK ČR – …“ a tagem `Czech-Authorities-Sync`. Nový dump (1289 dávek místo 1288).
- 0 tracebacků, 0 FutureWarning, 70 `ERROR:main` (stejně jako 12. 12.).
- Nové jen `_ConfigurationDeprecationWarning` z pywikibot 11: `absolute_import` a `division` v `user-config.py` na Mac mini – neškodné, lze smazat.
- Běhy 14. 12. (8 h 57 min) a 15. 12. (9 h 21 min) taky `exit=0`, 0 tracebacků, 69 `ERROR:main`.
