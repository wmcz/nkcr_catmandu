# Upgrade WikibaseIntegrator 0.12.15 → 0.15.0

Větev `123-wikibaseintegrator-0-15`. Na Mac mini zatím nenasazeno.

## Proč
0.14 přineslo retry podle příčiny chyby (#1095): HTTP 429 z MediaWiki API se opakuje, `Retry-After` se čte i jako datum, výpadek spojení / 5xx skončí po ~15 s místo 100 min. Dál obnova ztracené session (#999, #1086) a opakování read timeoutu u čtení (#1096).

## Změny v kódu
- `MissingEntityException` je v 0.15 jen zastaralý alias `NonExistentEntityError` (#1226): import a `except` v `main.py` odstraněny, `PERMANENT_ERRORS` jen s `NonExistentEntityError`.
- `wbi_helpers.default_session` / `helpers_session` jsou zastaralé, session je teď pro každé vlákno (#981). Místo `apply_api_timeout()` na nich se nastavuje `wbi_config['TIMEOUT'] = API_TIMEOUT`; WBI ho předává každému požadavku včetně obnovy tokenu. `apply_api_timeout()` na session bota zůstává jako pojistka (8denní zaseknutí na socketu v CLOSE_WAIT).
- `_Login` → veřejné `BaseLogin` (#1202).
- `write_item`: výchozí `max_retries` je v 0.14+ 20 a počítá celkový počet pokusů bez čekání po posledním. `MAXLAG_WRITE_RETRIES` 3 → 4 (pořád ~30 s), čekání při lagu databáze dostává explicitně `MAXLAG_WAIT_RETRIES = 1000` jako dřív.
- `wbi_config` jako globální nastavení dál platí (#1227), `Claims.add()` voláme všude s explicitním `APPEND_OR_REPLACE`, takže změna výchozí hodnoty (#926) nás netýká.

## Ověření
- 69 offline testů prochází (`test_api_retry`, `test_deferred_rows`, `test_cleaners`, `test_sparql_loader`, `test_name_lookup`), bez DeprecationWarning z WBI.
- Debug běh nad `test.csv` (bez zápisu): OAuth 2 přihlášení, načtení SPARQL a položky prošlo, navržené P106 Q520549 a P101 Q1069 u Q137551860 opravdu chybí.
- `get_json()` po `add_new_field_to_item_wbi`: nové tvrzení bez `id`, s referencí P248/P691, už existující hodnota se nepřidá podruhé.
- Neověřeno: skutečný zápis (`wbeditentity`) s 0.15 a chování při maxlagu v ostrém běhu.

## Nasazení (mezi dvěma běhy)
`git pull` a `venv/bin/pip install wikibaseintegrator==0.15.0` na Mac mini. Návrat: `pip install wikibaseintegrator==0.12.15` a master před merge.

Nasazeno 8. 12. 2026 v 19:15 po skončení běhu `run-20261208-015135` (exit 0, 17 h 19 min, 412 zápisů bez maxlagu, nic odloženého). Master `d796378`, na Mac mini WBI 0.15.0, 38 offline testů prochází, čtecí smoke test (OAuth 2 přihlášení jako Frettiebot, `item.get` Q555628) prošel. První ostrý zápis s 0.15 udělá launchd běh 9. 12. ve 14:08 – zkontrolovat jeho log.

## První ostrý běh s 0.15 (9.–10. 12. 2026)
Běh 9. 12. ve 14:08 spadl ještě před zápisy na vyčerpané lokální porty Mac mini (viz `2026-12-09-launchdaemon.md`). Ostrý běh s 0.15 je až `run-20261209-210343.log`, první pod LaunchDaemonem:
- exit 0, 8 h 18 min (21:03 → 5:22); běh 8. 12. trval 17 h 19 min kvůli lagu query service.
- 159 uložených položek (`Czech-Authorities-Sync`, podle usercontribs), žádná maxlag odmítnutí, 0 zápisů bez maxlagu (8. 12.: 412), 0 odložených.
- 0 tracebacků (8. 12.: 448, šlo o šum `MaxRetriesReachedException` při maxlagu), žádné `TypeError`/`AttributeError`/`ImportError`.
- `ERROR:main` 69× se stejným složením jako 8. 12.: 54× nepovolená instance, 8× smazaná položka (v 0.15 text „The entity … is missing (deleted?)“ místo „The MW API returned that the entity was missing.“), 3× blacklist (nově Q104378954 – Holly Arrow), 2× neexistující soubor na Commons, 2× nenalezená entita.
- SPARQL načítání: 6× 429 a 17× 5xx, vše prošlo opakováním; 5× backoff WBI u dotazu na podtřídy povolání, 1× 503 z API.

Závěr: 0.15 se v ostrém provozu chová stejně jako 0.12, zápisy i chybové větve fungují.
