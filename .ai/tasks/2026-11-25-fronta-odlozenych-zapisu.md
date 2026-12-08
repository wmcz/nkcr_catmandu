# Fronta odložených zápisů (maxlag)

## Proč
Běh 23.–24. 11. 2026 na Mac mini trval 28 h 25 min, takže launchd zahodil slot 24. 11. ve 14:08. Zápis do Q4302838 (Valentyn Moroz, `js20020812440`, P101 → Q113209507 literární tvorba) se během maxlagu od 1:03 do 3:58 opakoval 1000× po 10 s a pak skončil `MaxRetriesReachedException`. Položka se ztratila až do dalšího běhu.

## Co je hotové
- `tools.iterate_rows(chunks, deferred)` vrací řádky CSV (bez prázdného `100a`) jako `(row, is_retry)`. Na konci jednou projde řádky, které volající přidal do `deferred`.
- `main.py`: když zápis skončí `MaxRetriesReachedException`, uloží se do fronty kopie původního řádku (`original_row`) a na konci běhu se řádek zpracuje znovu. Processor sloupce v `row` přepisuje na místě (`processor.py:146`, `173`), proto jde do fronty kopie. Druhé selhání se jen zaloguje.
- Při opakování se položka načte z Wikidat znovu a projde stejnými kontrolami (blacklist, P31, deprecated P691) jako v hlavním průchodu.
- `max_retries` se neměnilo: při maxlagu stojí zápisy na celých Wikidatech, kratší limit by jen ztratil víc položek.
- Test: `test_deferred_rows.py` (bez sítě).

## Neověřeno
- Skutečný běh s odloženým zápisem. V debug režimu se nezapisuje, takže `MaxRetriesReachedException` nenastane. Ověří se v logu (`Deferring … to the end of the run`, `Retrying N deferred writes`).
- Nasazeno na Mac mini 8. 12. (`8a675cc`), projeví se od běhu po tom, který začal 6. 12.

## 2026-12-08: logování lagu, maxlag zůstává
- Běh od 6. 12. stojí na maxlagu: lag query service `wdqs1018` 1341 s po vydělení 60 (~22 h), db lag ~0,5 s. Dlouhé blokády i 13.–14. 11., 15.–23. 11., 23.–24. 11.
- `tools.log_maxlag` (response hook na session z `oauth2_login`) loguje skutečnou hodnotu lagu, typ a host. WBI loguje jen délku spánku.
- Jirka nejdřív nechal `maxlag=5`, pak rozhodl: když blokuje jen lag query service, zapisovat bez maxlagu, nejvýš jednou za 30 s. Riziko (pravidla Wikidat, možná blokace bota) zná.
- `tools.write_item`: zápis s `maxlag=5` a 3 pokusy (~30 s). Když selže a poslední odmítnutí mělo `type=wikibase-queryservice`, zapíše bez maxlagu (`maxlag=0`) a mezi takovými zápisy drží odstup `FORCED_WRITE_INTERVAL` (30 s). Lag databáze nebo rate limit se dál čeká s plnými 1000 pokusy WBI.
- Ruční ověření formátu odpovědi: POST `wbeditentity` s `maxlag=5` vrací `{"error":{"code":"maxlag",…,"type":"wikibase-queryservice"}}`, hook na to sedí. Zápis bez maxlagu v ostrém běhu zatím neověřen.
