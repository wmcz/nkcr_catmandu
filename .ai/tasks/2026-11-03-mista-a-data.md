# Místa narození/úmrtí a data se přidávají vedle existujících

Podnět: kolega upozornil, že bot přidává P19/P20, i když položka už místo má, a že se vkládají méně přesná data. Příklad: Q554521 (diff 2563173054) – P20 Paříž vedle existujícího Q2873566.

## Zjištění (editace Frettiebota s tagem od 1. 9. 2026)
- P19: 455 editací, z toho 118 na položce, která už místo narození měla. P20: 167, z toho 51.
- Některá místa bot vkládá opakovaně (Q554521 P20 Paříž 28., 29. a 31. 10.) – někdo je maže a bot je druhý den vrátí.
- Data: 345 editací P569/P570, 14 na položce s existujícím datem. Ve všech bot přidal **přesnější** datum; u 10 z nich přitom původní méně přesné tvrzení smazal (`claims.remove(prop)` v `PropertyProcessorDates`). Méně přesné datum vedle přesnějšího bot v tomhle období nepřidal – případy typu Q140763903 vznikly tak, že přesné datum doplnil někdo jiný až po botovi, u Q93433840 rok vložil v roce 2021 účet Frettie přes QuickStatements.

## Změna
- `PropertyProcessor370a` (P19) a `PropertyProcessor370b` (P20): `single_value = True` – přidá se jen tehdy, když položka nemá žádnou hodnotu (v jakémkoli ranku), a nejvýš jedna. P937 a jazyky dál přidávají víc hodnot.
- `PropertyProcessorDates`: datum se přidá jen tehdy, když položka pro danou vlastnost žádné datum nemá; z řádku se bere nejpřesnější. Existující datum se už nikdy nemaže ani nenahrazuje.
- `BasePropertyProcessor.item_has_claim()`; odstraněna nepoužívaná `get_qid_claims_direct_from_wd_by_precision()`.

## Ověření
- Offline test s `ItemEntity`: existující P19 → nic nepřidá; prázdné P19 se dvěma hodnotami → přidá jen první; P937 dál přidává; existující den → rok nepřidá; existující rok → den nepřidá a rok nesmaže; 678a bez dat → přidá nejpřesnější P569 a P570.
- Offline testy: 58 prošlo, 5 padá stejně jako před změnou (zastaralé testy v `test_tools.py`, volají neexistující `get_claim_from_item_by_property` a `is_item_subclass_of_wbi` bez `context`).
