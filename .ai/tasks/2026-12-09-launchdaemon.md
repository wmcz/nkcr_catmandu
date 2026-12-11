# Spouštění přes LaunchDaemon místo LaunchAgentu

## Proč
9. 12. 2026 se Mac mini po 120 dnech bez restartu dostal do stavu, kdy mu došly lokální porty: 31 869 spojení ve `TIME_WAIT` se nikdy neuvolnilo (zřejmě chyba macOS s přetečením časovače TCP po ~49,7 dne uptime). Běh 9. 12. spadl ve 14:26 na `[Errno 49] Can't assign requested address` při přihlášení na Wikidata, `git pull` neprošel ani přes ssh, ani přes https.

Restart porty uvolnil, ale Mac mini pak stál na odemknutí FileVaultu. Disk šel odemknout přes ssh heslem (macOS nabízí „This system is locked…“), jenže tím se nikdo nepřihlásil. LaunchAgent žije v doméně `gui/501`, která vzniká až grafickým přihlášením, takže by se běh nespustil, dokud se někdo nepřihlásí přes Remote Desktop.

## Změna
- `launchd/launched.nkcr_catmandu.plist` je teď LaunchDaemon: `UserName` jirisedlacek, `GroupName` staff, v `EnvironmentVariables` navíc `HOME` a `USER` (daemonu je launchd nenastaví a potřebuje je wrapper kvůli logům, plenv shim i pywikibot). Label, plán (14:08) i wrapper zůstávají.
- `launchd/nkcr_status.sh` hledá job v doméně `system` a plist v `/Library/LaunchDaemons`; nápovědy k ručnímu spuštění mají `sudo`. `launchctl print system/…` funguje i bez roota.

## Nasazení (jen když neběží žádný běh – bootout agenta by běžící běh zabil)
```
launchctl bootout gui/$(id -u)/launched.nkcr_catmandu
mv ~/Library/LaunchAgents/launched.nkcr_catmandu.plist ~/launched.nkcr_catmandu.agent.plist.bak
cd ~/htdocs/nkcr_catmandu && git pull
sudo cp launchd/launched.nkcr_catmandu.plist /Library/LaunchDaemons/
sudo chown root:wheel /Library/LaunchDaemons/launched.nkcr_catmandu.plist
sudo chmod 644 /Library/LaunchDaemons/launched.nkcr_catmandu.plist
sudo launchctl bootstrap system /Library/LaunchDaemons/launched.nkcr_catmandu.plist
launchd/nkcr_status.sh
```
`sudo` chce heslo, takže to musí pustit Jirka sám v terminálu. Návrat: `sudo launchctl bootout system/launched.nkcr_catmandu`, smazat plist z `/Library/LaunchDaemons` a vrátit agenta z `.bak` (`launchctl bootstrap gui/$(id -u) …`).

## Neověřeno
Běh pod daemonem zatím neproběhl. Ověřit první běh: wrapper zapíše log do `~/Library/Logs/nkcr_catmandu/`, catmandu přes plenv shim najde Perl, Python najde `oauth2_credentials` a pywikibot `user-config.py`.

## Na příště
Plánovaný restart dělat přes `sudo fdesetup authrestart` (disk se odemkne sám) a Mac mini restartovat jednou za měsíc nebo dva, ať se porty znovu nevyčerpají.

## Nasazeno 9. 12. 2026 ve 21:03
Daemon načtený v `system` (`username = jirisedlacek`), ruční `kickstart` spustil běh `run-20261209-210343.log`: wget i catmandu přes plenv shim bez přihlášení fungují. Předchozí ručně spuštěný běh pod agentem (20:54) ukončil `bootout` ještě v catmandu, zámek nezůstal. Záloha agenta je v `~/launched.nkcr_catmandu.agent.plist.bak`. Python část (OAuth, zápisy) ověří až průběh tohoto běhu.

## Start v 6:08 místo 14:08 (11. 12. 2026)
Běh 11. 12. jsem po 7 h 30 min ukončil (`kill -TERM` na `main.py`, wrapper zapsal `exit=143`, zámek uklidil), aby nezapsal do Q42308251, kterou jsem mezitím dal do blacklistu. Plán je přesunutý na 6:08 (commit 445c35d). Dump `aut.xml.gz` vychází jednou týdně (naposledy v sobotu 5. 12. ve 21:00), na denní hodině tedy nezáleží. Ráno je navíc menší provoz na WDQS. Změna v repu nestačí: launchd čte kopii v `/Library/LaunchDaemons`, takže je potřeba znovu `sudo cp` + `bootout` + `bootstrap` (viz výše).
