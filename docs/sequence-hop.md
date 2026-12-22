# Hop op HopOS: de volgorde

Wat Hop als bewoner van HopOS doet, in de volgorde waarin het gebeurt, met de
reden waar die er is. De code wint. Herschreven op 22-12-2026, tegen de code
na 3.2.1; de leesronde van 25-10 met haar fouten- en kandidatenlijst staat op
tag v3.2.1. De besluiten waar labels als H1, S4 en O9 naar wijzen, staan in
[besluiten.md van HopOS](https://github.com/hop-os/HopOS/blob/main/docs/besluiten.md).

Niet hier: de daemon op een host (`agentd`), de apps en de kern-kant
(`docs/sequence-hopos.md` in HopOS).

## 1. Het geheel

- **Eén eigenaar.** De `Node` (agent, leader, runner, de twee API's) leeft in
  één taak. Wie iets wil, stuurt een bericht: de werkers via de `Hub`, de
  andere taken via hun rij en de `Inbox`.
- **De eigenaar wacht niet op het net**, wel op de kern (`.await` op de
  hoofdverbinding). Eén uitzondering: de download van een flipbundel of een
  nieuw Hop-image (§7).
- **Een kern die niet antwoordt, is fataal** (H1), bij de start en daarna:
  `HOP_FATAL step=<stap>`, een exitcode per soort (H9), en de watchdog reset
  de node.
- **Wat omvalt, wacht op één timer** (§6).

| Taak | Wacht op | Naar de kern |
| --- | --- | --- |
| eigenaar | een verzoek, een bericht, een brok, de stop-bel, de tik (1 s) | de hoofdverbinding |
| store | `NEXT_STORE`, 4 s per keer: store-calls van de apps, en nieuws op de console | een eigen verbinding |
| download | een opdracht | geen |
| probe | een controle; zonder `health_check` nooit | geen |
| klok | een uur, of 5 min na een mislukte meting | geen |
| lease, staat, link, dispatch (alleen in een cluster) | hun rij | geen |
| acceptor en vier werkers, per poort | een verbinding | geen |

De kern geeft Hop drie verbindingen (`MAX_HOP_CONNS`): deze twee, en één plaats
voor de herverbinding van applib.

## 2. De start (`resident` in `agentd-hopos/src/main.rs`)

1. `HOP_BOOT`, en `appnet::up`.
2. Alle config, vóór de eerste spawn (H2): `BootConfig`, `ClusterConfig`,
   `advertised`. Een node die stil standalone draait naast zijn cluster, is een
   tweede leader.
3. De init-jobs (de env, anders `/hop/init-jobs.json`), getoetst (H7), en de
   staat van de vorige Hop, alleen gelezen (`STATE_GET`). Onleesbaar is fataal
   (H3): leeg beginnen zou de veger elke app laten stoppen.
4. De klok: één SNTP-meting en `SET_CLOCK`. Hij moet lukken. Na een herstart
   zegt de staat dat hij al staat (H5). Vóór alles wat naar buiten gaat: een
   keten en een lease rekenen op de wandklok.
5. De store-taak en de downloadtaak; in een cluster de vier taken ervan.
6. **Overnemen, dan vegen.** `Node::restore` neemt de kooien over die de kern
   als draaiend meldt, `sweep_strays` stopt wat van niemand is. Omgekeerd
   stopt de veger elke app.
7. De probe-taak en de kloktaak.
8. In een cluster de boot-claim. Standalone, en alleen bij een schone staat, de
   init-jobs.
9. De poorten binden, acceptors en werkers, `HOP_UP`.

## 3. De lus en de tik

Een ronde: de bus leeg, een klokmeting, de `Inbox`, de tik als hij aan de beurt
is, en dan wachten. Bij het wachten gaat de stop-bel voor (wat daarna komt, kent
de volgende Hop niet), en een brok vóór de bus, zodat een drukke API een
download niet tegenhoudt.

De tik, elke seconde:

1. om de 5 s de stand van de kern en van Hop zelf (`SLOT_STATUS`);
2. leidt deze node: de eigen heartbeat, en om de 10 s de tik van de leader (dode
   agents, en om de derde een vangnet-reconcile);
3. de agent: herstarts en wachttijden die om zijn, en om de 5 s een poll per
   draaiende taak, met zijn gezondheidscontrole;
4. de acties die daaruit volgen;
5. de cluster: de lease vernieuwen op een derde van zijn duur, de verkiezing, de
   snapshot.

De logs komen niet van de tik: de store-taak meldt nieuws op de console, en de
eigenaar leest haar leeg en verdeelt haar per slot (H8).

Zonder werk is dat, met N apps, 2N + 2 calls per 5 s en één lange wacht per
4 s. Een open stroom (`/v1/events`, een log) vraagt elke 0,5 s wat er bij kwam.

## 4. De staat bij de kern

De jobs, de taken met hun kooi, standalone de staat van de leader, en of de klok
staat. Hop schrijft hem op één moment: rond een herstart (vlak vóór
`HOP_RESTART`, bij het vertrek, en bij de stop-bel). Er is één lezer, de
volgende Hop (S4). Hij staat in kerngeheugen en sterft met de boot: op schijf
werd een taak van een vorige boot een spook op andermans slot (02-10).

## 5. Van jobspec tot app

1. `POST /v1/jobs` op de leader-poort; op de agent-poort geeft Hop hem door.
   De leader toetst, bewaart en plaatst.
2. De eigen agent toetst de som van cores en geheugen, maakt een taak en vraagt
   een start. Een agent op een andere node krijgt een `POST /run` via de
   dispatch-taak; de relay antwoordt de leader alvast "aangenomen".
3. De downloadtaak haalt één image tegelijk, en geeft de lengte en de brokken als
   berichten. Bij de lengte vraagt de eigenaar een slot (`START_SLOT`): de
   kern kiest het, want hij kent de bewoners die een flip overleefden. Een
   minuut zonder byte is een mislukte download (`runner::artifact::SILENCE`):
   een flip breekt de open verbindingen, en dat zegt niemand.
4. Elke brok gaat met `STREAM_IMAGE` de kern in. Alleen de laatste byte mag
   "geplaatst" geven; elke andere telling is een stop.
5. De taak draait: `HOP_JOB_PLACED`, en een melding op `/v1/events`.

Elke start, ook een herstart, haalt het image opnieuw. De jobspec draagt geen
som van het artifact; Hop toetst alleen de lengte.

## 6. Wat omvalt: één timer

Een crash, een mislukte download of start, een mislukte gezondheidscontrole en
een weigering van de kern gaan allemaal langs `Agent::next_try`
(`agent/src/node.rs`): 1, 2, 4, 8, 16 en dan 30 s, met jitter in de bovenste
helft. Een crash probeert het de eerste keer meteen. Na `restart_window` (5 min)
stabiel draaien begint de teller opnieuw.

**Een taak die draaide of startte**, houdt zijn plek en wacht op de node:
niemand krijgt de ruimte die hij zo terugpakt (26-07).

**Een taak die de kern niet kan plaatsen**, gaat terug naar de leader
(`unplaceable`):

- zijn ruimte is vrij, en de leader probeert meteen de andere nodes;
- deze node weigert de job tot zijn stap om is (429; geen 503, want bij "vol"
  verdringt de leader een buurman), en belt dan (`retry`), waarna de leader
  opnieuw kijkt;
- hij geeft nooit op: het kost geen `max_restarts`;
- een andere spec en een delete wissen de wachttijd.

De relay onthoudt daarnaast wie deze leader-tik nee zei. Dat is geen tweede
timer: hij antwoordt de leader vóór de agent dat doet, en zonder dat geheugen
koos de reconcile na een weigering dezelfde agent opnieuw.

**Gezondheidscontroles** (`agent/src/health.rs`, dezelfde regels als op een
host) hebben twee fasen: tot het eerste goede antwoord telt alleen
`initial_timeout`, daarna `failure_threshold` missers op rij. De probe-taak
vraagt het slot-adres van de app, met een termijn; een app die hangt, houdt de
eigenaar niet op. Een `file`-check kan niet op HopOS, en `apply` zegt dat.

## 7. De herstart van Hop, en de flip

**`POST /restart`:** een nieuw image gaat rauw in een slot, dan de staat naar de
kern, dan `HOP_RESTART`. Zonder staat geen herstart. Neemt de kern hem aan, dan
wacht Hop tot zijn 202 de deur uit is (hoogstens 1 s), legt de staat een laatste
keer neer en keert terug. De volgende Hop begint bij §2. Binnen de 30 s van de
lease en de agent-timeout merkt de cluster niets.

**`POST /flip`:** alleen warm. De bundel gaat rauw in een slot, dan `FLIP`; de
202 pas na het ja van de kern. Hop draait door, en de kern legt de verbinding
klaar vóór Hop een beurt krijgt.

De eigenaar wacht op beide downloads. In die tijd staan de API, de tik en in
een cluster de lease stil.

## 8. De cluster

Alleen met `hopos.lock.type=s3`. De lease is een voorwaardelijke schrijf op één
object: wie de laatste ETag heeft, schrijft.

- **Volger:** om de 10 s een registratie of heartbeat bij de leader. Na vier
  mislukte tikken claimt hij de lease. Na zeven stopt hij zijn taken, tenzij de
  opslag zegt dat niemand leidt (traqqr, 08-09).
- **Leider worden:** de lease, dan de gecommitte staat, en pas daarmee gaat de
  API open. Is de staat niet te lezen, dan leidt hij niet en laat hij de lease
  los (H4).
- **Leiden:** de lease is een timer. Vernieuwen loopt ernaast, want een PUT kan
  seconden duren (Bunny, 08-09). Een andere eigenaar in de lease is meteen
  aftreden: eerst de leader-helft dicht, dan de lease los.
- **Een agent komt terug:** wat de cluster intussen elders plaatste, stopt op
  de terugkeerder.
- **Opslag onbereikbaar:** de leider blijft leiden zolang hij agents ziet. Zijn
  eigen agent telt mee, dus uit zichzelf treedt hij dan niet af. Op HopOS reset
  een node zonder netwerk (Derek, 22-12); op een host doet niets dat.

## 9. Bekend en zo gelaten

- De eigenaar wacht op de download van een bundel of image (§7).
- De dispatch-taak is serieel: een stop naar een dode agent houdt een `run`
  daarna tot 60 s op.
- De poorten binden pas na het overnemen en vegen; de kern geeft een nieuwe
  Hop daar 15 s voor.
- Standalone registreert de eigen agent zich na een herstart twee keer.
