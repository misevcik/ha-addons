# M31 Bridge

Číta digitálne vstupy modulov **Ebyte M31** (host + rozširujúce moduly DI16) cez Modbus TCP
každých 30 ms a posiela ich do Home Assistant cez MQTT. Vstavaná Modbus integrácia HA vie čítať
najrýchlejšie raz za sekundu, čo je na nástenné tlačidlá málo.

## Predpoklady

- doplnok **Mosquitto broker** a integrácia **MQTT** v Home Assistant,
- M31 so statickou IP v sieti, ktorú HA vidí; interná zbernica beží (žltá LED **BUS** svieti).

## Nastavenie

```yaml
modules:
  - host: 192.168.0.24
  - host: 192.168.0.26
poll_ms: 30
counter_ms: 200
hold_ms: 500
```

| Voľba | Význam |
|---|---|
| `modules` | Jeden riadok na každý host M31. Stačí `host`. Voliteľne `id`, `port` (502), `unit` (Modbus adresa, 1), `invert` (rozpínacie tlačidlá). |
| `poll_ms` | Ako často sa čítajú všetky vstupy hosta – jedným dopytom. |
| `counter_ms` | Kontrola hardvérových počítadiel (poistka). `0` = vypnuté. |
| `hold_ms` | Po akom čase držania príde udalosť `hold`. |

**Počet vstupov netreba zadávať** – aplikácia ho pri štarte zistí z modulu. Host so 4× DI16
má 80 vstupov. Po pridaní ďalšieho DI16: spárovať (dvojklik na Reload) a reštartovať aplikáciu.

**Názvy** podľa vzoru modul_ip_entita: `192.168.0.24` → `m31_24`. Ak by dva hosty mali rovnaké
posledné číslo IP, nastav jednému `id` (napr. `m31_24b`).

## Čo vznikne v Home Assistant

Každý host je samostatné zariadenie **M31 192.168.0.24** a pre každý vstup má:

| Entita | Význam |
|---|---|
| `binary_sensor.m31_24_di1` | stav vstupu (zopnuté / rozopnuté) |
| `event.m31_24_di1` | udalosti tlačidla: `press`, `hold`, `release` |

- `press` príde hneď pri zopnutí – na to reaguje svetlo.
- `hold` príde raz po `hold_ms` držania (napr. stmievanie).
- `release` príde pri každom pustení.

Ak hardvérové počítadlo modulu ukáže stlačenie, ktoré čítanie nezachytilo (ťuk kratší ako
`poll_ms`), aplikácia ho doplní ako `press` + `release` s atribútom `recovered: true`.

### Príklad automatizácie

```yaml
triggers:
  - trigger: state
    entity_id: event.m31_24_di1
    not_from: unavailable
conditions:
  - condition: state
    entity_id: event.m31_24_di1
    attribute: event_type
    state: press
actions:
  - action: light.toggle
    target:
      entity_id: light.obyvacka
```

## Dôležité

- **Počítadlá smie čítať len táto aplikácia** – čítaním sa nulujú. Nič iné (Modbus integrácia HA,
  skripty) nesmie čítať registre `0x2CEC…`. Ak treba, vypni ich tu cez `counter_ms: 0`.
- Ak modul odpovedá, ale nehlási žiadne vstupy, **spadla mu interná zbernica** (žltá BUS nesvieti).
  Stáva sa to po reštarte cez Modbus. Oprava: vypnúť a zapnúť napájanie, potom **dvojklik na
  Reload** (otvor pod USB-C). Tlačidlo **nedržať 5–10 s** – to vráti výrobné nastavenia vrátane IP.
- Pri výpadku jedného hosta sú jeho entity nedostupné, ostatné hosty bežia ďalej.

## Ladenie z notebooku

Ten istý program beží aj mimo HA (Python 3.11+, bez knižníc):

```bash
python3 m31_bridge.py --host 192.168.0.24 --print        # vypisuje udalosti
python3 m31_bridge.py --host 192.168.0.24 --diag         # + časovanie po Ctrl-C
python3 m31_bridge.py --host 192.168.0.24 --set-filter 10
```
