# Changelog

## 0.1.0 – 2026-12-14
- Viac hostov M31 v jednej aplikácii, každý vlastné spojenie a vlastné zariadenie v HA.
- Počet vstupov sa zistí automaticky (host + rozširujúce moduly, max. 256).
- Názvy entít modul_ip_entita: `binary_sensor.m31_24_di1`, `event.m31_24_di1`.
- Udalosti ako MQTT `event` entity: `press`, `hold`, `release`.
- Hardvérové počítadlá hrán ako poistka: stlačenie kratšie ako perióda čítania sa doplní (`recovered`).
- Výpadok internej zbernice M31 sa rozpozná a v logu je návod na opravu.
