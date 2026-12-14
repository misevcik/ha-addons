# Home Assistant aplikácie (add-ons)

Pridanie do Home Assistant: **Nastavenia → Aplikácie → Obchod s aplikáciami → ⋮ → Repozitáre**
a vložiť `https://github.com/misevcik/ha-addons`.

| Aplikácia | Popis |
|---|---|
| [M31 Bridge](m31_bridge/DOCS.md) | Rýchle čítanie vstupov Ebyte M31 (viac hostov, 4×DI16 a viac) do HA cez MQTT |

Aktualizácia: zmena v repozitári + zvýšená `version` v `config.yaml` → HA ponúkne „Aktualizovať“.

## Vývoj

```bash
m31_bridge/run_tests.sh      # testy proti falošnému M31, bez hardvéru a bez MQTT
```
