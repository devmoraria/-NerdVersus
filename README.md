# 🌌 Multiverse Data Architecture & Analytics

Projeto de engenharia e análise de dados end-to-end utilizando **MongoDB**. O objetivo foi transformar uma base bruta e heterogênea de personagens de múltiplos universos em um ecossistema analítico de alta performance, aplicando higienização de dados, modelagem não-relacional e pipelines complexos de agregação.

![MongoDB](https://img.shields.io/badge/MongoDB-4EA94B?style=flat&logo=mongodb&logoColor=white)
![JavaScript](https://img.shields.io/badge/JavaScript-F7DF1E?style=flat&logo=javascript&logoColor=black)

---

## 🧽 Etapa 1 — Higienização dos Dados

O projeto partiu de uma base bruta com **75 registros** vindos de fontes mistas, gerando diversas inconsistências estruturais. Os seguintes problemas foram identificados e tratados:

- **Inconsistência de campos:** padronizei variações de chaves (`Name`, `nome`, `char_name`) para um campo único chamado `name`.
- **Poluição de texto:** removi espaços invisíveis nas extremidades das strings (`.trim()`) e corrigi falhas de capitalização.
- **Eliminação de duplicatas:** identifiquei e removi **7 registros redundantes** (Batman, Lara Croft, Kratos, Geralt, Goku, Yoda e Thanos), consolidando a base em **68 registros** após remoção das duplicatas.
- **Unificação de universos:** consolidei strings pulverizadas (`"marvel studios"`, `"marvel comics"`, `"marvel what if"`) sob categorias limpas como `"Marvel"`. O mesmo processo foi aplicado para Star Wars, Dragon Ball, The Witcher, entre outros.
- **Normalização de tipos:** converti anos por extenso (`"nineteen sixty three"`) em inteiros numéricos (`1963`) e garanti que os campos `equipment` e `movies` fossem estruturados estritamente como arrays, expurgando valores inválidos como `"N/A"`.

Para automatizar o processo, desenvolvi scripts em JavaScript (`normalizeUniverse`, `normalizePowerLevel`, `normalizeEquipment`) e realizei a carga inicial higienizada com:

```javascript
db.nerd_universe_clean.insertMany([...]);
```

---

## 🏗️ Etapa 2 — Arquitetura de Coleções

Com os dados limpos, quebrei o modelo monolítico inicial para mitigar redundâncias e desenhar uma arquitetura não-relacional escalável. As informações foram divididas em coleções separadas e interligadas por referências estruturadas (`ObjectId`):

- **`characters`** — dados intrínsecos de cada personagem, com referências às coleções de suporte.
- **`universes`** — metadados das franquias, incluindo tipo de mídia (`["Comics", "Movies"]`), país de origem, ano de fundação e arrays de referência aos personagens.
- **Coleções de suporte** — `species`, `equipment` e `movies`, normalizadas e dedicadas.

Essa abordagem garantiu integridade referencial e preparou o banco para consultas analíticas de junção com o operador `$lookup`.

---

## 📊 Etapa 3 — Consultas Analíticas & Pipelines de Agregação

### 🌟 Métrica 1: Ranking dos Campeões por Universo

**Desafio técnico:** o campo `power_level` continha tipos heterogêneos — números misturados com strings descritivas como `"Nika"`, `"Infinite"` e `"Over 9000"` — o que causaria uma falha de conversão (`ConversionFailure`).

**Solução:** pipeline resiliente com operador `$switch` acoplado a expressões regulares (`$regexMatch`) para equalizar as strings em uma escala numérica ficcional, permitindo agrupamento e ordenação corretos por universo.

```javascript
db.characters.aggregate([
  {
    $project: {
      name: 1,
      universe_id: 1,
      power_level: 1,
      numeric_power: {
        $switch: {
          branches: [
            { case: { $eq: ["$power_level", null] }, then: 0 },
            { case: { $eq: ["$power_level", ""] }, then: 0 },
            { case: { $regexMatch: { input: { $toString: "$power_level" }, regex: /infinite|god|over 9000|nika|cosmic|entity/i } }, then: 10000 },
            { case: { $regexMatch: { input: { $toString: "$power_level" }, regex: /psychic|electric|magic|chakra|ki|mutant|alien/i } }, then: 95 },
            { case: { $regexMatch: { input: { $toString: "$power_level" }, regex: /fast|speed|strength|soldier|assassin|weapon/i } }, then: 85 },
            { case: { $regexMatch: { input: { $toString: "$power_level" }, regex: /determination|friendship|humor|love|will/i } }, then: 70 },
            { case: { $regexMatch: { input: { $toString: "$power_level" }, regex: /^[0-9]+$/ } }, then: { $toInt: "$power_level" } }
          ],
          default: 65
        }
      }
    }
  },
  { $sort: { numeric_power: -1, name: 1 } },
  {
    $group: {
      _id: "$universe_id",
      vencedor: { $first: "$name" },
      nivel_de_poder_calculado: { $first: "$numeric_power" },
      poder_original: { $first: "$power_level" }
    }
  },
  { $sort: { _id: 1 } }
]);
```

**Resultados:**

| Universo | Campeão | Poder | Tipo |
|---|---|---|---|
| Dragon Ball | Son Goku | 10000 | `"Over 9000"` → Cosmic Tier |
| One Piece | Luffy | 10000 | `"Nika"` → Cosmic Tier |
| One Punch Man | Saitama | 10000 | `"Infinite"` → Cosmic Tier |
| Rick and Morty | Rick Sanchez | 10000 | `"Infinite"` → Cosmic Tier |
| Halo | Master Chief | 100 | Numérico |
| Matrix | Neo | 100 | Numérico |
| Final Fantasy | Sephiroth | 99 | Numérico |
| God of War | Kratos | 99 | Numérico |
| Marvel | Thanos | 99 | Numérico |
| Transformers | Optimus Prime | 98 | Numérico |
| DC | Wonder Woman | 95 | Numérico |
| Pokemon | Pikachu | 95 | `"Electric"` → Elemental Tier |
| Stranger Things | Eleven | 95 | `"Psychic"` → Mental Tier |
| Star Wars | Master Yoda | 94 | Numérico |
| Avatar | Aang | 90 | Numérico |
| Naruto | Naruto Uzumaki | 90 | Numérico |
| Wizarding World | Hermione Granger | 90 | Numérico |
| Legend of Zelda | Link | 88 | Numérico |
| John Wick | John Wick | 85 | Numérico |
| Sega | Sonic the Hedgehog | 85 | `"Fast"` → Speed Tier |
| Capcom | Megaman | 80 | Numérico |
| DreamWorks | Shrek | 78 | Numérico |
| Assassin's Creed | Ezio Auditore | 77 | Numérico |
| Nintendo | Mario | 70 | Numérico |

---

### 🌌 Métrica 2: Densidade de Personagens por Universo

Consulta focada em volumetria com `$group` e `$sum` para identificar a franquia com maior concentração de registros.

```javascript
db.characters.aggregate([
  { $group: { _id: "$universe_id", total_personagens: { $sum: 1 } } },
  { $sort: { total_personagens: -1 } },
  { $limit: 1 }
]);
```

**Resultado:**
```json
{ "_id": "Marvel", "total_personagens": 7 }
```

---

### 🛡️ Métrica 3: Personagens com Arsenal Avançado (≥ 3 Equipamentos)

Pipeline com medição dinâmica de arrays (`$size`) para contabilizar personagens altamente equipados.

```javascript
db.characters.aggregate([
  {
    $match: {
      $expr: { $gte: [{ $size: { $ifNull: ["$equipment_ids", []] } }, 3] }
    }
  },
  { $count: "total_personagens_com_pelo_menos_3_equipamentos" }
]);
```

**Resultado:**
```json
{ "total_personagens_com_pelo_menos_3_equipamentos": 26 }
```

---

## 🛠️ Conclusão

O processo de higienização e normalização refinou os **75 registros brutos** em uma base final de **59 entidades únicas e íntegras**, resultado de três camadas de refinamento:

1. **Deduplicação:** remoção de 7 cópias diretas (Batman, Lara Croft, Kratos, Geralt, Goku, Yoda e Thanos), reduzindo a base de 75 para 68 registros.
2. **Expurgo de inválidos:** descarte de registros corrompidos ou incompletos na origem — documentos sem nome e universo simultaneamente ou com estrutura irrecuperável.
3. **Normalização estrutural:** a migração do modelo monolítico para coleções separadas (`characters`, `universes`, `species`, `equipment`) eliminou redundâncias como personagens repetidos apenas para listar filmes diferentes, consolidando essas informações em arrays e referências por `ObjectId`. Nenhuma informação foi perdida — apenas a redundância foi eliminada.

O projeto consolidou na prática dois conceitos centrais do ecossistema NoSQL:

- **Flexibilidade inteligente:** em cenários com dados heterogêneos, pipelines resilientes com tratamento preditivo de erros (condicionais + Regex na agregação) são mais eficientes e escaláveis do que tentar forçar tipagens rígidas na origem.
- **Performance operacional:** a base final funciona como **Single Source of Truth**, totalmente otimizada e pronta para alimentar aplicações front-end de forma ágil.
