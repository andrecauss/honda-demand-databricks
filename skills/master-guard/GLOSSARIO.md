# Glossário de Inconsistências — Master Guard

Base de conhecimento do skill `master-guard`. Cada entrada é uma inconsistência do cadastro de materiais **confirmada (ou descartada) pelo usuário**. O Master Guard lê este arquivo no início de toda avaliação e reaplica as regras com status `Confirmada`.

**Status possíveis:** `Confirmada` · `Descartada` (falso positivo, não reportar novamente)
**Severidade:** `Alta` (impacta demanda/forecast/faturamento) · `Média` · `Baixa` · `Não classificada` (usuário optou por não classificar)

**Materialização:** as linhas violadoras de cada regra confirmada são copiadas para `parts_hdbk_sandbox.pr_cadastrao.raw_material_cadastrao_issues` (coluna `mg_id`) pelo job "Master Guard - refresh raw_material_cadastrao_issues" (id 696283345912485), arquivo `/Users/andre_causs@honda.com.br/master_guard/refresh_raw_material_cadastrao_issues.sql`. Ao confirmar nova MG, incluí-la nesse arquivo.

---

## Índice

| ID | Termo | Severidade | Status | Última avaliação |
|----|-------|------------|--------|------------------|
| MG-001 | Cut-in/cut-off incoerente ou demanda antes do cut-in | Não classificada | Confirmada | 2026-12-01 |
| MG-002 | item_principal_cadeia inválido | Não classificada | Confirmada | 2026-12-01 |
| MG-003 | Integridade da cadeia (SIM único, principal dentro da cadeia) | Não classificada | Confirmada | 2026-12-01 |
| MG-004 | Datas do item principal incoerentes com os filhos da cadeia | Não classificada | Confirmada | 2026-12-01 |
| MG-005 | Coluna cadeia com valor em formato de data | Não classificada | Confirmada | 2026-12-01 |

---

## Modelo de Entrada

<!-- Copie o bloco abaixo para cada nova inconsistência, substituindo os campos. -->

~~~markdown
### MG-000 — <Termo curto da inconsistência>

- **Descrição:** o que está errado e por que é um problema para o negócio.
- **Colunas:** `coluna_a`, `coluna_b`
- **Escopo:** empresa / centro / tipo de material / origem a que se aplica
- **Regra (condição de inconsistência):**
  ```sql
  WHERE <condição>
  ```
- **Exceções legítimas:** casos que não devem ser contados
- **Severidade:** Alta | Média | Baixa
- **Status:** Confirmada | Descartada (motivo)
- **Responsável na origem:** área/time, se conhecido
- **Fonte:** apontamento do usuário em AAAA-MM-DD

**Histórico de ocorrências**

| reference_date | Materiais afetados | % do universo | Observação |
|----------------|-------------------:|--------------:|------------|
| AAAA-MM-01 | 0 | 0,0% | |
~~~

---

## Inconsistências Registradas

### MG-001 — Cut-in/cut-off incoerente ou demanda antes do cut-in

- **Descrição:** o cut-in deve ser sempre menor que o cut-off. Também é inconsistente existir demanda (pedido de venda) para o material em data anterior ao cut-in. Afeta forecast e apuração de demanda por ciclo de vida.
- **Colunas:** `cut_in_material`, `cut_off_material`; `raw_sales_order.data`, `raw_sales_order.tipo_ov`
- **Escopo:** todas as empresas (0200, 0500), todos os tipos de material. Datas `00.00.0000` são tratadas como vazias e não avaliadas.
- **Regra (condição de inconsistência):** material viola se atender a qualquer uma das condições
  ```sql
  -- (a) cut-off anterior ou igual ao cut-in
  WHERE try_to_date(cut_off_material, 'dd.MM.yyyy') <= try_to_date(cut_in_material, 'dd.MM.yyyy')
  -- (b) demanda antes do cut-in (fonte: parts_hdbk_sandbox.dt_sales_orders.raw_sales_order)
     OR EXISTS (
       SELECT 1 FROM parts_hdbk_sandbox.dt_sales_orders.raw_sales_order s
       WHERE s.org_vendas = m.empresa AND s.material = m.material
         AND CAST(s.data AS DATE) < try_to_date(m.cut_in_material, 'dd.MM.yyyy')
         AND coalesce(s.tipo_ov, '') <> 'ZESP')
  ```
- **Exceções legítimas:** pedidos com `tipo_ov = ZESP` (Pedido Inicial de Exportação). Sem tolerância de dias: pedidos até 30 dias antes do cut-in também contam.
- **Observação:** as colunas de demanda do próprio cadastro (`demanda_mensal_mes_atual_*`, `previsao_*`) vieram 100% nulas em 2026-12-01; por isso a demanda é medida pela raw_sales_order. Muitos materiais 2W têm cut-in 01.08.2021 com vendas desde 2011-2017 (indício de cut-in regravado).
- **Severidade:** Não classificada
- **Status:** Confirmada
- **Responsável na origem:** não informado
- **Fonte:** apontamento do usuário em 2026-12-08

**Histórico de ocorrências**

| reference_date | Materiais afetados | % do universo | Observação |
|----------------|-------------------:|--------------:|------------|
| 2026-12-01 | 58.242 | 13,36% | 0200: 22.274 · 0500: 35.968. (a) cut-off < cut-in: 396; cut-off = cut-in: 55.087; (b) demanda antes do cut-in: 2.881 (0200: 1.772, 0500: 1.109); 122 em (a) e (b). Universo 435.847. |

### MG-002 — item_principal_cadeia inválido

- **Descrição:** `item_principal_cadeia` deve conter `SIM`, `0`, NULL ou o código de um material existente na mesma empresa que esteja marcado como `SIM` (item principal da cadeia). Código de material inexistente ou de item não principal quebra a cadeia de substituição e a agregação de demanda por família.
- **Colunas:** `item_principal_cadeia`, `material`, `empresa`
- **Escopo:** todas as empresas (0200, 0500)
- **Regra (condição de inconsistência):**
  ```sql
  FROM base b
  LEFT JOIN base p ON p.empresa = b.empresa AND p.material = b.item_principal_cadeia
  WHERE b.item_principal_cadeia IS NOT NULL
    AND trim(b.item_principal_cadeia) NOT IN ('SIM', '0')
    AND (p.material IS NULL OR coalesce(p.item_principal_cadeia, '') <> 'SIM')
  ```
- **Exceções legítimas:** nenhuma informada. Código apontando para item existente marcado `SIM` é válido (padrão normal da cadeia).
- **Severidade:** Não classificada
- **Status:** Confirmada
- **Responsável na origem:** não informado
- **Fonte:** apontamento do usuário em 2026-12-08

**Histórico de ocorrências**

| reference_date | Materiais afetados | % do universo | Observação |
|----------------|-------------------:|--------------:|------------|
| 2026-12-01 | 145 | 0,03% | 0200: 108 · 0500: 37. Aponta para material inexistente: 134; aponta para item sem SIM: 11. Universo 435.847. |

### MG-003 — Integridade da cadeia (SIM único, principal dentro da cadeia)

- **Descrição:** para materiais com cadeia, a cadeia (`empresa` + `cadeia`) deve ter exatamente um item com `item_principal_cadeia = SIM`, e o item principal não pode estar fora da cadeia: todo membro que aponta para um principal deve apontar para material da mesma `cadeia`.
- **Colunas:** `cadeia`, `item_principal_cadeia`, `material`, `empresa`
- **Escopo:** materiais com `cadeia` preenchida (diferente de NULL, vazio, `0` e de valor em formato de data — este último é a MG-005). Todas as empresas.
- **Regra (condição de inconsistência):** a cadeia viola se atender a qualquer condição; todos os membros da cadeia são registrados
  ```sql
  -- (a) nenhum SIM ou (b) mais de um SIM
  HAVING COUNT_IF(item_principal_cadeia = 'SIM') <> 1   -- GROUP BY empresa, trim(cadeia)
  -- (c) membro aponta para principal existente em outra cadeia
  OR EXISTS (membro c JOIN base p ON p.empresa = c.empresa AND p.material = c.item_principal_cadeia
             WHERE trim(c.item_principal_cadeia) NOT IN ('SIM','0') AND coalesce(trim(p.cadeia),'') <> trim(c.cadeia))
  ```
- **Exceções legítimas:** nenhuma informada.
- **Observação:** caso típico é cadeia apontando para principal de outra cadeia (ex.: 0200 C23082 aponta para 34901KTE740, que está na C37227) ou para principal inexistente (sobrepõe MG-002).
- **Severidade:** Não classificada
- **Status:** Confirmada
- **Responsável na origem:** não informado
- **Fonte:** apontamento do usuário em 2026-12-08

**Histórico de ocorrências**

| reference_date | Materiais afetados | % do universo | Observação |
|----------------|-------------------:|--------------:|------------|
| 2026-12-01 | 164 | 0,04% | 141 cadeias. 0200: 117 materiais / 104 cadeias · 0500: 47 / 37. Sem SIM: 137 cadeias (147 materiais); mais de um SIM: 4 cadeias (17 materiais); principal fora da cadeia: 9 cadeias 0200 (todas também sem SIM). Universo: 38.422 cadeias / 94.983 materiais. |

### MG-004 — Datas do item principal incoerentes com os filhos da cadeia

- **Descrição:** o item principal (`SIM`) deve levar a menor data de cut-in dos materiais filho e a maior data de cut-off dos filhos; se algum filho tiver cut-off em branco, o cut-off do principal deve ser obrigatoriamente em branco. Leitura literal (o próprio principal não entra no cálculo).
- **Colunas:** `cut_in_material`, `cut_off_material`, `cadeia`, `item_principal_cadeia`
- **Escopo:** cadeias válidas com exatamente um SIM e pelo menos um filho (membro não SIM). Datas NULL, vazias ou `00.00.0000` = em branco.
- **Regra (condição de inconsistência):** registra a linha do item principal
  ```sql
  -- filhos: min_ci = MIN(cut-in), max_co = MAX(cut-off), algum_co_blank = algum filho com cut-off em branco
  WHERE p.item_principal_cadeia = 'SIM'
    AND ( (min_ci IS NOT NULL AND (p_ci IS NULL OR p_ci <> min_ci))
       OR (algum_co_blank AND NOT p_co_blank)
       OR (NOT algum_co_blank AND (p_co IS NULL OR p_co <> max_co)) )
  ```
- **Exceções legítimas:** filhos com cut-in em branco são ignorados no cálculo do menor cut-in (não são inconsistência por si).
- **Severidade:** Não classificada
- **Status:** Confirmada
- **Responsável na origem:** não informado
- **Fonte:** apontamento do usuário em 2026-12-08

**Histórico de ocorrências**

| reference_date | Materiais afetados | % do universo | Observação |
|----------------|-------------------:|--------------:|------------|
| 2026-12-01 | 17.689 | 4,06% | Itens principais (1 por cadeia), de 37.911 cadeias avaliáveis. 0200: 9.279 · 0500: 8.410. Cut-in ≠ menor dos filhos: 6.836; cut-off deveria estar em branco: 765; cut-off ≠ maior dos filhos: 15.435 (principal em branco 2.234, maior 11.559, menor 1.642). 0500 tem 7.785 cadeias com todos os filhos sem cut-in. |

### MG-005 — Coluna cadeia com valor em formato de data

- **Descrição:** a coluna `cadeia` deve conter código de cadeia (ex.: C09538, Y02218); valor em formato de data indica dado gravado no campo errado.
- **Colunas:** `cadeia`
- **Escopo:** todas as empresas
- **Regra (condição de inconsistência):**
  ```sql
  WHERE trim(cadeia) RLIKE '^[0-9]{2}[.][0-9]{2}[.][0-9]{4}$'
  ```
- **Exceções legítimas:** nenhuma informada.
- **Severidade:** Não classificada
- **Status:** Confirmada
- **Responsável na origem:** não informado
- **Fonte:** apontamento do usuário em 2026-12-08

**Histórico de ocorrências**

| reference_date | Materiais afetados | % do universo | Observação |
|----------------|-------------------:|--------------:|------------|
| 2026-12-01 | 96 | 0,02% | Todos 0200, valor `00.00.0000`. Excluídos das avaliações MG-003/MG-004. |
