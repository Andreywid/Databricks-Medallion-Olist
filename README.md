# Olist E-Commerce: Data Lakehouse no Databricks

Este projeto estrutura os dados de e-commerce do dataset público Olist em um Data Lakehouse no Databricks, usando arquitetura Medallion. O objetivo é transformar arquivos CSV brutos e dados de cotação da API do Banco Central em Data Marts analíticos prontos para consumo, com o pipeline completo orquestrado via Databricks Workflows.

---

## Sumário

- [Arquitetura](#arquitetura)
- [Estrutura do repositório](#estrutura-do-repositório)
- [Pré-requisitos e configuração](#pré-requisitos-e-configuração)
- [Camada Bronze](#camada-bronze)
- [Camada Silver](#camada-silver)
- [Camada Gold](#camada-gold)
- [Orquestração](#orquestração)
- [Decisões de projeto](#decisões-de-projeto)
- [Stack](#stack)

---

## Arquitetura

O pipeline tem três camadas com contratos bem definidos entre elas. A Bronze recebe os dados como estão, sem inferência de tipos e sem descartar nada. A Silver aplica toda a lógica de transformação sobre a Bronze sem modificá-la. A Gold consome exclusivamente tabelas Silver já tratadas e publica os Data Marts analíticos.

```
bronze_ingestion  ->  silver_transformation  ->  gold_business_marts
```

Cada notebook finaliza com um quality gate que lança exceção em caso de falha, garantindo que o Workflow interrompa a execução antes de avançar para a próxima camada com dados inconsistentes.

---

## Estrutura do repositório

```
.
├── notebooks/
│   ├── Atividade_land_to_bronze.ipynb
│   ├── Atividade_bronze_to_silver.ipynb
│   └── Atividade_silver_to_gold.ipynb
├── workflow/
│   └── olist_medallion_pipeline.yml
├── docs/
│   ├── job_success.png
│   └── dashboard.png
└── README.md
```

O arquivo `olist_medallion_pipeline.yml` referencia paths absolutos do Workspace original. Para reutilizar, atualize os campos `notebook_path` para o path correspondente no seu ambiente.

---

## Pré-requisitos e configuração

- Databricks com Serverless habilitado
- Dataset Olist: https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce
- Volume criado no Databricks com os CSVs carregados

Os três notebooks leem configuração via widgets do Databricks. O parâmetro `catalogo` é passado também pelo Workflow via `base_parameters`, permitindo rodar o mesmo Job em ambientes diferentes sem alterar código:

| Widget | Padrão | Descrição |
|---|---|---|
| `catalogo` | `workspace` | Catálogo Unity Catalog de destino |
| `schema_origem` | `default` | Schema onde o Volume está montado |
| `volume_origem` | `olist_raw` | Nome do Volume com os CSVs |
| `data_inicio_formatada` | `01-01-2017` | Início do período para a API PTAX (MM-DD-AAAA) |
| `data_fim_formatada` | `12-31-2018` | Fim do período para a API PTAX (MM-DD-AAAA) |

---

## Camada Bronze

**Notebook:** `Atividade_land_to_bronze.ipynb`

Dez fontes ingeridas em Delta sem nenhuma transformação de conteúdo. Cada tabela recebe a coluna `timestamp_ingestion` com o momento exato da escrita.

### Fontes e tabelas geradas

| Arquivo | Tabela |
|---|---|
| olist_customers_dataset.csv | bronze.tb_customers |
| olist_geolocation_dataset.csv | bronze.tb_geolocalizacao |
| olist_order_items_dataset.csv | bronze.tb_order_items |
| olist_order_payments_dataset.csv | bronze.tb_order_payments |
| olist_order_reviews_dataset.csv | bronze.tb_order_reviews |
| olist_orders_dataset.csv | bronze.tb_orders |
| olist_products_dataset.csv | bronze.tb_products |
| olist_sellers_dataset.csv | bronze.tb_sellers |
| product_category_name_translation.csv | bronze.tb_product_category_name_translation |
| API PTAX / Banco Central | bronze.tb_cotacao_dolar |

### Ingestão da API PTAX

A cotação do dólar é extraída via endpoint público do Banco Central do Brasil. As datas de início e fim são passadas como parâmetros de notebook, permitindo reprocessamento de qualquer janela temporal sem alterar código.

`raise_for_status()` é chamado imediatamente após a requisição. Qualquer falha HTTP, seja timeout, erro de servidor ou endpoint fora do ar, interrompe o notebook com mensagem explícita, evitando que o Workflow avance para a Silver com a tabela de cotação desatualizada ou ausente.

### Decisões técnicas

**`inferSchema=False` em todos os CSVs.** A Bronze tem como princípio preservar os dados exatamente como vieram da fonte. Com inferência automática, o Spark pode promover silenciosamente uma coluna inteira de `StringType` para `IntegerType` e descartar linhas que não se encaixam. Nenhum dado deve ser perdido nessa camada. A tipagem acontece na Silver, de forma explícita, auditável e sem risco de perda.

**`timestamp_ingestion` em todas as tabelas.** Gerado via `current_timestamp()` no momento da escrita em Delta. Tem duas funções: rastreabilidade de auditoria sobre quando cada lote entrou no lakehouse, e âncora para a deduplicação implementada na Silver, que usa esse campo para identificar o registro mais recente quando existem duplicatas por chave de negócio.

**`overwriteSchema=true`.** Garante que mudanças de schema entre versões do dataset, como colunas adicionadas ou tipos alterados, não interrompam o pipeline com erro de incompatibilidade.

---

## Camada Silver

**Notebook:** `Atividade_bronze_to_silver.ipynb`

Toda a lógica de transformação está aqui. A Bronze não é alterada em nenhuma circunstância. A Silver lê, transforma e escreve em tabelas próprias.

### Tabelas geradas

| Tabela | Tipo | Registros |
|---|---|---|
| silver.dim_consumidores | Dimensão | 99.441 |
| silver.dim_produtos | Dimensão | 32.951 |
| silver.dim_vendedores | Dimensão | 3.095 |
| silver.dim_categoria_produtos_traducao | Dimensão | 71 |
| silver.dim_cotacao_dolar | Dimensão / Calendário | 849 |
| silver.fat_pedidos | Fato | 99.441 |
| silver.fat_itens_pedidos | Fato | 112.650 |
| silver.fat_pagamentos_pedidos | Fato | 103.886 |
| silver.fat_avaliacoes_pedidos | Fato | 95.307 |
| silver.fat_pedido_total | Fato consolidada | 99.441 |

### Deduplicação com Window Function

Aplicada em `dim_consumidores`, `dim_produtos` e `dim_vendedores`. A lógica particiona por chave de negócio e ordena por `timestamp_ingestion` decrescente, mantendo somente o registro mais recente por ID:

```python
janela = Window.partitionBy(coluna_id).orderBy(F.col("timestamp_ingestion").desc())
df.withColumn("rn", F.row_number().over(janela)).filter(F.col("rn") == 1)
```

A função `manter_mais_recente` encapsula esse padrão e é reutilizada nas três dimensões, garantindo consistência na aplicação da regra.

### dim_consumidores

Além das colunas mínimas do requisito, foram mantidos `id_consumidor_unico`, `genero_consumidor`, `data_nascimento` e `idade`, campos presentes no dataset enriquecido. Esses atributos permitem segmentações demográficas na Gold sem necessidade de retornar à Bronze. O custo de armazenamento adicional é desprezível frente ao valor analítico.

### fat_pedidos: colunas derivadas de análise de entrega

Quatro colunas calculadas a partir das datas do pedido:

- `tempo_entrega_dias`: diferença em dias entre a data de entrega real e a data de compra.
- `tempo_entrega_estimado_dias`: diferença entre a data estimada de entrega e a data de compra.
- `diferenca_entrega_dias`: subtração entre os dois anteriores. Valor negativo indica entrega antes do prazo; positivo indica atraso.
- `entrega_no_prazo`: indicador textual com três estados, "Sim", "Não" e "Não Entregue". A lógica verifica primeiro se o status é diferente de "entregue" antes de comparar datas, evitando comparação com valores nulos em pedidos que ainda não foram entregues.

### fat_itens_pedidos

Além do mapeamento de colunas do requisito, `data_limite_envio` foi mantida. Essa data representa o prazo do vendedor para despachar o pedido e é relevante para análises de SLA de operação logística ao cruzar com informações de vendedor na Gold.

### Tradução de enumerações

Status de pedidos e tipos de pagamento são traduzidos usando `create_map + element_at`, em vez de `CASE WHEN`. Um `CASE WHEN` exige reescrita estrutural da query para cada novo valor. O mapa é um dicionário Spark construído em tempo de execução. Adicionar um novo status é uma única linha, sem tocar na lógica de transformação.

### fat_pagamentos_pedidos

Além do tipo de pagamento traduzido, foram mantidos `sequencial_pagamento` e `quantidade_parcelas`. Um pedido pode ter múltiplos pagamentos, como cartão mais voucher. O `sequencial_pagamento` identifica a ordem de cada transação dentro do mesmo pedido. `quantidade_parcelas` é relevante para análises de ticket médio e comportamento de crediário.

### fat_avaliacoes_pedidos: qualidade de dados em três camadas

**Filtragem de pedidos inválidos:** join inner com `tb_orders` descarta avaliações cujo `order_id` não existe na base de pedidos. Avaliações sem pedido correspondente foram descartadas, porque não permitem análise confiável de satisfação por pedido/produto.

**Tolerância a falhas em datas:** `try_to_timestamp` é usado nos campos `review_creation_date` e `review_answer_timestamp`. O dataset original tem valores corrompidos nessas colunas. A função retorna `null` para entradas inválidas em vez de interromper o processamento. Registros com data de criação nula são descartados em seguida. Sem data válida, a avaliação não pode ser posicionada no tempo.

**Filtragem de datas futuras:** `data_criacao_avaliacao <= current_date()` descarta registros com datas no futuro, que são dados corrompidos ou de teste.

**Tratamento de texto vazio:** `coalesce(nullif(trim(coluna), ""), valor_padrao)` trata três casos em sequência: valor nulo, string com apenas espaços, e string vazia, antes de aplicar o valor padrão "Sem título" ou "Sem comentário". Usar só `isNull` ou só `coalesce` não cobriria os três casos.

### dim_produtos: tipagem dupla em campos numéricos

Colunas como `product_photos_qty`, `product_name_lenght` e `product_description_lenght` vêm como string da Bronze e podem conter valores como "1.0" em vez de "1". O cast direto `cast("int")` falharia nesses casos. A sequência `trim().cast("double").cast("int")` resolve: remove espaços, converte o string para double (que aceita "1.0") e depois trunca para inteiro.

### Calendário cambial contínuo

A API PTAX não retorna cotações para fins de semana e feriados. O tratamento é feito em três etapas:

**1. Última cotação do dia.** A API pode retornar múltiplas cotações intraday. `ROW_NUMBER()` particionado por `data_cotacao` e ordenado por `data_hora_cotacao` decrescente seleciona somente o fechamento de cada dia útil.

**2. Calendário contínuo.** `sequence()` gera um calendário diário do `min` ao `max` de `order_purchase_timestamp` dos pedidos, e não do período da API. Isso garante que todos os pedidos existentes tenham cotação disponível para o join, independentemente do período configurado nos widgets da Bronze.

**3. Forward-fill.** `last(ignorenulls=True)` sobre uma Window com `rowsBetween(unboundedPreceding, 0)` propaga a última cotação conhecida para frente, cobrindo sábados, domingos e feriados com o fechamento do último dia útil anterior. A coluna `grp = F.lit(1)` é usada como chave de partição artificial. O Databricks Serverless bloqueia Window Functions sem `partitionBy` definido, e essa coluna resolve o problema sem alterar a semântica da operação.

### fat_pedido_total

Os pagamentos são agregados por pedido antes do join com `fat_pedidos`. Um pedido pode ter múltiplos registros em `fat_pagamentos_pedidos` quando o cliente usa mais de um meio de pagamento. Fazer o join direto sem agregar primeiro geraria duplicação de linhas: um pedido com dois pagamentos resultaria em duas linhas na tabela final, dobrando o valor total calculado.

### Otimização física

Ao final do notebook, `OPTIMIZE ... ZORDER BY` é executado nas cinco tabelas fato. O ZORDER reorganiza os arquivos Delta fisicamente no storage, co-localizando registros com os mesmos valores de `id_pedido` e `data_pedido` nos mesmos arquivos. Queries analíticas que filtram por essas colunas leem apenas os arquivos relevantes, ignorando os demais.

### Validação

O notebook finaliza com um quality gate que lança `raise Exception` se qualquer tabela estiver ausente, vazia, ou se os campos `valor_total_pago_brl` e `valor_total_pago_usd` contiverem mais de 2 casas decimais. A exceção interrompe o Workflow via falha da task, impedindo que a Gold seja executada sobre dados inconsistentes.

---

## Camada Gold

**Notebook:** `Atividade_silver_to_gold.ipynb`

Dois Data Marts com granularidades distintas, rankings exibidos via `display()` e duas views analíticas registradas no catálogo acessíveis via SQL diretamente no Databricks.

### Materialização de bases intermediárias

O Databricks Serverless não suporta `.cache()` ou `.persist()`. Cada referência a um DataFrame não materializado re-executa todo o plano de query, joins incluídos. Para evitar que conjuntos de joins custosos sejam recalculados a cada uso, as bases intermediárias são escritas em tabelas Delta temporárias com prefixo `_tmp_`:

```python
base_itens_venda_df.write.saveAsTable("gold._tmp_base_itens_venda")
base_itens_venda = spark.table("gold._tmp_base_itens_venda")
```

A partir desse ponto, todas as operações seguintes leem do Delta já materializado. As tabelas `_tmp_` são removidas via `DROP TABLE IF EXISTS` ao final do notebook, mantendo o catálogo limpo entre execuções do Workflow.

### Data Mart 1: Visão Comercial

**Tabela:** `gold.fat_vendas_comercial`
**Granularidade:** Ano x Mês x Categoria de Produto

| Coluna | Descrição |
|---|---|
| `total_pedidos` | `countDistinct(id_pedido)`, pedidos únicos no período e categoria |
| `qtd_itens_vendidos` | `count(*)`, contagem absoluta de itens incluindo múltiplos do mesmo pedido |
| `receita_total_brl` | Soma de `preco_brl + preco_frete` por item |
| `receita_total_usd` | Mesma soma convertida pela cotação PTAX do dia do pedido |
| `ticket_medio_brl` | `receita_total_brl / total_pedidos` |

`receita_total_brl` inclui o frete porque o frete é receita realizada pelo e-commerce na transação. Não é um custo interno; é cobrado do comprador. Para análise de margem de produto isolada, o campo `preco_brl` está disponível nas tabelas Silver.

O `ticket_medio_brl` é protegido contra divisão por zero com `F.when(total_pedidos > 0, ...)` antes da divisão.

A estratégia de join na base intermediária usa `inner` entre itens e pedidos, pois itens sem pedido são dados corrompidos e não devem entrar na receita. Para produtos e cotação, o join é `left`, preservando itens cujo produto foi descontinuado ou cuja cotação do dia seja eventualmente nula.

**Views analíticas** criadas no catálogo Gold.

- `gold.vw_top5_mais_vendidos`
- `gold.vw_top5_menos_vendidos`

Views não têm custo de storage e são computadas sob demanda sobre as tabelas Silver já otimizadas com ZORDER. Ambas usam `ROW_NUMBER() OVER (ORDER BY count DESC, id_produto ASC)` em vez de `LIMIT`, garantindo resultado determinístico na presença de empates entre execuções do Job.

### Data Mart 2: Satisfação de Clientes

**Tabela:** `gold.fat_avaliacoes_clientes`
**Granularidade:** Categoria do Produto x Nome do Vendedor x Estado do Vendedor

| Coluna | Descrição |
|---|---|
| `total_avaliacoes` | Contagem absoluta de avaliações |
| `avaliacao_media` | Média aritmética da nota (escala 1 a 5) |
| `total_avaliacoes_positivas` | Notas >= 4 |
| `total_avaliacoes_negativas` | Notas <= 2 |
| `percentual_satisfacao` | `(positivas / total) * 100`, arredondado em 2 casas |

A base de join une avaliações, itens, produtos e vendedores. O join entre avaliações e itens é `inner` porque sem item associado ao pedido não é possível identificar produto nem vendedor responsável pela avaliação. Os joins com produtos e vendedores são `left`, pois produto ou vendedor desativado não invalida a avaliação já registrada.

Rankings de produto e vendedor mais e menos bem avaliados são exibidos via `display()` com critério composto: nota como ordenação primária e volume de avaliações como desempate. O critério de desempate por volume é intencional. Entre dois produtos com mesma média, o que tem mais avaliações oferece resultado estatisticamente mais confiável.


### KPIs do Período

O dataset cobre a fase de crescimento acelerado do Olist. A receita saiu de R$ 57 mil em 2016 para R$ 8,6 milhões em 2018, um crescimento de aproximadamente 150x em dois anos. Esse volume não veio com queda de qualidade: a nota média de satisfação ficou em 4,06 de 5,0 e 91,9% das entregas foram realizadas dentro do prazo estimado.
Os três indicadores são calculados diretamente sobre as tabelas Gold e Silver já materializadas, sem nenhum reprocessamento.

O dashboard `Olist: Painel Executivo de E-Commerce`, construído diretamente sobre as tabelas Gold no Databricks Lakeview, consolida as quatro visualizações principais em `docs/dashboard.png`.

### Validação

Quality gates verificam antes de declarar sucesso: tabelas existem e contêm registros, `receita_total_brl` sem nulos ou negativos, `avaliacao_media` dentro do range 1 a 5, `percentual_satisfacao` dentro do range 0 a 100 e views analíticas registradas no catálogo. Qualquer falha lança exceção com mensagem descritiva da regra violada.

---

## Orquestração

O Job `olist_medallion_pipeline` tem três tasks sequenciais no Databricks Workflows. A dependência é declarada explicitamente no YAML: Silver só inicia após Bronze completar com sucesso, Gold só inicia após Silver. Se qualquer quality gate lançar exceção, o Workflow para ali.

- Agendamento: diário às 13:00 (America/Sao_Paulo)
- Parâmetro `catalogo` passado via `base_parameters` para os três notebooks

A execução bem-sucedida está documentada em `docs/job_success.png`.

---

## Decisões de projeto

Duas escolhas atravessam o projeto inteiro e valem ser destacadas fora do contexto de cada camada.

A primeira é a separação estrita entre ingestão e transformação. A Bronze lê com `inferSchema=False` e não descarta nenhum dado. Qualquer perda nessa camada é irrecuperável sem re-ingestão da fonte. A Silver tem acesso total à Bronze e nunca a modifica. Isso significa que qualquer erro de transformação pode ser corrigido re-executando apenas a Silver, sem tocar na origem.

A segunda é que todas as decisões de tipagem, deduplicação, filtragem e enriquecimento estão concentradas na Silver e documentadas no código com o motivo. A Gold consome tabelas já limpas e não reaplica nenhuma regra de qualidade. Esse contrato entre camadas reduz risco de retrabalho e deixa a execução diária mais previsível.

---

## Stack

| Componente | Tecnologia |
|---|---|
| Plataforma | Databricks |
| Processamento | Apache Spark / PySpark |
| Armazenamento | Delta Lake |
| Orquestração | Databricks Workflows |
| Fonte cambial | API PTAX / Banco Central do Brasil |
| Dataset | Olist Brazilian E-Commerce (Kaggle) |