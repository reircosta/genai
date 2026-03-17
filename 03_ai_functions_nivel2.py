# Databricks notebook source
# MAGIC %md
# MAGIC # 03 — AI Functions Nível 2: ai_query, Python e Pipelines
# MAGIC ## Bloco 4 | 1:30–2:00 (30 min)
# MAGIC
# MAGIC **Objetivo:** Usar `ai_query` como função genérica para prompts customizados,
# MAGIC integrar com Python/PySpark, structured outputs e salvar resultados em pipeline.
# MAGIC
# MAGIC **Pré-requisito:** Execute `00_setup` e `02_ai_functions_nivel1` antes deste.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Diferença entre funções prontas e ai_query
# MAGIC
# MAGIC | Aspecto | ai_summarize / ai_analyze_sentiment | ai_query |
# MAGIC |---------|--------------------------------------|----------|
# MAGIC | Prompt | Fixo (definido pela Databricks) | **Você define** |
# MAGIC | Modelo | Gerenciado automaticamente | Você escolhe |
# MAGIC | Flexibilidade | Baixa — funciona bem para o caso padrão | **Alta — qualquer instrução** |
# MAGIC | Output | Texto ou label fixo | Texto livre ou **JSON estruturado** |
# MAGIC | Uso ideal | Casos simples e padronizados | Classificações customizadas, extrações complexas |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte A — ai_query em SQL

# COMMAND ----------

# MAGIC %md
# MAGIC ### A1 — Prompt simples com contexto customizado

# COMMAND ----------

# DBTITLE 1,A1: ai_query com persona de analista de CX
# MAGIC %sql
# MAGIC -- ai_query(endpoint, prompt) — você controla o prompt completo
# MAGIC -- Aqui criamos uma persona de "analista de Customer Experience"
# MAGIC SELECT
# MAGIC   review_id,
# MAGIC   rating,
# MAGIC   review_text,
# MAGIC   ai_query(
# MAGIC     'databricks-meta-llama-3-3-70b-instruct',
# MAGIC     CONCAT(
# MAGIC       'Você é um analista sênior de Customer Experience. ',
# MAGIC       'Analise este feedback de cliente e escreva 1 frase resumindo o problema principal ',
# MAGIC       'e 1 frase de recomendação de ação para a equipe de suporte. ',
# MAGIC       'Seja objetivo e use linguagem corporativa. ',
# MAGIC       'Review: ', review_text
# MAGIC     )
# MAGIC   ) AS analise_cx
# MAGIC FROM main.genai_workshop.customer_reviews
# MAGIC WHERE rating <= 2
# MAGIC LIMIT 5;

# COMMAND ----------

# MAGIC %md
# MAGIC ### A2 — Structured Output: Retornando JSON

# COMMAND ----------

# DBTITLE 1,A2: ai_query com saída em JSON estruturado
# MAGIC %sql
# MAGIC -- Usar ai_query para retornar JSON com campos específicos
# MAGIC -- Isso facilita a extração posterior com from_json()
# MAGIC SELECT
# MAGIC   review_id,
# MAGIC   rating,
# MAGIC   ai_query(
# MAGIC     'databricks-meta-llama-3-3-70b-instruct',
# MAGIC     CONCAT(
# MAGIC       'Analise este review e retorne SOMENTE um JSON válido (sem markdown, sem explicação) ',
# MAGIC       'com os campos: ',
# MAGIC       '{"categoria": "uma de: produto/atendimento/faturamento/suporte/acesso/preco", ',
# MAGIC       '"urgencia": "uma de: urgente/alto/normal/baixo", ',
# MAGIC       '"sentimento": "uma de: positivo/negativo/neutro", ',
# MAGIC       '"problema_principal": "máximo 10 palavras", ',
# MAGIC       '"acao_recomendada": "máximo 15 palavras"}. ',
# MAGIC       'Review: ', review_text
# MAGIC     )
# MAGIC   ) AS classificacao_json
# MAGIC FROM main.genai_workshop.customer_reviews
# MAGIC LIMIT 8;

# COMMAND ----------

# MAGIC %md
# MAGIC ### A3 — Parsear JSON e criar colunas estruturadas

# COMMAND ----------

# DBTITLE 1,A3: Parsear JSON do ai_query em colunas separadas
# MAGIC %sql
# MAGIC -- Usar from_json() para transformar o JSON em colunas
# MAGIC WITH classificacoes AS (
# MAGIC   SELECT
# MAGIC     review_id,
# MAGIC     rating,
# MAGIC     review_text,
# MAGIC     ai_query(
# MAGIC       'databricks-meta-llama-3-3-70b-instruct',
# MAGIC       CONCAT(
# MAGIC         'Analise este review e retorne SOMENTE um JSON válido com os campos: ',
# MAGIC         '{"categoria":"string","urgencia":"string","sentimento":"string",',
# MAGIC         '"problema_principal":"string","acao_recomendada":"string"}. ',
# MAGIC         'Review: ', review_text
# MAGIC       )
# MAGIC     ) AS json_raw
# MAGIC   FROM main.genai_workshop.customer_reviews
# MAGIC   LIMIT 10
# MAGIC )
# MAGIC SELECT
# MAGIC   review_id,
# MAGIC   rating,
# MAGIC   LEFT(review_text, 60) AS review_preview,
# MAGIC   get_json_object(json_raw, '$.categoria')         AS categoria,
# MAGIC   get_json_object(json_raw, '$.urgencia')          AS urgencia,
# MAGIC   get_json_object(json_raw, '$.sentimento')        AS sentimento,
# MAGIC   get_json_object(json_raw, '$.problema_principal') AS problema,
# MAGIC   get_json_object(json_raw, '$.acao_recomendada')  AS acao
# MAGIC FROM classificacoes;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte B — ai_query em Python com PySpark

# COMMAND ----------

# MAGIC %md
# MAGIC ### B1 — Enriquecer DataFrame com ai_query via selectExpr

# COMMAND ----------

# DBTITLE 1,B1: PySpark + ai_query com selectExpr
from pyspark.sql.functions import col, get_json_object, expr

# Carregar dados
df_reviews = spark.table("main.genai_workshop.customer_reviews")

# Prompt como constante Python (mais legível que inline SQL)
MODEL = "databricks-meta-llama-3-3-70b-instruct"

PROMPT_TEMPLATE = """
Analise este review de cliente e retorne SOMENTE um JSON válido com:
{{"categoria":"produto/atendimento/faturamento/suporte/acesso/preco",
  "urgencia":"urgente/alto/normal/baixo",
  "sentimento":"positivo/negativo/neutro",
  "problema":"máximo 8 palavras",
  "acao":"máximo 10 palavras"}}
Review: {text}
"""

# Aplicar ai_query usando selectExpr
df_classified = df_reviews.selectExpr(
    "review_id",
    "rating",
    "language",
    "review_text",
    f"""ai_query(
        '{MODEL}',
        concat(
            'Analise este review e retorne SOMENTE JSON com campos categoria, urgencia, sentimento, problema, acao. Review: ',
            review_text
        )
    ) AS json_classificacao"""
)

display(df_classified.limit(5))

# COMMAND ----------

# DBTITLE 1,B2: Parsear JSON e salvar tabela classificada
from pyspark.sql.functions import get_json_object

# Parsear campos do JSON
df_parsed = df_classified.select(
    "review_id",
    "rating",
    "language",
    "review_text",
    "json_classificacao",
    get_json_object("json_classificacao", "$.categoria").alias("categoria"),
    get_json_object("json_classificacao", "$.urgencia").alias("urgencia"),
    get_json_object("json_classificacao", "$.sentimento").alias("sentimento"),
    get_json_object("json_classificacao", "$.problema").alias("problema"),
    get_json_object("json_classificacao", "$.acao").alias("acao_recomendada"),
)

display(df_parsed.limit(10))

# COMMAND ----------

# DBTITLE 1,B3: Salvar como tabela Delta gerenciada
df_parsed.write \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("main.genai_workshop.customer_reviews_classified")

count = spark.table("main.genai_workshop.customer_reviews_classified").count()
print(f"✅ Tabela customer_reviews_classified criada com {count} registros.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte C — Pipeline com ai_query em Workflow

# COMMAND ----------

# MAGIC %md
# MAGIC ### C1 — Padrão de pipeline incremental
# MAGIC
# MAGIC Em produção, queremos processar apenas os reviews **novos** (que ainda não foram classificados).
# MAGIC O padrão abaixo demonstra como fazer isso de forma eficiente:

# COMMAND ----------

# DBTITLE 1,C1: Pipeline incremental — processar apenas novos registros
from pyspark.sql.functions import current_timestamp, lit

# Carregar reviews ainda não classificados
# (simulação: filtramos apenas os últimos 5 para o exemplo)
df_novos = spark.sql("""
    SELECT r.*
    FROM main.genai_workshop.customer_reviews r
    LEFT JOIN main.genai_workshop.customer_reviews_classified c
        ON r.review_id = c.review_id
    WHERE c.review_id IS NULL
    LIMIT 5
""")

print(f"📋 Reviews novos para processar: {df_novos.count()}")

if df_novos.count() > 0:
    # Classificar novos reviews
    df_novos_classified = df_novos.selectExpr(
        "review_id", "rating", "language", "review_text",
        f"""ai_query(
            'databricks-meta-llama-3-3-70b-instruct',
            concat('Classifique em JSON {{categoria,urgencia,sentimento,problema,acao}}: ', review_text)
        ) AS json_classificacao"""
    ).select(
        "review_id", "rating", "language", "review_text", "json_classificacao",
        get_json_object("json_classificacao", "$.categoria").alias("categoria"),
        get_json_object("json_classificacao", "$.urgencia").alias("urgencia"),
        get_json_object("json_classificacao", "$.sentimento").alias("sentimento"),
        get_json_object("json_classificacao", "$.problema").alias("problema"),
        get_json_object("json_classificacao", "$.acao").alias("acao_recomendada"),
    )

    # Append na tabela existente (merge/append incremental)
    df_novos_classified.write \
        .mode("append") \
        .saveAsTable("main.genai_workshop.customer_reviews_classified")

    print(f"✅ {df_novos_classified.count()} novos reviews classificados e salvos.")
else:
    print("ℹ️ Nenhum review novo para processar.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verificar Resultados Finais

# COMMAND ----------

# DBTITLE 1,Consulta final: reviews urgentes por categoria
# MAGIC %sql
# MAGIC SELECT
# MAGIC   categoria,
# MAGIC   urgencia,
# MAGIC   COUNT(*) AS qtd,
# MAGIC   ROUND(AVG(rating), 2) AS avg_rating,
# MAGIC   COLLECT_LIST(acao_recomendada)[0] AS exemplo_acao
# MAGIC FROM main.genai_workshop.customer_reviews_classified
# MAGIC WHERE sentimento = 'negativo'
# MAGIC GROUP BY 1, 2
# MAGIC ORDER BY qtd DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resumo do Bloco
# MAGIC
# MAGIC | O que aprendemos | Quando usar |
# MAGIC |------------------|-------------|
# MAGIC | `ai_query` com prompt customizado | Quando as funções prontas não atendem |
# MAGIC | Structured output em JSON | Quando precisa de campos estruturados para análise |
# MAGIC | `get_json_object()` para parsear | Transformar JSON de LLM em colunas |
# MAGIC | `selectExpr` com ai_query em PySpark | Enriquecer DataFrames em escala |
# MAGIC | Pipeline incremental | Processar apenas dados novos em produção |
# MAGIC
# MAGIC ---
# MAGIC **Próximo bloco:** [04_ai_gateway] — Governança, rate limits e observabilidade