# Databricks notebook source
# MAGIC %md
# MAGIC # 05 — Capstone: Central de Feedback Inteligente (End-to-End)
# MAGIC ## Bloco 6 | 2:35–3:00 (25 min)
# MAGIC
# MAGIC **Objetivo:** Conectar todos os blocos do workshop em um caso de uso realista:
# MAGIC uma "Central de Feedback Inteligente" que processa reviews de clientes de ponta a ponta.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Arquitetura do Caso de Uso
# MAGIC
# MAGIC ```
# MAGIC ┌────────────────────────────────────────────────────────────────────┐
# MAGIC │                    CENTRAL DE FEEDBACK INTELIGENTE                 │
# MAGIC ├─────────────────┬───────────────────────┬──────────────────────────┤
# MAGIC │   BRONZE        │        SILVER          │         GOLD            │
# MAGIC │                 │                        │                         │
# MAGIC │ customer_reviews│  AI Functions:         │ customer_reviews_curated│
# MAGIC │ (dados brutos)  │  - ai_summarize()      │  (pronto para consumo)  │
# MAGIC │                 │  - ai_query() → JSON   │                         │
# MAGIC │                 │  - ai_translate()      │                         │
# MAGIC │                 │  - ai_classify()       │                         │
# MAGIC └─────────────────┴───────────────────────┴──────────────────────────┘
# MAGIC                                                        │
# MAGIC                                            ┌───────────▼───────────┐
# MAGIC                                            │   Model Serving       │
# MAGIC                                            │  + AI Gateway         │
# MAGIC                                            │ (resposta ao cliente) │
# MAGIC                                            └───────────────────────┘
# MAGIC ```
# MAGIC
# MAGIC **Pré-requisitos:** Notebooks 00, 02, 03 executados com sucesso.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Etapa 1 — Bronze: Dados de Reviews Brutos

# COMMAND ----------

# DBTITLE 1,Etapa 1: Verificar dados bronze
# MAGIC %sql
# MAGIC -- Verificar os dados brutos disponíveis
# MAGIC SELECT
# MAGIC   COUNT(*) AS total_reviews,
# MAGIC   SUM(CASE WHEN rating <= 2 THEN 1 ELSE 0 END) AS negativos,
# MAGIC   SUM(CASE WHEN rating = 3 THEN 1 ELSE 0 END) AS neutros,
# MAGIC   SUM(CASE WHEN rating >= 4 THEN 1 ELSE 0 END) AS positivos,
# MAGIC   COUNT(DISTINCT language) AS idiomas,
# MAGIC   MIN(review_date) AS data_mais_antiga,
# MAGIC   MAX(review_date) AS data_mais_recente
# MAGIC FROM main.genai_workshop.customer_reviews;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Etapa 2 — Silver: Pipeline de Enriquecimento com AI Functions

# COMMAND ----------

# DBTITLE 1,Etapa 2: Pipeline completo de enriquecimento (Silver layer)
from pyspark.sql.functions import col, get_json_object, current_timestamp, when, lit, expr

print("🚀 Iniciando pipeline de enriquecimento Silver...\n")

# Ler dados brutos
df_bronze = spark.table("main.genai_workshop.customer_reviews")
total = df_bronze.count()
print(f"📥 Reviews para processar: {total}")

# Aplicar todas as AI Functions em uma passagem (mais eficiente)
# Nota: cada função faz uma chamada ao LLM - use LIMIT em desenvolvimento
df_silver = df_bronze.selectExpr(
    # Campos originais
    "review_id",
    "review_date",
    "language",
    "rating",
    "category AS categoria_original",
    "review_text",

    # Enriquecimentos com AI Functions
    "ai_summarize(review_text, 25) AS resumo",
    "ai_analyze_sentiment(review_text) AS sentimento",
    """CASE WHEN language != 'pt'
       THEN ai_translate(review_text, 'pt')
       ELSE review_text
    END AS texto_pt""",

    # Classificação estruturada via ai_query
    """ai_query(
        'databricks-meta-llama-3-3-70b-instruct',
        concat(
            'Classifique este review de cliente. Retorne SOMENTE JSON válido: ',
            '{{"urgencia":"urgente/alto/normal/baixo",',
            '"categoria":"produto/atendimento/faturamento/suporte/acesso/preco",',
            '"problema":"máximo 8 palavras",',
            '"acao_sugerida":"máximo 12 palavras"}}. ',
            'Review: ', review_text
        )
    ) AS classificacao_json"""
)

print("⏳ Processando AI Functions (isso pode levar alguns minutos)...")

# Materializar e parsear JSON
df_silver_parsed = df_silver.select(
    "review_id", "review_date", "language", "rating",
    "categoria_original", "review_text", "resumo", "sentimento", "texto_pt",
    "classificacao_json",
    get_json_object("classificacao_json", "$.urgencia").alias("urgencia"),
    get_json_object("classificacao_json", "$.categoria").alias("categoria_llm"),
    get_json_object("classificacao_json", "$.problema").alias("problema_identificado"),
    get_json_object("classificacao_json", "$.acao_sugerida").alias("acao_sugerida"),
    current_timestamp().alias("processed_at")
)

print(f"✅ Enriquecimento concluído: {df_silver_parsed.count()} reviews processados.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Etapa 3 — Gold: Tabela Curada para Consumo

# COMMAND ----------

# DBTITLE 1,Etapa 3: Salvar camada Gold
df_silver_parsed.write \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .saveAsTable("main.genai_workshop.customer_reviews_curated")

print("✅ Tabela customer_reviews_curated salva na camada Gold!")
print(f"   Path: main.genai_workshop.customer_reviews_curated")

# COMMAND ----------

# DBTITLE 1,Verificar tabela Gold
# MAGIC %sql
# MAGIC SELECT
# MAGIC   review_id,
# MAGIC   review_date,
# MAGIC   language,
# MAGIC   rating,
# MAGIC   sentimento,
# MAGIC   urgencia,
# MAGIC   categoria_llm,
# MAGIC   problema_identificado,
# MAGIC   acao_sugerida,
# MAGIC   resumo,
# MAGIC   LEFT(texto_pt, 80) AS texto_pt_preview
# MAGIC FROM main.genai_workshop.customer_reviews_curated
# MAGIC ORDER BY
# MAGIC   CASE urgencia
# MAGIC     WHEN 'urgente' THEN 1
# MAGIC     WHEN 'alto'    THEN 2
# MAGIC     WHEN 'normal'  THEN 3
# MAGIC     ELSE 4
# MAGIC   END,
# MAGIC   rating ASC
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Etapa 4 — Model Serving: Gerar Resposta Personalizada ao Cliente

# COMMAND ----------

# DBTITLE 1,Etapa 4: Gerar respostas personalizadas via Model Serving
from databricks.sdk import WorkspaceClient

w = WorkspaceClient()
MODEL = "databricks-meta-llama-3-3-70b-instruct"

SYSTEM_PROMPT = """Você é um especialista em Customer Success de uma empresa de tecnologia.
Sua missão é redigir respostas empáticas, profissionais e acionáveis para clientes
que deixaram feedback negativo. Sempre:
1. Reconheça o problema com empatia
2. Peça desculpas pelo inconveniente
3. Apresente uma ação concreta de resolução
4. Ofereça contato direto para acompanhamento
Máximo de 4 frases. Língua: português brasileiro."""

print("=== Gerando respostas personalizadas para reviews críticos ===\n")

# Buscar os 3 reviews mais urgentes
reviews_urgentes = spark.sql("""
    SELECT review_id, rating, review_text, urgencia, categoria_llm, problema_identificado, acao_sugerida
    FROM main.genai_workshop.customer_reviews_curated
    WHERE sentimento = 'negative' AND urgencia IN ('urgente', 'alto')
    ORDER BY rating ASC, review_id ASC
    LIMIT 3
""").collect()

respostas = []

for row in reviews_urgentes:
    print(f"--- Review #{row.review_id} (Rating: {row.rating}/5 | Urgência: {row.urgencia}) ---")
    print(f"📝 Review: {row.review_text[:120]}...")
    print(f"🔍 Problema: {row.problema_identificado}")
    print(f"💡 Ação sugerida: {row.acao_sugerida}")

    try:
        response = w.serving_endpoints.query(
            name=MODEL,
            messages=[
                {"role": "system", "content": SYSTEM_PROMPT},
                {"role": "user",   "content": f"Review do cliente: {row.review_text}"}
            ],
            temperature=0.3,
            max_tokens=256
        )
        resposta = response.choices[0].message.content
        tokens = response.usage.total_tokens if response.usage else "N/A"
        print(f"🤖 Resposta ao cliente:\n{resposta}")
        print(f"📊 Tokens usados: {tokens}\n")

        respostas.append({
            "review_id": row.review_id,
            "urgencia": row.urgencia,
            "review_text": row.review_text,
            "resposta_gerada": resposta
        })

    except Exception as e:
        print(f"❌ Erro ao gerar resposta: {e}\n")

print(f"✅ {len(respostas)} respostas geradas com sucesso.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Etapa 5 — Salvar Respostas Geradas

# COMMAND ----------

# DBTITLE 1,Etapa 5: Persistir respostas em tabela Delta
if respostas:
    from pyspark.sql.types import StructType, StructField, IntegerType, StringType

    schema_respostas = StructType([
        StructField("review_id", IntegerType()),
        StructField("urgencia", StringType()),
        StructField("review_text", StringType()),
        StructField("resposta_gerada", StringType()),
    ])

    df_respostas = spark.createDataFrame(respostas, schema=schema_respostas) \
        .withColumn("gerado_em", current_timestamp())

    df_respostas.write \
        .mode("overwrite") \
        .saveAsTable("main.genai_workshop.respostas_geradas")

    print("✅ Respostas salvas em main.genai_workshop.respostas_geradas")
    display(df_respostas.select("review_id", "urgencia", "resposta_gerada", "gerado_em"))
else:
    print("⚠️ Nenhuma resposta para salvar.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Etapa 6 — Dashboard Executivo de Resultados

# COMMAND ----------

# DBTITLE 1,Etapa 6: Dashboard de resultados do pipeline
# MAGIC %sql
# MAGIC -- KPIs do pipeline de feedback inteligente
# MAGIC SELECT
# MAGIC   'Total Reviews Processados'        AS metrica, COUNT(*)                                AS valor FROM main.genai_workshop.customer_reviews_curated
# MAGIC UNION ALL
# MAGIC SELECT 'Reviews Negativos Identificados',  COUNT(*) FROM main.genai_workshop.customer_reviews_curated WHERE sentimento = 'negative'
# MAGIC UNION ALL
# MAGIC SELECT 'Reviews Urgentes (ação imediata)', COUNT(*) FROM main.genai_workshop.customer_reviews_curated WHERE urgencia = 'urgente'
# MAGIC UNION ALL
# MAGIC SELECT 'Reviews Alto (responder hoje)',    COUNT(*) FROM main.genai_workshop.customer_reviews_curated WHERE urgencia = 'alto'
# MAGIC UNION ALL
# MAGIC SELECT 'Respostas Geradas Automaticamente',COUNT(*) FROM main.genai_workshop.respostas_geradas;

# COMMAND ----------

# DBTITLE 1,Distribuição por urgência e categoria
# MAGIC %sql
# MAGIC SELECT
# MAGIC   urgencia,
# MAGIC   categoria_llm,
# MAGIC   COUNT(*) AS qtd,
# MAGIC   ROUND(AVG(rating), 2) AS avg_rating,
# MAGIC   COUNT(CASE WHEN sentimento = 'negative' THEN 1 END) AS negativos
# MAGIC FROM main.genai_workshop.customer_reviews_curated
# MAGIC GROUP BY 1, 2
# MAGIC ORDER BY
# MAGIC   CASE urgencia WHEN 'urgente' THEN 1 WHEN 'alto' THEN 2 WHEN 'normal' THEN 3 ELSE 4 END,
# MAGIC   qtd DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Tabelas Criadas ao Longo do Workshop
# MAGIC
# MAGIC | Tabela | Descrição | Notebook |
# MAGIC |--------|-----------|----------|
# MAGIC | `main.genai_workshop.customer_reviews` | Dados brutos (Bronze) | 00_setup |
# MAGIC | `main.genai_workshop.customer_reviews_enriched` | Enriquecido com funções prontas (Silver) | 02_nivel1 |
# MAGIC | `main.genai_workshop.customer_reviews_classified` | Classificado com ai_query (Silver+) | 03_nivel2 |
# MAGIC | `main.genai_workshop.customer_reviews_curated` | Pipeline completo (Gold) | 05_capstone |
# MAGIC | `main.genai_workshop.respostas_geradas` | Respostas automáticas ao cliente | 05_capstone |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conclusão do Workshop
# MAGIC
# MAGIC ### O que construímos juntos:
# MAGIC
# MAGIC | Ferramenta | O que aprendemos | Caso de uso |
# MAGIC |------------|------------------|-------------|
# MAGIC | **AI Playground** | Prototipar prompts, comparar modelos, ajustar parâmetros | Ideação rápida, demos para stakeholders |
# MAGIC | **AI Functions (nível 1)** | `ai_summarize`, `ai_translate`, `ai_analyze_sentiment` | Enriquecimento SQL em escala |
# MAGIC | **AI Functions (nível 2)** | `ai_query` com JSON estruturado, PySpark, pipelines | Classificações customizadas e pipelines |
# MAGIC | **AI Gateway** | Rate limits, inference tables, usage tracking, guardrails | Governança e controle de custos em produção |
# MAGIC | **Capstone** | Pipeline Bronze → Silver → Gold + Model Serving | Caso de uso real end-to-end |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Próximos passos sugeridos:
# MAGIC
# MAGIC 1. **Agents** — Construir agentes com ferramentas usando `databricks-agents`
# MAGIC 2. **RAG** — Implementar Retrieval Augmented Generation com Vector Search
# MAGIC 3. **Fine-tuning** — Ajustar um modelo para seu domínio específico
# MAGIC 4. **MLflow** — Rastrear experimentos, versionar prompts e avaliar modelos
# MAGIC 5. **Delta Live Tables** — Transformar o pipeline em streaming contínuo
# MAGIC
# MAGIC ---
# MAGIC **Documentação oficial:** https://docs.databricks.com/en/generative-ai/index.html