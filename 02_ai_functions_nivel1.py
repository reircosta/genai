# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — AI Functions Nível 1: Funções SQL Prontas
# MAGIC ## Bloco 3 | 0:40–1:20 (40 min)
# MAGIC
# MAGIC **Objetivo:** Aplicar GenAI diretamente sobre dados tabulares usando AI Functions em SQL,
# MAGIC sem escrever código Python. Enriquecer a tabela `customer_reviews` com resumos, sentimentos
# MAGIC e traduções gerados por LLMs.
# MAGIC
# MAGIC **Pré-requisito:** Execute o notebook `00_setup` antes deste.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### AI Functions disponíveis neste bloco
# MAGIC
# MAGIC | Função | O que faz | Exemplo |
# MAGIC |--------|-----------|---------|
# MAGIC | `ai_summarize(text, num_words)` | Resume um texto | `ai_summarize(review_text, 30)` |
# MAGIC | `ai_analyze_sentiment(text)` | Retorna positivo/negativo/neutro | `ai_analyze_sentiment(review_text)` |
# MAGIC | `ai_translate(text, lang)` | Traduz para o idioma especificado | `ai_translate(review_text, 'pt')` |
# MAGIC | `ai_classify(text, labels)` | Classifica em categorias | `ai_classify(text, ARRAY('urgente','normal'))` |
# MAGIC | `ai_extract(text, fields)` | Extrai campos estruturados | `ai_extract(text, ARRAY('problema','solução'))` |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 1 — Explorar os Dados Base

# COMMAND ----------

# DBTITLE 1,Passo 1: Ver amostra dos reviews
# MAGIC %sql
# MAGIC SELECT
# MAGIC   review_id,
# MAGIC   language,
# MAGIC   rating,
# MAGIC   category,
# MAGIC   review_text,
# MAGIC   review_date
# MAGIC FROM main.genai_workshop.customer_reviews
# MAGIC ORDER BY review_id
# MAGIC LIMIT 15;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 2 — ai_summarize: Resumo Automático

# COMMAND ----------

# DBTITLE 1,Passo 2: Resumir reviews com ai_summarize
# MAGIC %sql
# MAGIC -- ai_summarize(texto, max_palavras) — gera um resumo conciso
# MAGIC SELECT
# MAGIC   review_id,
# MAGIC   rating,
# MAGIC   review_text,
# MAGIC   ai_summarize(review_text, 20) AS resumo
# MAGIC FROM main.genai_workshop.customer_reviews
# MAGIC WHERE language = 'pt'
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC **Exercício:** Modifique o número de palavras do resumo (tente 10, 20, 40).
# MAGIC Como a qualidade do resumo muda com o tamanho?

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 3 — ai_analyze_sentiment: Análise de Sentimento

# COMMAND ----------

# DBTITLE 1,Passo 3: Análise de sentimento
# MAGIC %sql
# MAGIC -- ai_analyze_sentiment(texto) — retorna: 'positive', 'negative', 'neutral' ou 'mixed'
# MAGIC SELECT
# MAGIC   review_id,
# MAGIC   rating,
# MAGIC   review_text,
# MAGIC   ai_analyze_sentiment(review_text) AS sentimento
# MAGIC FROM main.genai_workshop.customer_reviews
# MAGIC LIMIT 15;

# COMMAND ----------

# MAGIC %md
# MAGIC **Discussão:** O sentimento gerado pelo LLM coincide com o `rating` dado pelo cliente?
# MAGIC Quando eles divergem e por quê?

# COMMAND ----------

# DBTITLE 1,Validar sentimento vs. rating numérico
# MAGIC %sql
# MAGIC -- Comparar sentimento do LLM com o rating do cliente
# MAGIC SELECT
# MAGIC   CASE
# MAGIC     WHEN rating >= 4 THEN 'positivo'
# MAGIC     WHEN rating = 3  THEN 'neutro'
# MAGIC     ELSE 'negativo'
# MAGIC   END AS sentimento_pelo_rating,
# MAGIC   ai_analyze_sentiment(review_text) AS sentimento_pelo_llm,
# MAGIC   COUNT(*) AS qtd
# MAGIC FROM main.genai_workshop.customer_reviews
# MAGIC GROUP BY 1, 2
# MAGIC ORDER BY 1, 2;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 4 — ai_translate: Tradução Automática

# COMMAND ----------

# DBTITLE 1,Passo 4: Traduzir reviews para português
# MAGIC %sql
# MAGIC -- ai_translate(texto, idioma_destino) — traduz automaticamente
# MAGIC SELECT
# MAGIC   review_id,
# MAGIC   language AS idioma_original,
# MAGIC   review_text AS texto_original,
# MAGIC   ai_translate(review_text, 'pt') AS texto_em_portugues
# MAGIC FROM main.genai_workshop.customer_reviews
# MAGIC WHERE language != 'pt'
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 5 — ai_classify: Classificação por Urgência

# COMMAND ----------

# DBTITLE 1,Passo 5: Classificar urgência dos reviews negativos
# MAGIC %sql
# MAGIC -- ai_classify(texto, array_de_labels) — classifica em categorias definidas
# MAGIC SELECT
# MAGIC   review_id,
# MAGIC   rating,
# MAGIC   review_text,
# MAGIC   ai_classify(
# MAGIC     review_text,
# MAGIC     ARRAY('urgente - requer resposta em 2h', 'alto - responder hoje', 'normal - responder em 24h', 'baixo - responder em 72h')
# MAGIC   ) AS nivel_urgencia
# MAGIC FROM main.genai_workshop.customer_reviews
# MAGIC WHERE rating <= 2
# MAGIC ORDER BY review_id;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 6 — Criar Tabela Enriquecida

# COMMAND ----------

# DBTITLE 1,Passo 6: Combinar tudo em uma tabela enriquecida
# MAGIC %sql
# MAGIC -- ATENÇÃO: Esta query chama o LLM para cada linha × número de funções.
# MAGIC -- Para datasets grandes, use filtros (WHERE) para processar apenas o necessário.
# MAGIC -- Boas práticas: processar apenas dados novos (streaming), usar cache de resultados.
# MAGIC
# MAGIC CREATE OR REPLACE TABLE main.genai_workshop.customer_reviews_enriched AS
# MAGIC SELECT
# MAGIC   review_id,
# MAGIC   review_date,
# MAGIC   language,
# MAGIC   rating,
# MAGIC   category,
# MAGIC   review_text,
# MAGIC   -- Enriquecimentos via AI Functions
# MAGIC   ai_summarize(review_text, 25)                                  AS resumo,
# MAGIC   ai_analyze_sentiment(review_text)                              AS sentimento,
# MAGIC   ai_translate(review_text, 'pt')                                AS texto_pt,
# MAGIC   ai_classify(
# MAGIC     review_text,
# MAGIC     ARRAY('urgente', 'alto', 'normal', 'baixo')
# MAGIC   )                                                               AS urgencia,
# MAGIC   CURRENT_TIMESTAMP()                                            AS enriched_at
# MAGIC FROM main.genai_workshop.customer_reviews;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Passo 7 — Explorar e Analisar os Resultados

# COMMAND ----------

# DBTITLE 1,Passo 7: Visualizar tabela enriquecida
# MAGIC %sql
# MAGIC SELECT
# MAGIC   review_id,
# MAGIC   language,
# MAGIC   rating,
# MAGIC   resumo,
# MAGIC   sentimento,
# MAGIC   urgencia,
# MAGIC   LEFT(texto_pt, 100) AS texto_pt_preview
# MAGIC FROM main.genai_workshop.customer_reviews_enriched
# MAGIC ORDER BY review_id
# MAGIC LIMIT 20;

# COMMAND ----------

# DBTITLE 1,Dashboard: Reviews críticos que precisam de ação imediata
# MAGIC %sql
# MAGIC -- Identificar reviews negativos e urgentes para priorização
# MAGIC SELECT
# MAGIC   review_id,
# MAGIC   review_date,
# MAGIC   category,
# MAGIC   rating,
# MAGIC   urgencia,
# MAGIC   resumo,
# MAGIC   review_text
# MAGIC FROM main.genai_workshop.customer_reviews_enriched
# MAGIC WHERE sentimento = 'negative'
# MAGIC   AND urgencia IN ('urgente', 'alto')
# MAGIC ORDER BY rating ASC, review_date DESC;

# COMMAND ----------

# DBTITLE 1,Análise agregada por categoria e urgência
# MAGIC %sql
# MAGIC SELECT
# MAGIC   category,
# MAGIC   sentimento,
# MAGIC   urgencia,
# MAGIC   COUNT(*) AS qtd_reviews,
# MAGIC   ROUND(AVG(rating), 2) AS avg_rating
# MAGIC FROM main.genai_workshop.customer_reviews_enriched
# MAGIC GROUP BY 1, 2, 3
# MAGIC ORDER BY qtd_reviews DESC;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Boas Práticas e Considerações de Custo
# MAGIC
# MAGIC | Prática | Motivo |
# MAGIC |---------|--------|
# MAGIC | Processar apenas dados novos (`WHERE enriched_at IS NULL`) | Evita reprocessar dados já enriquecidos |
# MAGIC | Usar `LIMIT` durante desenvolvimento | Testa a query sem gerar custo alto |
# MAGIC | Cachear resultados em tabela Delta | LLMs têm latência — não recalcular desnecessariamente |
# MAGIC | Filtrar por data (`WHERE review_date >= '2025-01-01'`) | Foca nos dados relevantes |
# MAGIC | Combinar funções em uma única query | Minimiza número de roundtrips ao modelo |
# MAGIC
# MAGIC ---
# MAGIC **Próximo bloco:** [03_ai_functions_nivel2] — `ai_query` genérico, Python e pipelines

# COMMAND ----------

# MAGIC %md
# MAGIC ## (Opcional) ai_extract: Extração de Campos Estruturados

# COMMAND ----------

# DBTITLE 1,Bonus: Extrair campos específicos com ai_extract
# MAGIC %sql
# MAGIC -- ai_extract: extrai campos nomeados de texto livre
# MAGIC SELECT
# MAGIC   review_id,
# MAGIC   review_text,
# MAGIC   ai_extract(
# MAGIC     review_text,
# MAGIC     ARRAY('problema_principal', 'produto_mencionado', 'solicitacao_cliente')
# MAGIC   ) AS campos_extraidos
# MAGIC FROM main.genai_workshop.customer_reviews
# MAGIC WHERE rating <= 2
# MAGIC LIMIT 5;