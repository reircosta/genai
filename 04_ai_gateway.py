# Databricks notebook source
# MAGIC %md
# MAGIC # 04 — AI Gateway: Governança, Rate Limits e Observabilidade
# MAGIC ## Bloco 5 | 2:00–2:35 (35 min)
# MAGIC
# MAGIC **Objetivo:** Configurar e monitorar o AI Gateway em endpoints de Model Serving para
# MAGIC garantir governança, controle de custos e observabilidade do uso de LLMs na organização.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### O que é AI Gateway?
# MAGIC
# MAGIC AI Gateway é uma camada de governança sobre endpoints de **Mosaic AI Model Serving**.
# MAGIC Ele adiciona controles sobre **quem** usa, **quanto** usa e **o que** foi enviado/recebido.
# MAGIC
# MAGIC ```
# MAGIC ┌──────────────────────────────────────────────┐
# MAGIC │  Aplicações / Notebooks / SQL / AI Functions │
# MAGIC └──────────────────────┬───────────────────────┘
# MAGIC                        │
# MAGIC              ┌─────────▼──────────┐
# MAGIC              │    AI GATEWAY      │
# MAGIC              │  ┌──────────────┐  │
# MAGIC              │  │ Rate Limits  │  │
# MAGIC              │  │ Usage Track  │  │
# MAGIC              │  │ Payload Log  │  │
# MAGIC              │  │ Guardrails   │  │
# MAGIC              │  └──────────────┘  │
# MAGIC              └─────────┬──────────┘
# MAGIC                        │
# MAGIC              ┌─────────▼──────────┐
# MAGIC              │  Model Serving     │
# MAGIC              │  (Foundation Model │
# MAGIC              │   ou Externo)      │
# MAGIC              └────────────────────┘
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte A — Explorar Endpoints Disponíveis

# COMMAND ----------

# DBTITLE 1,A1: Listar endpoints de Model Serving disponíveis
from databricks.sdk import WorkspaceClient
import json

w = WorkspaceClient()

print("=== Endpoints de Model Serving disponíveis ===\n")

try:
    endpoints = list(w.serving_endpoints.list())
    for ep in endpoints:
        state = ep.state.ready.value if ep.state and ep.state.ready else "N/A"
        print(f"📌 Nome: {ep.name}")
        print(f"   Estado: {state}")
        if ep.config and ep.config.served_entities:
            for entity in ep.config.served_entities:
                if hasattr(entity, 'foundation_model') and entity.foundation_model:
                    print(f"   Modelo: {entity.foundation_model.name}")
                elif hasattr(entity, 'external_model') and entity.external_model:
                    print(f"   Modelo Externo: {entity.external_model.name}")
        print()
except Exception as e:
    print(f"Erro ao listar endpoints: {e}")
    print("\nℹ️ Verifique se você tem permissão de lista no workspace.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte B — Configurar AI Gateway via UI
# MAGIC
# MAGIC ### Como configurar no UI (passo a passo):
# MAGIC
# MAGIC **1. Acessar Model Serving**
# MAGIC - Menu lateral: **Machine Learning** → **Serving**
# MAGIC - Clique no endpoint que deseja configurar
# MAGIC
# MAGIC **2. Aba AI Gateway**
# MAGIC - Clique na aba **"AI Gateway"** na página do endpoint
# MAGIC
# MAGIC **3. Inference Tables (Payload Logging)**
# MAGIC - Ative **"Enable inference tables"**
# MAGIC - Escolha um catalog e schema para salvar os logs
# MAGIC - Os requests e responses serão salvos automaticamente em Delta Tables
# MAGIC
# MAGIC **4. Rate Limits**
# MAGIC - Clique em **"Add rate limit"**
# MAGIC - Configure por: usuário / workspace / endpoint
# MAGIC - Métricas: requests/minuto, tokens/minuto, tokens/dia
# MAGIC
# MAGIC **5. Guardrails (se disponível)**
# MAGIC - Filtra conteúdo inadequado, PII, ou tópicos proibidos
# MAGIC - Pode bloquear ou apenas alertar

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte C — Configurar AI Gateway via API/SDK

# COMMAND ----------

# DBTITLE 1,C1: Ver configuração atual de AI Gateway de um endpoint
# Substitua pelo nome de um endpoint disponível no seu workspace
# Use a lista do passo A1 para encontrar um endpoint válido
ENDPOINT_NAME = "databricks-meta-llama-3-3-70b-instruct"  # Ajuste conforme necessário

try:
    endpoint = w.serving_endpoints.get(name=ENDPOINT_NAME)

    print(f"=== Configuração do endpoint: {ENDPOINT_NAME} ===\n")

    if hasattr(endpoint, 'ai_gateway') and endpoint.ai_gateway:
        gw = endpoint.ai_gateway
        print("✅ AI Gateway configurado!")

        if hasattr(gw, 'inference_table_config') and gw.inference_table_config:
            cfg = gw.inference_table_config
            print(f"\n📋 Inference Tables:")
            print(f"   Habilitado: {cfg.enabled}")
            if cfg.enabled:
                print(f"   Catalog: {cfg.catalog_name}")
                print(f"   Schema: {cfg.schema_name}")
                print(f"   Tabela prefix: {cfg.table_name_prefix}")

        if hasattr(gw, 'rate_limits') and gw.rate_limits:
            print(f"\n⏱️ Rate Limits:")
            for rl in gw.rate_limits:
                print(f"   - {rl.calls} calls/{rl.renewal_period} por {rl.key}")

        if hasattr(gw, 'usage_tracking_config') and gw.usage_tracking_config:
            print(f"\n📊 Usage Tracking: {gw.usage_tracking_config.enabled}")
    else:
        print("⚠️ AI Gateway não configurado neste endpoint.")
        print("\nPara configurar, acesse o endpoint no UI → aba 'AI Gateway'")
        print("Ou use o SDK conforme o exemplo abaixo.")

except Exception as e:
    print(f"Erro: {e}")
    print(f"\n💡 O endpoint '{ENDPOINT_NAME}' pode ser um foundation model gerenciado.")
    print("   Foundation models gerenciados não requerem configuração de AI Gateway.")
    print("   Para praticar, use um endpoint customizado criado no Model Serving.")

# COMMAND ----------

# DBTITLE 1,C2: Exemplo de configuração de AI Gateway via SDK (referência)
# Este bloco é um EXEMPLO de código. Execute apenas se tiver um endpoint customizado.
# Não execute com foundation models gerenciados pela Databricks.

EXEMPLO_CONFIGURACAO = """
from databricks.sdk.service.serving import (
    AiGatewayConfig,
    AiGatewayInferenceTableConfig,
    AiGatewayRateLimit,
    AiGatewayRateLimitRenewalPeriod,
    AiGatewayRateLimitKey,
    AiGatewayUsageTrackingConfig,
)

# Configurar AI Gateway em um endpoint customizado
w.serving_endpoints.put_ai_gateway(
    name="MEU_ENDPOINT_CUSTOMIZADO",  # <-- substitua pelo seu endpoint
    inference_table_config=AiGatewayInferenceTableConfig(
        enabled=True,
        catalog_name="main",
        schema_name="genai_workshop",
        table_name_prefix="inference_logs_"
    ),
    rate_limits=[
        AiGatewayRateLimit(
            calls=10,
            renewal_period=AiGatewayRateLimitRenewalPeriod.MINUTE,
            key=AiGatewayRateLimitKey.USER
        )
    ],
    usage_tracking_config=AiGatewayUsageTrackingConfig(enabled=True),
)
print("✅ AI Gateway configurado com sucesso!")
"""

print("=== Código de referência para configurar AI Gateway ===")
print(EXEMPLO_CONFIGURACAO)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte D — Fazer Chamadas de Teste e Monitorar

# COMMAND ----------

# DBTITLE 1,D1: Gerar tráfego de teste para monitoramento
import time

print("Gerando chamadas de teste para monitoramento...\n")

test_prompts = [
    "Explique Delta Lake em uma frase.",
    "Quais são os benefícios do Databricks Lakehouse?",
    "O que é Unity Catalog?",
    "Como funciona o MLflow?",
    "Descreva o AI Gateway da Databricks.",
]

for i, prompt in enumerate(test_prompts, 1):
    try:
        response = w.serving_endpoints.query(
            name=ENDPOINT_NAME,
            messages=[
                {"role": "system", "content": "Responda em no máximo 2 frases em português."},
                {"role": "user",   "content": prompt}
            ],
            max_tokens=128,
            temperature=0.1
        )
        answer = response.choices[0].message.content
        tokens = response.usage.total_tokens if response.usage else "N/A"
        print(f"✅ [{i}/{len(test_prompts)}] '{prompt[:40]}...'")
        print(f"   Tokens: {tokens} | Resposta: {answer[:80]}...")
        print()
    except Exception as e:
        print(f"❌ [{i}/{len(test_prompts)}] Erro: {e}\n")

print("Chamadas de teste concluídas.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte E — Consultar Tabelas de Usage e Inference

# COMMAND ----------

# DBTITLE 1,E1: Consultar system tables de usage (Model Serving)
# MAGIC %sql
# MAGIC -- Usage de todos os endpoints nas últimas 24h
# MAGIC -- Requer permissão de leitura nas system tables
# MAGIC SELECT
# MAGIC   endpoint_name,
# MAGIC   DATE_TRUNC('hour', timestamp) AS hora,
# MAGIC   COUNT(*) AS num_requests,
# MAGIC   SUM(input_token_count)  AS total_input_tokens,
# MAGIC   SUM(output_token_count) AS total_output_tokens,
# MAGIC   SUM(input_token_count + output_token_count) AS total_tokens
# MAGIC FROM system.serving.served_entities_usage
# MAGIC WHERE timestamp >= NOW() - INTERVAL 1 DAY
# MAGIC GROUP BY 1, 2
# MAGIC ORDER BY hora DESC, num_requests DESC;

# COMMAND ----------

# DBTITLE 1,E2: Top usuários por consumo de tokens
# MAGIC %sql
# MAGIC SELECT
# MAGIC   executed_by AS usuario,
# MAGIC   endpoint_name,
# MAGIC   COUNT(*) AS num_requests,
# MAGIC   SUM(input_token_count + output_token_count) AS total_tokens
# MAGIC FROM system.serving.served_entities_usage
# MAGIC WHERE timestamp >= NOW() - INTERVAL 7 DAY
# MAGIC GROUP BY 1, 2
# MAGIC ORDER BY total_tokens DESC
# MAGIC LIMIT 20;

# COMMAND ----------

# DBTITLE 1,E3: Verificar inference tables (se configuradas)
# MAGIC %sql
# MAGIC -- Se inference tables foram configuradas, os logs ficam em:
# MAGIC -- [catalog].[schema].[table_prefix]_payload
# MAGIC -- Exemplo:
# MAGIC -- SELECT * FROM main.genai_workshop.inference_logs_payload LIMIT 10;
# MAGIC
# MAGIC -- Por ora, listamos as tabelas do schema do workshop:
# MAGIC SHOW TABLES IN main.genai_workshop;

# COMMAND ----------

# MAGIC %md
# MAGIC ## Parte F — Análise de Padrões de Uso

# COMMAND ----------

# DBTITLE 1,F1: Dashboard de uso com Python
import pandas as pd
import json

# Coletar usage via SDK
print("=== Análise de Uso dos Últimos 7 Dias ===\n")

try:
    usage_df = spark.sql("""
        SELECT
            DATE(timestamp) AS data,
            endpoint_name,
            COUNT(*) AS requests,
            SUM(input_token_count + output_token_count) AS tokens
        FROM system.serving.served_entities_usage
        WHERE timestamp >= NOW() - INTERVAL 7 DAY
        GROUP BY 1, 2
        ORDER BY 1 DESC, 3 DESC
    """)

    display(usage_df)

except Exception as e:
    print(f"ℹ️ System tables não acessíveis: {e}")
    print("\nPara acessar system tables, verifique:")
    print("  1. Permissão USE CATALOG system")
    print("  2. Permissão SELECT em system.serving.served_entities_usage")
    print("  3. Se o workspace tem system tables habilitadas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Resumo: Pilares do AI Gateway
# MAGIC
# MAGIC | Pilar | Como configurar | O que monitora |
# MAGIC |-------|----------------|----------------|
# MAGIC | **Usage Tracking** | Habilitar no AI Gateway | Tokens, requests por usuário/endpoint |
# MAGIC | **Rate Limits** | Definir calls/tokens por período | Previne abuso e controla custos |
# MAGIC | **Inference Tables** | Definir catalog/schema destino | Request/response completos em Delta |
# MAGIC | **Guardrails** | Habilitar e configurar filtros | Conteúdo inadequado, PII, tópicos |
# MAGIC | **System Tables** | `system.serving.*` | Histórico de uso agregado |
# MAGIC
# MAGIC ---
# MAGIC **Próximo bloco:** [05_capstone] — Central de Feedback Inteligente (End-to-End)