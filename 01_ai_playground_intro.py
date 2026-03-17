# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — AI Playground: Prompting e Comparação de Modelos
# MAGIC ## Bloco 2 | 0:15–0:40 (25 min)
# MAGIC
# MAGIC **Objetivo:** Interagir com LLMs diretamente no workspace, entender parâmetros de prompting
# MAGIC e comparar modelos usando o AI Playground — sem escrever uma linha de código.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Como abrir o AI Playground
# MAGIC
# MAGIC 1. No menu lateral esquerdo, clique em **Machine Learning**
# MAGIC 2. Acesse **Playground** (ou busque "Playground" na barra de pesquisa)
# MAGIC 3. Selecione um modelo no dropdown (ex: `databricks-meta-llama-3-3-70b-instruct`)
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Parâmetros importantes
# MAGIC
# MAGIC | Parâmetro | O que faz | Valor recomendado |
# MAGIC |-----------|-----------|-------------------|
# MAGIC | **System Prompt** | Define o comportamento/persona do modelo | "Você é um assistente de dados especialista em Databricks." |
# MAGIC | **Temperatura** | Controla a criatividade (0 = preciso, 1 = criativo) | 0.1 para resumos, 0.7 para textos criativos |
# MAGIC | **Max Tokens** | Limita o tamanho da resposta | 512 para respostas curtas, 2048 para longas |
# MAGIC | **Modelo** | Escolhe qual LLM usar | Varia por custo e capacidade |

# COMMAND ----------

# MAGIC %md
# MAGIC ## Exercício 1 — Melhorar um E-mail Ruim (10 min)
# MAGIC
# MAGIC ### Instruções
# MAGIC 1. Abra o **AI Playground**
# MAGIC 2. No campo **System Prompt**, cole:
# MAGIC ```
# MAGIC Você é um especialista em comunicação corporativa. Reescreva textos com clareza,
# MAGIC profissionalismo e objetividade. Mantenha o conteúdo original mas melhore o tom e a estrutura.
# MAGIC ```
# MAGIC 3. No chat, cole o e-mail abaixo e envie
# MAGIC 4. Repita com **temperatura 0.2** e depois **0.8** — observe as diferenças
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### E-mail para melhorar (copie e cole no Playground):
# MAGIC
# MAGIC ```
# MAGIC oi pessoal
# MAGIC
# MAGIC to mandando esse email pq precisamos falar sobre o projeto que ta atrasado,
# MAGIC o cliente ta bravo e a gente precisa fazer alguma coisa, nao sei bem o que mas
# MAGIC alguem precisa resolver isso urgente, talvez fazer uma reunião?? nao sei
# MAGIC me avisem
# MAGIC
# MAGIC abs
# MAGIC joao
# MAGIC ```
# MAGIC
# MAGIC **Discussão:** Qual versão ficou melhor com temperatura 0.2 vs 0.8? Por quê?

# COMMAND ----------

# MAGIC %md
# MAGIC ## Exercício 2 — Resumo Executivo (10 min)
# MAGIC
# MAGIC ### Instruções
# MAGIC 1. No **System Prompt**, cole:
# MAGIC ```
# MAGIC Você é um analista sênior de negócios. Sempre responda em português brasileiro.
# MAGIC Crie resumos executivos concisos, com no máximo 3 bullet points, focados em
# MAGIC impactos de negócio e próximos passos acionáveis.
# MAGIC ```
# MAGIC 2. No chat, cole o texto abaixo e peça: *"Crie um resumo executivo deste texto"*
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Texto para resumir (copie e cole):
# MAGIC
# MAGIC ```
# MAGIC A empresa XYZ iniciou sua jornada de transformação digital em 2023, migrando sua
# MAGIC infraestrutura legada de data warehouses Teradata para a plataforma Databricks Lakehouse.
# MAGIC O projeto envolveu a migração de mais de 2.000 tabelas, 500 jobs de ETL e 150 dashboards
# MAGIC de BI. Durante os primeiros 6 meses, a equipe de engenharia de dados enfrentou desafios
# MAGIC significativos na conversão de queries SQL proprietárias do Teradata para ANSI SQL compatível
# MAGIC com Databricks SQL. Foram necessários 3 sprints dedicados apenas para a conversão e validação
# MAGIC das queries mais complexas, incluindo aquelas que utilizavam extensões específicas do Teradata
# MAGIC como OREPLACE, ZEROIFNULL e QUALIFY. Após a migração completa, a empresa observou uma redução
# MAGIC de 67% nos custos de infraestrutura, uma melhoria de 4.2x no tempo de execução das queries
# MAGIC mais críticas, e conseguiu habilitar 3 novos casos de uso de Machine Learning que não eram
# MAGIC viáveis na plataforma anterior. O projeto foi concluído em 11 meses, 1 mês antes do prazo
# MAGIC estipulado, e com 15% abaixo do orçamento previsto.
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ## Exercício 3 — Comparação de Modelos Side-by-Side (5 min)
# MAGIC
# MAGIC ### Instruções
# MAGIC 1. No AI Playground, clique em **"Compare"** para ativar o modo side-by-side
# MAGIC 2. Selecione dois modelos diferentes (ex: um modelo menor e um maior)
# MAGIC 3. Envie a mesma pergunta para ambos:
# MAGIC ```
# MAGIC Explique o conceito de Delta Lake em 3 frases, para um executivo de negócios
# MAGIC que não tem background técnico.
# MAGIC ```
# MAGIC 4. Compare as respostas e discuta:
# MAGIC    - Qual foi mais clara e objetiva?
# MAGIC    - Qual usou menos jargão técnico?
# MAGIC    - Qual você usaria para comunicação com clientes?
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ### Pontos de reflexão:
# MAGIC - Modelos maiores são sempre melhores? Para qual tarefa?
# MAGIC - Como temperatura afeta respostas técnicas vs. criativas?
# MAGIC - O que é "alucinação" e como identificá-la?

# COMMAND ----------

# MAGIC %md
# MAGIC ## Conceitos-chave deste bloco
# MAGIC
# MAGIC | Conceito | Definição prática |
# MAGIC |----------|-------------------|
# MAGIC | **Prompt** | Instrução ou pergunta enviada ao modelo |
# MAGIC | **System Prompt** | Instrução de comportamento persistente (persona, regras, formato) |
# MAGIC | **Temperatura** | 0 = determinístico/preciso · 1 = criativo/variado |
# MAGIC | **Few-shot** | Incluir exemplos de entrada/saída no prompt para guiar o modelo |
# MAGIC | **Hallucination** | Quando o modelo gera informações falsas com confiança |
# MAGIC | **Token** | Unidade de texto (≈ 0.75 palavras em inglês, ~1 palavra em pt) |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC **Próximo bloco:** [02_ai_functions_nivel1] — Aplicando GenAI diretamente nos dados com SQL

# COMMAND ----------

# MAGIC %md
# MAGIC ## (Opcional) Chamando o Playground via API Python
# MAGIC
# MAGIC Você também pode chamar modelos programaticamente usando o SDK da Databricks:

# COMMAND ----------

# DBTITLE 1,Chamada programática ao Foundation Model (opcional)
from databricks.sdk import WorkspaceClient
import json

w = WorkspaceClient()

# Chamada simples ao modelo via SDK
response = w.serving_endpoints.query(
    name="databricks-meta-llama-3-3-70b-instruct",
    messages=[
        {"role": "system", "content": "Você é um especialista em dados. Responda de forma concisa em português."},
        {"role": "user",   "content": "O que é um Data Lakehouse? Explique em 2 frases."}
    ],
    temperature=0.1,
    max_tokens=256
)

print("=== Resposta do Modelo ===")
print(response.choices[0].message.content)
print(f"\n📊 Tokens usados: {response.usage.total_tokens}")