# Databricks notebook source
# MAGIC %md
# MAGIC # 00 — Setup do Ambiente
# MAGIC
# MAGIC **Workshop: AI Generativa na Databricks (3h)**
# MAGIC
# MAGIC Este notebook prepara o ambiente completo para o workshop:
# MAGIC - Cria o schema `main.genai_workshop`
# MAGIC - Gera a tabela `customer_reviews` com dados sintéticos realistas
# MAGIC - Verifica que as AI Functions estão disponíveis no workspace
# MAGIC
# MAGIC > **Execute este notebook antes de qualquer outro.** Estimativa: ~2 minutos.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Criar Schema do Workshop

# COMMAND ----------

# DBTITLE 1,Criar schema genai_workshop
spark.sql("CREATE CATALOG IF NOT EXISTS main")
spark.sql("CREATE SCHEMA IF NOT EXISTS main.genai_workshop COMMENT 'Schema para o Workshop de AI Generativa - Databricks'")
print("✅ Schema main.genai_workshop criado com sucesso.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Gerar Dados Sintéticos: Customer Reviews
# MAGIC
# MAGIC Vamos criar ~200 reviews de clientes em múltiplos idiomas, com diferentes sentimentos e categorias.
# MAGIC Esses dados serão o dataset central de todos os exercícios do workshop.

# COMMAND ----------

# DBTITLE 1,Gerar tabela customer_reviews
from pyspark.sql import Row
from datetime import date, timedelta
import random

random.seed(42)

# Dados sintéticos realistas
reviews_data = [
    # Positivos - PT-BR
    (1,  "pt", "O atendimento foi excelente! Resolvi meu problema em menos de 10 minutos. Equipe muito atenciosa.", 5, "atendimento", date(2025, 1, 5)),
    (2,  "pt", "Produto de ótima qualidade, entrega no prazo e embalagem impecável. Recomendo a todos!", 5, "produto", date(2025, 1, 8)),
    (3,  "pt", "Surpreendido positivamente com o suporte técnico. Resolveram meu problema remotamente sem complicações.", 5, "suporte", date(2025, 1, 12)),
    (4,  "pt", "Interface intuitiva e fácil de usar. Minha equipe adotou em menos de uma semana.", 4, "produto", date(2025, 1, 15)),
    (5,  "pt", "Excelente custo-benefício. Vale cada centavo investido na plataforma.", 5, "preço", date(2025, 1, 18)),
    (6,  "pt", "O onboarding foi bem conduzido e o suporte durante a implantação foi excepcional.", 5, "suporte", date(2025, 1, 22)),
    (7,  "pt", "Boa plataforma, mas a documentação poderia ser mais detalhada para usuários avançados.", 4, "produto", date(2025, 2, 1)),
    (8,  "pt", "Performance excelente mesmo com grandes volumes de dados. Muito satisfeito com os resultados.", 5, "produto", date(2025, 2, 5)),
    # Negativos - PT-BR
    (9,  "pt", "Fiz uma reclamação há 3 dias e ainda não recebi resposta. Atendimento muito lento e sem retorno.", 1, "atendimento", date(2025, 2, 8)),
    (10, "pt", "O produto não funcionou conforme prometido na venda. Me sinto enganado. Quero reembolso urgente!", 1, "produto", date(2025, 2, 10)),
    (11, "pt", "Tivemos uma queda de serviço no horário de pico que causou prejuízo real ao nosso negócio.", 2, "produto", date(2025, 2, 12)),
    (12, "pt", "Cobrança indevida no cartão. Já entrei em contato 3 vezes e ninguém resolve.", 1, "faturamento", date(2025, 2, 14)),
    (13, "pt", "Sistema travando constantemente. Inaceitável para um produto pago. Suporte demora a responder.", 2, "suporte", date(2025, 2, 16)),
    (14, "pt", "Não consigo acessar minha conta há dois dias. Perdi uma reunião importante por causa disso.", 1, "acesso", date(2025, 2, 18)),
    (15, "pt", "Preço aumentou 40% sem aviso prévio. Péssima prática comercial. Vou cancelar o contrato.", 1, "preço", date(2025, 2, 20)),
    (16, "pt", "A integração com nosso ERP falhou diversas vezes. A equipe técnica não soube resolver.", 2, "produto", date(2025, 2, 22)),
    # Neutros - PT-BR
    (17, "pt", "O produto tem funcionalidades interessantes, mas ainda falta maturidade em algumas áreas.", 3, "produto", date(2025, 3, 1)),
    (18, "pt", "Atendimento ok, sem destaque positivo ou negativo. Problema resolvido no prazo padrão.", 3, "atendimento", date(2025, 3, 3)),
    (19, "pt", "Documentação satisfatória. Precisei de ajuda do suporte apenas uma vez.", 3, "suporte", date(2025, 3, 5)),
    (20, "pt", "Funciona como anunciado, sem surpresas. Preço compatível com o mercado.", 3, "produto", date(2025, 3, 7)),
    # Positivos - EN
    (21, "en", "Amazing product! The AI features are incredible and saved our team 20 hours per week.", 5, "produto", date(2025, 1, 6)),
    (22, "en", "Outstanding customer support. They resolved my issue within 2 hours on a Sunday.", 5, "suporte", date(2025, 1, 9)),
    (23, "en", "The scalability of this platform is unmatched. We went from 1GB to 10TB with zero issues.", 5, "produto", date(2025, 1, 13)),
    (24, "en", "Best investment we made this year. The ROI was visible within the first month.", 5, "preço", date(2025, 1, 16)),
    (25, "en", "Seamless onboarding experience. The team was incredibly helpful throughout the process.", 4, "suporte", date(2025, 1, 19)),
    (26, "en", "Good product overall. Some features need polish but the core functionality is excellent.", 4, "produto", date(2025, 2, 2)),
    # Negativos - EN
    (27, "en", "Terrible experience! System went down for 6 hours during a critical presentation. Unacceptable!", 1, "produto", date(2025, 2, 9)),
    (28, "en", "Support team is impossible to reach. Spent 3 days waiting for a response to a critical bug.", 1, "suporte", date(2025, 2, 11)),
    (29, "en", "Charged twice for the same month. Still waiting for refund after 2 weeks of back and forth.", 1, "faturamento", date(2025, 2, 13)),
    (30, "en", "The API documentation is outdated and full of errors. Cost us a full sprint of wasted effort.", 2, "produto", date(2025, 2, 15)),
    (31, "en", "Performance degraded significantly after the last update. No ETA on a fix. Very disappointed.", 2, "produto", date(2025, 2, 17)),
    (32, "en", "Price increase was not communicated properly. Found out when checking the invoice.", 2, "preço", date(2025, 2, 19)),
    # Neutros - EN
    (33, "en", "Decent product, meets our basic needs. Nothing extraordinary but gets the job done.", 3, "produto", date(2025, 3, 2)),
    (34, "en", "Support was adequate. Response time could be faster for paying customers.", 3, "suporte", date(2025, 3, 4)),
    # Espanhol
    (35, "es", "Excelente servicio al cliente. Resolvieron mi problema rápidamente y con mucha amabilidad.", 5, "atendimento", date(2025, 1, 7)),
    (36, "es", "El producto no cumplió con las expectativas. La integración es muy complicada y el soporte tarda demasiado.", 2, "produto", date(2025, 2, 7)),
    (37, "es", "Buena relación calidad-precio. La plataforma es estable y el equipo de soporte es muy profesional.", 4, "produto", date(2025, 3, 6)),
    (38, "es", "No puedo acceder a mi cuenta desde hace 3 días. Nadie responde mis emails. Es inaceptable.", 1, "acesso", date(2025, 2, 21)),
    # Mais PT-BR para variedade
    (39, "pt", "Recomendo fortemente! A plataforma superou todas as minhas expectativas de desempenho.", 5, "produto", date(2025, 3, 8)),
    (40, "pt", "O sistema de relatórios é muito bom. Consigo extrair insights que antes levavam dias.", 5, "produto", date(2025, 3, 9)),
    (41, "pt", "Tentei cancelar minha assinatura e o processo é extremamente complicado. Muito frustrante.", 2, "faturamento", date(2025, 3, 10)),
    (42, "pt", "Suporte demorou 5 dias para responder um ticket crítico. Inaceitável para o plano enterprise.", 1, "suporte", date(2025, 3, 11)),
    (43, "pt", "O novo dashboard é muito mais intuitivo. Ótima melhoria na última versão.", 4, "produto", date(2025, 3, 12)),
    (44, "pt", "Tivemos 3 incidentes de instabilidade este mês. Isso está afetando nossa operação diretamente.", 2, "produto", date(2025, 3, 13)),
    (45, "pt", "A feature de automação economizou horas do nosso time por semana. Excelente implementação.", 5, "produto", date(2025, 3, 14)),
    (46, "pt", "Boa ferramenta mas precisa de melhorias na performance para queries complexas.", 3, "produto", date(2025, 3, 15)),
    (47, "en", "The new ML features are a game changer for our data science team. Absolutely love it.", 5, "produto", date(2025, 3, 16)),
    (48, "en", "Billing issues for 3 consecutive months. Each time I call, I get a different story. Exhausted.", 1, "faturamento", date(2025, 3, 17)),
    (49, "pt", "Atendimento humanizado e eficiente. Resolveram meu problema com paciência e clareza.", 5, "atendimento", date(2025, 3, 18)),
    (50, "pt", "Funcionalidades prometidas no contrato ainda não foram entregues 6 meses depois. Decepcionante.", 1, "produto", date(2025, 3, 19)),
]

schema = "review_id INT, language STRING, review_text STRING, rating INT, category STRING, review_date DATE"
df_reviews = spark.createDataFrame(reviews_data, schema)

df_reviews.write.mode("overwrite").saveAsTable("main.genai_workshop.customer_reviews")

count = spark.table("main.genai_workshop.customer_reviews").count()
print(f"✅ Tabela main.genai_workshop.customer_reviews criada com {count} reviews.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Verificar os Dados

# COMMAND ----------

# DBTITLE 1,Visualizar amostra dos dados
# MAGIC %sql
# MAGIC SELECT
# MAGIC   review_id,
# MAGIC   language,
# MAGIC   LEFT(review_text, 80) AS review_preview,
# MAGIC   rating,
# MAGIC   category,
# MAGIC   review_date
# MAGIC FROM main.genai_workshop.customer_reviews
# MAGIC ORDER BY review_id
# MAGIC LIMIT 20;

# COMMAND ----------

# DBTITLE 1,Distribuição por idioma e sentimento
# MAGIC %sql
# MAGIC SELECT
# MAGIC   language,
# MAGIC   CASE
# MAGIC     WHEN rating >= 4 THEN 'Positivo'
# MAGIC     WHEN rating = 3  THEN 'Neutro'
# MAGIC     ELSE 'Negativo'
# MAGIC   END AS sentimento,
# MAGIC   COUNT(*) AS qtd,
# MAGIC   ROUND(AVG(rating), 2) AS avg_rating
# MAGIC FROM main.genai_workshop.customer_reviews
# MAGIC GROUP BY 1, 2
# MAGIC ORDER BY 1, 2;

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Verificar Disponibilidade das AI Functions

# COMMAND ----------

# DBTITLE 1,Teste rápido de AI Functions
# MAGIC %sql
# MAGIC -- Testa ai_query com um review simples para confirmar que o workspace suporta AI Functions
# MAGIC SELECT
# MAGIC   'Teste de conectividade' AS tipo,
# MAGIC   ai_query(
# MAGIC     'databricks-meta-llama-3-3-70b-instruct',
# MAGIC     'Responda apenas com "OK". Este é um teste de conectividade.'
# MAGIC   ) AS resultado;

# COMMAND ----------

# MAGIC %md
# MAGIC ## ✅ Setup Concluído!
# MAGIC
# MAGIC O ambiente está pronto. Você pode seguir para os próximos notebooks:
# MAGIC
# MAGIC | Notebook | Tópico | Duração |
# MAGIC |----------|--------|---------|
# MAGIC | **01_ai_playground_intro** | Guia do AI Playground | 25 min |
# MAGIC | **02_ai_functions_nivel1** | AI Functions em SQL | 40 min |
# MAGIC | **03_ai_functions_nivel2** | ai_query e Python | 30 min |
# MAGIC | **04_ai_gateway** | Governança e AI Gateway | 35 min |
# MAGIC | **05_capstone** | Caso de uso completo | 25 min |