# Databricks notebook source
# MAGIC %md
# MAGIC # 08 · Ouro: retenção, sobrevivência e risco de abandono
# MAGIC
# MAGIC Perguntas de negócio:
# MAGIC
# MAGIC 1. **Quanto da base continua usando o app semana a semana?** (matriz de coortes)
# MAGIC 2. **Quando o aluno abandona, e quem abandona menos?** (curva de sobrevivência de Kaplan-Meier por segmento)
# MAGIC 3. **Dá para saber, no fim de uma semana, quem vai sumir nas próximas duas?** (modelo de risco de
# MAGIC    abandono com validação fora do tempo)
# MAGIC
# MAGIC | tabela | grão | conteúdo |
# MAGIC | --- | --- | --- |
# MAGIC | `retencao_aluno` | aluno | primeiro e último dia ativo, se abandonou, tempo de vida, segmentos |
# MAGIC | `retencao_coorte_mes` | coorte (mês do 1º registro) × semana de vida | % da coorte ativa naquela semana |
# MAGIC | `retencao_sobrevivencia` | segmento × dia de vida | curva de Kaplan-Meier: em risco, abandonos, sobrevivência |
# MAGIC | `retencao_segmento_resumo` | segmento | alunos, abandonos, sobrevivência em 30/60/90 dias, mediana |
# MAGIC | `churn_base_modelo` | aluno × semana | features no fim da semana + rótulo (sumiu nas 2 semanas seguintes) |
# MAGIC | `churn_modelo_metricas` | métrica × conjunto | AUC, Brier, precisão e lift no top 20%, comparados com a regra simples |
# MAGIC | `churn_modelo_coeficientes` | feature | coeficiente padronizado e razão de chances |
# MAGIC | `churn_decis` | decil de risco (teste) | taxa real de abandono por decil |
# MAGIC | `churn_risco_atual` | aluno | probabilidade de abandono hoje, faixa e principal motivo |
# MAGIC
# MAGIC E o arquivo `modelo/modelo_risco.sql` no volume: o modelo pronto para colar no Supabase e rodar no app.
# MAGIC
# MAGIC Definições (escolhas registradas):
# MAGIC
# MAGIC * **Base:** alunos ativados, isto é, que registraram pelo menos uma vez (refeição, treino, água...).
# MAGIC   Quem parou no cadastro já aparece no funil do notebook 06.
# MAGIC * **Dia ativo:** dia com registro ou com o app aberto.
# MAGIC * **Abandono:** `JANELA_ABANDONO` dias (padrão 14) sem nenhum dia ativo. O aluno abandonou no seu
# MAGIC   último dia ativo; quem ainda não completou a janela até a data de referência é *censurado*
# MAGIC   (ainda não dá para saber), e é por isso que a sobrevivência usa Kaplan-Meier e não uma média simples.
# MAGIC * **Modelo:** regressão logística (interpretável) treinada nas semanas mais antigas e avaliada nas mais
# MAGIC   recentes, como seria em produção. Linha de base para comparar: "quantos dias sem abrir no fim da semana".
# MAGIC   As features são só o que o app sabe até o fim da semana, sem olhar o futuro.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

import json

import numpy as np
import pandas as pd
from pyspark.sql import Window

JANELA_ABANDONO = 14          # dias sem uso para contar como abandono
HORIZONTE_DIAS = 400          # corta a curva de sobrevivência
FRACAO_TREINO = 0.7           # primeiras 70% das semanas rotuladas vão para o treino
TOP_RISCO = 0.2               # "em risco" = 20% com maior probabilidade
MIN_LINHAS_MODELO = 200       # abaixo disso o modelo não roda (ex.: teste com poucos alunos)
ORIGEM_MODELO = "sintetico"   # troque para "supabase" quando treinar com dados reais (fonte_supabase)

dia_ = spark.table(f"{SCHEMA_OURO}.fato_aluno_dia")
dim_aluno = spark.table(f"{SCHEMA_OURO}.dim_aluno").filter(F.col("primeiro_dia").isNotNull())
dim_data = spark.table(f"{SCHEMA_OURO}.dim_data")
kpi = spark.table(f"{SCHEMA_OURO}.kpi_aluno_semana")
ev = spark.table(f"{SCHEMA_PRATA}.eventos")

data_ref = DATA_REFERENCIA or str(dim_data.agg(F.max("data")).first()[0])
DATA_REF = F.to_date(F.lit(data_ref))
print("Data de referência:", data_ref)

# COMMAND ----------

# MAGIC %md ## 1. Uma linha por aluno: tempo de vida, abandono e segmentos

# COMMAND ----------

ativos = (dia_.filter(F.col("registrou") | (F.col("aberturas") > 0))
          .select("aluno_hash", "dia").distinct())
# Ativado = registrou algo de verdade (eventos de cadastro e de tela não contam).
uso_real = ((F.col("refeicoes_ok") + F.col("refeicoes_troca") + F.col("refeicoes_puladas") + F.col("treino_feito")
             + F.col("cardio_minutos") > 0) | (F.coalesce("agua_copos", F.lit(0)) > 0) | F.col("peso_kg").isNotNull())
ativados = dia_.filter(uso_real).groupBy("aluno_hash").agg(F.min("dia").alias("primeiro_registro"))

# Plataforma mais usada pelo aluno (Android tem notificação, web não).
plataforma = (ev.filter(F.col("plataforma").isNotNull())
    .groupBy("aluno_hash", "plataforma").count()
    .withColumn("_n", F.row_number().over(Window.partitionBy("aluno_hash").orderBy(F.col("count").desc(), "plataforma")))
    .filter("_n = 1").select("aluno_hash", "plataforma"))

# Primeira semana de vida: quantos dias ativos nos 7 primeiros dias.
semana1 = (ativos.join(dim_aluno.select("aluno_hash", "primeiro_dia"), "aluno_hash")
    .filter(F.datediff("dia", "primeiro_dia") < 7)
    .groupBy("aluno_hash").agg(F.countDistinct("dia").alias("dias_ativos_semana1")))

vida = ativos.groupBy("aluno_hash").agg(F.max("dia").alias("ultimo_dia_ativo"), F.countDistinct("dia").alias("dias_ativos"))

retencao_aluno = (dim_aluno.select("aluno_hash", "primeiro_dia", "personal_hash", "nutri_hash", "_origem")
    .join(ativados, "aluno_hash")
    .join(vida, "aluno_hash")
    .join(semana1, "aluno_hash", "left")
    .join(plataforma, "aluno_hash", "left")
    .withColumn("coorte_mes", F.date_trunc("month", "primeiro_dia").cast("date"))
    .withColumn("dias_sem_uso", F.datediff(DATA_REF, "ultimo_dia_ativo"))
    .withColumn("abandonou", F.col("dias_sem_uso") >= JANELA_ABANDONO)
    # Tempo de vida em dias: até o último dia ativo (abandonou) ou até hoje (censurado).
    .withColumn("tempo_dias", F.when(F.col("abandonou"), F.datediff("ultimo_dia_ativo", "primeiro_dia") + 1)
                               .otherwise(F.datediff(DATA_REF, "primeiro_dia") + 1))
    .withColumn("tem_personal", F.col("personal_hash").isNotNull())
    .withColumn("tem_nutri", F.col("nutri_hash").isNotNull())
    .withColumn("seg_acompanhamento", F.when(F.col("tem_personal") | F.col("tem_nutri"), "com profissional")
                                       .otherwise("sem profissional"))
    .withColumn("seg_semana1", F.when(F.col("dias_ativos_semana1") >= 5, "5 a 7 dias")
                                .when(F.col("dias_ativos_semana1") >= 3, "3 ou 4 dias")
                                .otherwise("1 ou 2 dias"))
    .withColumn("seg_plataforma", F.coalesce("plataforma", F.lit("desconhecida")))
    .select("aluno_hash", "_origem", "primeiro_dia", "coorte_mes", "ultimo_dia_ativo", "dias_ativos",
            "dias_ativos_semana1", "dias_sem_uso", "abandonou", "tempo_dias", "tem_personal", "tem_nutri",
            "seg_acompanhamento", "seg_semana1", "seg_plataforma"))
salvar(retencao_aluno, SCHEMA_OURO, "retencao_aluno", f"Alunos ativados: tempo de vida e abandono ({JANELA_ABANDONO} dias sem uso).")
ra = spark.table(f"{SCHEMA_OURO}.retencao_aluno")

# COMMAND ----------

# MAGIC %md ## 2. Matriz de coortes: % da coorte ativa em cada semana de vida

# COMMAND ----------

# Semana 1 = semana do primeiro dia ativo. Só entram semanas já encerradas (semana_fim <= data de referência).
coorte_mes = (kpi.join(ra.select("aluno_hash", "coorte_mes"), "aluno_hash")
    .filter(F.col("semana_fim") <= DATA_REF)
    .groupBy("_origem", "coorte_mes", "semana_num").agg(
        F.count("*").alias("alunos_elegiveis"),
        F.sum(F.col("semana_ativa").cast("int")).alias("alunos_ativos"))
    .withColumn("pct_ativos", F.round(F.try_divide(F.col("alunos_ativos"), F.col("alunos_elegiveis")), 4)))
tam = ra.groupBy("_origem", "coorte_mes").agg(F.count("*").alias("alunos_coorte"))
salvar(coorte_mes.join(tam, ["_origem", "coorte_mes"]).orderBy("coorte_mes", "semana_num"),
       SCHEMA_OURO, "retencao_coorte_mes", "Retenção semanal por coorte mensal (% com alguma semana ativa).")

# COMMAND ----------

# MAGIC %md ## 3. Curva de sobrevivência (Kaplan-Meier) por segmento
# MAGIC
# MAGIC S(t) = Π (1 − abandonos no dia u / alunos em risco no dia u), para u ≤ t. Quem ainda não completou
# MAGIC a janela de abandono sai do denominador no seu último dia observado, sem contar como abandono.

# COMMAND ----------

SEGMENTOS = {"geral": F.lit("todos"), "acompanhamento": F.col("seg_acompanhamento"),
             "primeira_semana": F.col("seg_semana1"), "plataforma": F.col("seg_plataforma")}

longo = None
for nome, expr in SEGMENTOS.items():
    parte = ra.select("_origem", F.lit(nome).alias("segmento"), expr.alias("grupo"),
                      F.least("tempo_dias", F.lit(HORIZONTE_DIAS)).alias("t"),
                      (F.col("abandonou") & (F.col("tempo_dias") <= HORIZONTE_DIAS)).cast("int").alias("evento"))
    longo = parte if longo is None else longo.unionByName(parte)

chave = ["_origem", "segmento", "grupo"]
por_dia = longo.groupBy(*chave, "t").agg(F.sum("evento").alias("abandonos"), F.count("*").alias("saidas"))
w_acum = Window.partitionBy(*chave).orderBy("t").rowsBetween(Window.unboundedPreceding, Window.currentRow)
w_tot = Window.partitionBy(*chave)
km = (por_dia
    .withColumn("em_risco", F.sum("saidas").over(w_tot) - F.sum("saidas").over(w_acum) + F.col("saidas"))
    .withColumn("_fator", F.greatest(F.lit(1e-12), 1 - F.col("abandonos") / F.col("em_risco")))
    .withColumn("sobrevivencia", F.round(F.exp(F.sum(F.log("_fator")).over(w_acum)), 4))
    .withColumn("sobrevivencia", F.when(F.col("sobrevivencia") < 1e-6, F.lit(0.0)).otherwise(F.col("sobrevivencia")))
    .select(*chave, F.col("t").alias("dia_de_vida"), "em_risco", "abandonos", "sobrevivencia"))
salvar(km.orderBy(*chave, "dia_de_vida"), SCHEMA_OURO, "retencao_sobrevivencia",
       "Curva de Kaplan-Meier por segmento: em risco, abandonos e sobrevivência por dia de vida.")
km = spark.table(f"{SCHEMA_OURO}.retencao_sobrevivencia")


def s_em(dias):
    """Sobrevivência no dia N = último valor da curva com dia_de_vida <= N (nula se ninguém chegou lá)."""
    alcance = km.groupBy(*chave).agg(F.max("dia_de_vida").alias("_max"))
    ate = (km.filter(F.col("dia_de_vida") <= dias)
        .withColumn("_n", F.row_number().over(Window.partitionBy(*chave).orderBy(F.col("dia_de_vida").desc())))
        .filter("_n = 1").select(*chave, F.col("sobrevivencia").alias(f"sobrevivencia_d{dias}")))
    return (alcance.join(ate, chave, "left")
        .withColumn(f"sobrevivencia_d{dias}", F.when(F.col("_max") >= dias, F.coalesce(f"sobrevivencia_d{dias}", F.lit(1.0))))
        .drop("_max"))


mediana = (km.filter("sobrevivencia <= 0.5").groupBy(*chave).agg(F.min("dia_de_vida").alias("mediana_dias")))
resumo = (longo.groupBy(*chave).agg(F.count("*").alias("alunos"), F.sum("evento").alias("abandonos"))
    .withColumn("pct_abandonou", F.round(F.try_divide(F.col("abandonos"), F.col("alunos")), 4))
    .join(s_em(30), chave, "left").join(s_em(60), chave, "left").join(s_em(90), chave, "left")
    .join(mediana, chave, "left"))
salvar(resumo.orderBy(*chave), SCHEMA_OURO, "retencao_segmento_resumo",
       "Sobrevivência em 30/60/90 dias e mediana de vida por segmento.")
display(spark.table(f"{SCHEMA_OURO}.retencao_segmento_resumo"))

# COMMAND ----------

# MAGIC %md ## 4. Base do modelo: uma linha por aluno e semana ativa, com o que aconteceu depois
# MAGIC
# MAGIC Rótulo `abandonou_2sem` = nenhum dia ativo nos 14 dias depois do fim da semana. Só entram semanas
# MAGIC encerradas há pelo menos 14 dias (senão o rótulo ainda não existe).

# COMMAND ----------

dias_ativos = ativos.select("aluno_hash", F.col("dia").alias("dia_ativo"))
w_aluno = Window.partitionBy("aluno_hash").orderBy("semana_inicio")

ultimo_na_semana = (ativos.withColumn("semana_inicio", F.date_trunc("week", "dia").cast("date"))
    .groupBy("aluno_hash", "semana_inicio").agg(
        F.max("dia").alias("ultimo_dia_semana"),
        F.sum(F.when(F.dayofweek("dia").isin(1, 7), 1).otherwise(0)).alias("dias_fds")))
# Último dia com registro (o app só guarda dias com registro, então é esta a conta que ele consegue repetir).
ultimo_registro = (dia_.filter("registrou").withColumn("semana_inicio", F.date_trunc("week", "dia").cast("date"))
    .groupBy("aluno_hash", "semana_inicio").agg(F.max("dia").alias("ultimo_registro_semana")))

futuro = (kpi.select("aluno_hash", "semana_inicio", "semana_fim")
    .join(dias_ativos, "aluno_hash")
    .filter((F.col("dia_ativo") > F.col("semana_fim")) & (F.col("dia_ativo") <= F.date_add("semana_fim", JANELA_ABANDONO)))
    .groupBy("aluno_hash", "semana_inicio").agg(F.count("*").alias("dias_ativos_depois")))

# Tendência: compara com a semana de calendário anterior (antes de filtrar só as semanas ativas).
kpi_t = kpi.withColumn("dias_registrados_ant", F.lag("dias_registrados").over(w_aluno))
base = (kpi_t.filter("semana_completa and semana_ativa")
    .join(ra.select("aluno_hash", "tem_personal", "tem_nutri", "seg_plataforma"), "aluno_hash")
    .join(ultimo_na_semana, ["aluno_hash", "semana_inicio"], "left")
    .join(ultimo_registro, ["aluno_hash", "semana_inicio"], "left")
    .join(futuro, ["aluno_hash", "semana_inicio"], "left")
    .withColumn("dias_desde_ultimo_uso", F.datediff("semana_fim", "ultimo_dia_semana"))
    .withColumn("dias_sem_registro", F.datediff("semana_fim", "ultimo_registro_semana"))
    .withColumn("tendencia_dias", F.col("dias_registrados") - F.coalesce("dias_registrados_ant", "dias_registrados"))
    .withColumn("rotulo_disponivel", F.date_add("semana_fim", JANELA_ABANDONO) <= DATA_REF)
    .withColumn("abandonou_2sem", F.coalesce("dias_ativos_depois", F.lit(0)) == 0)
    .select("aluno_hash", "_origem", "semana_inicio", "semana_fim", "rotulo_disponivel", "abandonou_2sem",
            F.col("semana_num").cast("double").alias("semanas_de_vida"),
            F.col("dias_registrados").cast("double").alias("dias_registrados"),
            F.col("tendencia_dias").cast("double").alias("tendencia_dias"),
            F.col("dias_desde_ultimo_uso").cast("double").alias("dias_desde_ultimo_uso"),
            F.col("dias_sem_registro").cast("double").alias("dias_sem_registro"),
            F.col("sequencia_fim_semana").cast("double").alias("sequencia_fim_semana"),
            F.coalesce("adesao_dieta", F.lit(0.0)).cast("double").alias("adesao_dieta"),
            F.col("treinos_semana").cast("double").alias("treinos_semana"),
            F.col("cardio_minutos").cast("double").alias("cardio_minutos"),
            F.col("aberturas").cast("double").alias("aberturas"),
            F.coalesce("dias_fds", F.lit(0)).cast("double").alias("dias_ativos_fim_de_semana"),
            F.col("tem_personal").cast("double").alias("tem_personal"),
            F.col("tem_nutri").cast("double").alias("tem_nutri"),
            (F.col("seg_plataforma") == "web").cast("double").alias("usa_web")))
salvar(base, SCHEMA_OURO, "churn_base_modelo", "Features por aluno e semana ativa + rótulo de abandono nas 2 semanas seguintes.")

# COMMAND ----------

# MAGIC %md ## 5. Modelo de risco de abandono
# MAGIC
# MAGIC Regressão logística com padronização (scikit-learn, já vem no serverless). Separação **no tempo**:
# MAGIC treina nas semanas mais antigas e mede nas mais recentes. Métricas que importam para a operação:
# MAGIC se o time só consegue falar com 20% dos alunos por semana, quantos dos que vão sumir estão nesse grupo?
# MAGIC
# MAGIC **O modelo roda no app.** As features são só as que o app consegue calcular sozinho com o que guarda
# MAGIC (`registros_dia` no Supabase): nada de aberturas do app nem plataforma. No fim, o notebook gera o SQL
# MAGIC com a média, o desvio e o coeficiente de cada feature; colado no Supabase, a função `risco_alunos()`
# MAGIC faz a mesma conta (padroniza, soma, aplica a logística) para os alunos de cada personal ou nutri.

# COMMAND ----------

# Mesmos nomes e definições da função risco_alunos() do app (janela de 7 dias que termina ontem).
FEATURES = ["semanas_de_vida", "dias_registrados", "tendencia_dias", "dias_sem_registro",
            "sequencia_fim_semana", "adesao_dieta", "treinos_semana", "cardio_minutos", "tem_personal", "tem_nutri"]
NOMES = {
    "semanas_de_vida": "semanas desde o início", "dias_registrados": "dias com registro na semana",
    "tendencia_dias": "variação de dias com registro vs. semana anterior",
    "dias_sem_registro": "dias sem registrar no fim da semana", "sequencia_fim_semana": "sequência de dias",
    "adesao_dieta": "adesão à dieta", "treinos_semana": "treinos na semana", "cardio_minutos": "minutos de cardio",
    "aberturas": "vezes que abriu o app", "dias_ativos_fim_de_semana": "dias ativos no fim de semana",
    "tem_personal": "tem personal", "tem_nutri": "tem nutricionista", "usa_web": "usa a versão web",
}

# Como cada feature aparece como motivo quando aumenta o risco (só as de leitura direta).
MOTIVOS = {"dias_sem_registro": "dias sem registrar", "sequencia_fim_semana": "sequência curta",
           "adesao_dieta": "adesão à dieta baixa", "treinos_semana": "poucos treinos", "tendencia_dias": "uso caindo",
           "tem_personal": "sem personal", "tem_nutri": "sem nutricionista", "semanas_de_vida": "aluno novo"}

pdf = (spark.table(f"{SCHEMA_OURO}.churn_base_modelo").filter("rotulo_disponivel")
       .select("aluno_hash", "_origem", "semana_inicio", "abandonou_2sem", *FEATURES).toPandas())
pdf["semana_inicio"] = pd.to_datetime(pdf["semana_inicio"])
pdf[FEATURES] = pdf[FEATURES].astype(float).fillna(0.0)
pdf["abandonou_2sem"] = pdf["abandonou_2sem"].astype(int)

semanas_ord = sorted(pdf["semana_inicio"].unique())
corte = semanas_ord[int(len(semanas_ord) * FRACAO_TREINO)] if semanas_ord else None
treino = pdf[pdf["semana_inicio"] < corte] if corte is not None else pdf.iloc[0:0]
teste = pdf[pdf["semana_inicio"] >= corte] if corte is not None else pdf.iloc[0:0]

MODELO_OK = (len(treino) >= MIN_LINHAS_MODELO and len(teste) >= MIN_LINHAS_MODELO // 4
             and treino["abandonou_2sem"].nunique() == 2 and teste["abandonou_2sem"].nunique() == 2)
print(f"linhas com rótulo: {len(pdf)} · treino {len(treino)} · teste {len(teste)} · corte {corte} · modelo roda: {MODELO_OK}")

# COMMAND ----------

ESQ_METRICAS = "modelo string, conjunto string, metrica string, valor double"
ESQ_COEF = "feature string, descricao string, coeficiente double, razao_chances double"
ESQ_DECIS = "decil int, linhas long, abandonos long, taxa_abandono double, prob_media double"
ESQ_RISCO = ("aluno_hash string, _origem string, semana_inicio date, prob_desistencia double, em_risco boolean, "
             "faixa string, principal_motivo string")


def precisao_recall_top(y, score, frac):
    n = max(1, int(round(len(y) * frac)))
    ordem = np.argsort(-score, kind="stable")[:n]
    acertos = y[ordem].sum()
    return acertos / n, acertos / max(1, y.sum())


if MODELO_OK:
    from sklearn.linear_model import LogisticRegression
    from sklearn.metrics import brier_score_loss, roc_auc_score
    from sklearn.pipeline import make_pipeline
    from sklearn.preprocessing import StandardScaler

    modelo = make_pipeline(StandardScaler(), LogisticRegression(max_iter=2000))
    modelo.fit(treino[FEATURES], treino["abandonou_2sem"])

    y = teste["abandonou_2sem"].to_numpy()
    p = modelo.predict_proba(teste[FEATURES])[:, 1]
    base_regra = teste["dias_sem_registro"].to_numpy() - teste["dias_registrados"].to_numpy() / 10
    taxa_base = y.mean()

    linhas = [("logistica", "teste", "auc", roc_auc_score(y, p)),
              ("logistica", "teste", "brier", brier_score_loss(y, p)),
              ("regra_dias_sem_registro", "teste", "auc", roc_auc_score(y, base_regra)),
              ("todos", "teste", "taxa_abandono", taxa_base),
              ("todos", "teste", "linhas", float(len(y))),
              ("todos", "treino", "linhas", float(len(treino))),
              ("todos", "treino", "taxa_abandono", treino["abandonou_2sem"].mean())]
    for nome_m, s in (("logistica", p), ("regra_dias_sem_registro", base_regra)):
        prec, rec = precisao_recall_top(y, s, TOP_RISCO)
        linhas += [(nome_m, "teste", "precisao_top20", prec), (nome_m, "teste", "recall_top20", rec),
                   (nome_m, "teste", "lift_top20", prec / taxa_base)]
    metricas = spark.createDataFrame([(a, b, c, float(d)) for a, b, c, d in linhas], ESQ_METRICAS)

    coefs = modelo[-1].coef_[0]
    coef_df = spark.createDataFrame(
        [(f, NOMES[f], float(c), float(np.exp(c))) for f, c in zip(FEATURES, coefs)], ESQ_COEF)

    decil = pd.qcut(pd.Series(p).rank(method="first"), 10, labels=False)
    dec = (pd.DataFrame({"decil": 10 - decil, "y": y, "p": p}).groupby("decil")
           .agg(linhas=("y", "size"), abandonos=("y", "sum"), taxa_abandono=("y", "mean"), prob_media=("p", "mean"))
           .reset_index())
    decis = spark.createDataFrame([(int(r.decil), int(r.linhas), int(r.abandonos), float(r.taxa_abandono), float(r.prob_media))
                                   for r in dec.itertuples()], ESQ_DECIS)

    # Retreina com tudo que tem rótulo e pontua a semana encerrada mais recente de quem ainda não abandonou.
    modelo.fit(pdf[FEATURES], pdf["abandonou_2sem"])
    limiar = float(np.quantile(modelo.predict_proba(pdf[FEATURES])[:, 1], 1 - TOP_RISCO))
    atual = (spark.table(f"{SCHEMA_OURO}.churn_base_modelo")
        .join(ra.filter("not abandonou").select("aluno_hash"), "aluno_hash")
        .withColumn("_n", F.row_number().over(Window.partitionBy("aluno_hash").orderBy(F.col("semana_inicio").desc())))
        .filter("_n = 1").select("aluno_hash", "_origem", "semana_inicio", *FEATURES).toPandas())
    atual = atual.rename(columns={"_origem": "origem"})
    if len(atual):
        X = atual[FEATURES].astype(float).fillna(0.0)
        atual["prob_desistencia"] = modelo.predict_proba(X)[:, 1]
        contrib = modelo[0].transform(X) * modelo[-1].coef_[0]
        # Motivo = feature interpretável que mais empurra o risco para cima neste aluno.
        idx = [FEATURES.index(f) for f in MOTIVOS]
        sub = contrib[:, idx]
        atual["principal_motivo"] = [list(MOTIVOS.values())[j] if sub[i, j] > 0 else "sem sinal forte"
                                     for i, j in enumerate(sub.argmax(axis=1))]
        atual["em_risco"] = atual["prob_desistencia"] >= limiar
        atual["faixa"] = np.where(atual["em_risco"], "alto",
                                  np.where(atual["prob_desistencia"] >= limiar / 2, "médio", "baixo"))
    # Exporta o modelo para o app: média, desvio e coeficiente de cada feature + intercepto e limiares.
    escala, lr = modelo[0], modelo[-1]
    exportado = [{"f": f, "media": round(float(m), 6), "desvio": round(float(d), 6), "coef": round(float(c), 6),
                  "motivo": MOTIVOS.get(f)} for f, m, d, c in zip(FEATURES, escala.mean_, escala.scale_, lr.coef_[0])]
    metricas_app = {k: round(float(v), 4) for (m, c, k, v) in linhas if m == "logistica"}
    versao = f"{ORIGEM_MODELO}-{data_ref}"
    sql_app = (
        "-- Modelo de risco de abandono gerado pelo notebook 08_retencao.py (lakehouse Foco Fit).\n"
        "-- Cole no SQL Editor do Supabase. Ele desliga o modelo anterior e liga este.\n"
        "update public.modelo_risco set ativo = false where ativo;\n"
        "insert into public.modelo_risco (versao, intercepto, features, limiar_alto, limiar_medio, metricas, ativo) values (\n"
        f"  '{versao}', {float(lr.intercept_[0]):.6f},\n"
        f"  '{json.dumps(exportado, ensure_ascii=False)}'::jsonb,\n"
        f"  {limiar:.6f}, {limiar / 2:.6f},\n"
        f"  '{json.dumps(metricas_app)}'::jsonb, true);\n")
    try:
        dbutils.fs.mkdirs(f"{VOLUME}/modelo")
        with open(f"{VOLUME}/modelo/modelo_risco.sql", "w", encoding="utf-8") as arq:
            arq.write(sql_app)
    except Exception as erro:
        print("Não salvei o SQL no volume:", erro)
    print(sql_app)

    risco = spark.createDataFrame(
        [(r.aluno_hash, r.origem, pd.Timestamp(r.semana_inicio).date(), float(r.prob_desistencia), bool(r.em_risco),
          r.faixa, r.principal_motivo) for r in atual.itertuples()] if len(atual) else [], ESQ_RISCO)

    # Rastreio no MLflow quando estiver no Databricks (localmente é ignorado).
    try:
        import mlflow
        if "dbutils" in globals() and hasattr(dbutils, "notebook"):
            with mlflow.start_run(run_name="foco_fit_churn_logistica"):
                mlflow.log_params({"janela_abandono": JANELA_ABANDONO, "fracao_treino": FRACAO_TREINO,
                                   "features": ",".join(FEATURES), "data_referencia": data_ref})
                mlflow.log_metrics({f"{m}_{k}": v for m, c, k, v in linhas if c == "teste"})
    except Exception as erro:  # MLflow é opcional
        print("MLflow não registrado:", erro)
else:
    print("AVISO: dados insuficientes para treinar o modelo; tabelas do modelo ficam vazias.")
    metricas = spark.createDataFrame([("logistica", "teste", "pulado", 1.0)], ESQ_METRICAS)
    coef_df = spark.createDataFrame([], ESQ_COEF)
    decis = spark.createDataFrame([], ESQ_DECIS)
    risco = spark.createDataFrame([], ESQ_RISCO)

salvar(metricas, SCHEMA_OURO, "churn_modelo_metricas", "Métricas do modelo de abandono no conjunto de teste (fora do tempo).")
salvar(coef_df, SCHEMA_OURO, "churn_modelo_coeficientes", "Coeficientes padronizados e razão de chances por feature.")
salvar(decis, SCHEMA_OURO, "churn_decis", "Taxa real de abandono por decil de risco previsto (teste).")
salvar(risco, SCHEMA_OURO, "churn_risco_atual", "Probabilidade de abandono de cada aluno ativo na última semana encerrada.")
display(spark.table(f"{SCHEMA_OURO}.churn_modelo_metricas"))

# COMMAND ----------

# MAGIC %md ## 6. Gráficos
# MAGIC
# MAGIC Gerados com matplotlib a partir das tabelas acima (dados sintéticos). Aparecem aqui e ficam salvos
# MAGIC em PNG no volume, na pasta `graficos/`, prontos para relatório ou post.

# COMMAND ----------

import matplotlib
import matplotlib.pyplot as plt

AZUL, LARANJA, VERDE_AGUA = "#257de0", "#f47230", "#00b894"
TEXTO, TEXTO2, GRADE = "#191919", "#666666", "#e6e6e6"
PASTA_GRAFICOS = f"{VOLUME}/graficos"
ORIGEM_GRAFICOS = "sintetico"

plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 15, "axes.edgecolor": GRADE,
                     "axes.labelcolor": TEXTO2, "xtick.color": TEXTO2, "ytick.color": TEXTO2,
                     "axes.spines.top": False, "axes.spines.right": False, "figure.facecolor": "white"})


def _cabecalho(fig, titulo, subtitulo):
    fig.text(0.06, 0.955, titulo, fontsize=30, fontweight="bold", color=TEXTO, va="top")
    fig.text(0.06, 0.895, subtitulo, fontsize=17, color=TEXTO2, va="top", linespacing=1.4)
    fig.text(0.06, 0.025, "Foco Fit · dados sintéticos · Databricks (PySpark + scikit-learn)",
             fontsize=12, color=TEXTO2)


def _salvar(fig, nome):
    try:
        dbutils.fs.mkdirs(PASTA_GRAFICOS)
        fig.savefig(f"{PASTA_GRAFICOS}/{nome}.png", dpi=100)
    except Exception as erro:
        print("Não salvei o PNG:", erro)
    plt.show()
    plt.close(fig)


# 6.1 Matriz de coortes
cm = (spark.table(f"{SCHEMA_OURO}.retencao_coorte_mes").filter(F.col("_origem") == ORIGEM_GRAFICOS)
      .filter("semana_num <= 12").toPandas())
if len(cm):
    mat = cm.pivot(index="coorte_mes", columns="semana_num", values="pct_ativos").sort_index()
    tam_c = cm.groupby("coorte_mes")["alunos_coorte"].first()
    meses = ["jan", "fev", "mar", "abr", "mai", "jun", "jul", "ago", "set", "out", "nov", "dez"]
    fig = plt.figure(figsize=(10.8, 13.5))
    ax = fig.add_axes([0.2, 0.12, 0.74, 0.66])
    ax.imshow(mat.to_numpy(dtype=float), cmap="Blues", vmin=0, vmax=1, aspect="auto")
    for i in range(mat.shape[0]):
        for j in range(mat.shape[1]):
            v = mat.iat[i, j]
            if pd.notna(v):
                ax.text(j, i, f"{v:.0%}", ha="center", va="center", fontsize=12,
                        color="white" if v > 0.55 else TEXTO)
    ax.set_xticks(range(mat.shape[1]), [str(int(c)) for c in mat.columns])
    ax.set_yticks(range(mat.shape[0]),
                  [f"{meses[pd.Timestamp(c).month - 1]}/{str(pd.Timestamp(c).year)[2:]}\n{tam_c[c]} alunos" for c in mat.index])
    ax.set_xlabel("semana de vida no app")
    ax.tick_params(length=0)
    for s in ax.spines.values():
        s.set_visible(False)
    _cabecalho(fig, "Quem continua usando o app?",
               "% de cada turma (mês de entrada) que usou o app\nem cada semana depois de começar")
    _salvar(fig, "1_coortes")

# 6.2 Sobrevivência: com e sem profissional, e quando os abandonos acontecem
sv = (spark.table(f"{SCHEMA_OURO}.retencao_sobrevivencia")
      .filter((F.col("_origem") == ORIGEM_GRAFICOS) & (F.col("segmento") == "acompanhamento")).toPandas())
ab = ra.filter((F.col("_origem") == ORIGEM_GRAFICOS) & F.col("abandonou")).agg(
    F.avg((F.col("tempo_dias") <= 30).cast("int")).alias("p30")).first()
if len(sv):
    fig = plt.figure(figsize=(10.8, 13.5))
    ax = fig.add_axes([0.13, 0.12, 0.58, 0.64])
    cores = {"com profissional": AZUL, "sem profissional": LARANJA}
    for grupo, cor in cores.items():
        g = sv[(sv["grupo"] == grupo) & (sv["dia_de_vida"] <= 120)].sort_values("dia_de_vida")
        if not len(g):
            continue
        x = np.concatenate([[0], g["dia_de_vida"].to_numpy(), [120]])
        yv = np.concatenate([[1.0], g["sobrevivencia"].to_numpy(), [g["sobrevivencia"].iloc[-1]]])
        ax.step(x, yv, where="post", color=cor, lw=3)
        ax.text(124, yv[-1], f"{grupo}\n{yv[-1]:.0%} seguem\nno dia {int(x[-1])}", color=TEXTO, fontsize=15, va="center")
    ax.axvspan(0, 30, color="#f2f2f2", zorder=0)
    if ab and ab.p30 is not None:
        ax.text(15, 0.06, f"1º mês:\n{ab.p30:.0%} dos\nabandonos", ha="center", fontsize=14, color=TEXTO)
    ax.set_ylim(0, 1.02)
    ax.set_xlim(0, 120)
    ax.set_xticks([0, 30, 60, 90, 120])
    ax.yaxis.set_major_formatter(matplotlib.ticker.PercentFormatter(1.0, decimals=0))
    ax.grid(axis="y", color=GRADE)
    ax.set_xlabel("dias desde o primeiro registro")
    ax.set_ylabel("% de alunos que seguem usando")
    _cabecalho(fig, "Quando e quem abandona",
               "Curva de sobrevivência (Kaplan-Meier), alunos com\npersonal ou nutricionista vs. sem acompanhamento")
    _salvar(fig, "2_sobrevivencia_acompanhamento")

# 6.3 Sequência de dias x risco de sumir nas 2 semanas seguintes
sq = (spark.table(f"{SCHEMA_OURO}.churn_base_modelo")
      .filter((F.col("_origem") == ORIGEM_GRAFICOS) & F.col("rotulo_disponivel"))
      .withColumn("faixa", F.when(F.col("sequencia_fim_semana") >= 7, "7 ou mais")
                            .when(F.col("sequencia_fim_semana") >= 3, "3 a 6")
                            .when(F.col("sequencia_fim_semana") >= 1, "1 ou 2").otherwise("0"))
      .groupBy("faixa").agg(F.count("*").alias("semanas"), F.avg(F.col("abandonou_2sem").cast("int")).alias("taxa"))
      .toPandas())
if len(sq):
    ordem = ["0", "1 ou 2", "3 a 6", "7 ou mais"]
    sq = sq.set_index("faixa").reindex([o for o in ordem if o in set(sq["faixa"])]).reset_index()
    fig = plt.figure(figsize=(10.8, 13.5))
    ax = fig.add_axes([0.13, 0.13, 0.81, 0.62])
    cores_s = [LARANJA if f == "0" else AZUL for f in sq["faixa"]]
    ax.bar(range(len(sq)), sq["taxa"], color=cores_s, width=0.62)
    for i, t in enumerate(sq["taxa"]):
        ax.text(i, t + 0.002, f"{t:.1%}".replace(".", ","), ha="center", fontsize=17, color=TEXTO, fontweight="bold")
    ax.set_xticks(range(len(sq)), [f"{f}\ndias seguidos" for f in sq["faixa"]])
    ax.set_ylim(0, max(max(sq["taxa"]), 0.01) * 1.15)
    ax.yaxis.set_major_formatter(matplotlib.ticker.PercentFormatter(1.0, decimals=0))
    ax.grid(axis="y", color=GRADE)
    ax.set_axisbelow(True)
    ax.tick_params(axis="x", length=0)
    ax.set_xlabel("sequência de dias com registro no fim da semana", labelpad=12)
    ax.set_ylabel("% que sumiu nas 2 semanas seguintes")
    _cabecalho(fig, "A sequência segura o aluno",
               "Chance de abandonar nas 2 semanas seguintes,\npela sequência de dias que o aluno tinha")
    _salvar(fig, "3_sequencia_risco")

# 6.4 Modelo: taxa real de abandono por decil de risco
dc = spark.table(f"{SCHEMA_OURO}.churn_decis").orderBy("decil").toPandas()
mt = {(r.modelo, r.metrica): r.valor for r in spark.table(f"{SCHEMA_OURO}.churn_modelo_metricas").collect()}
if len(dc):
    fig = plt.figure(figsize=(10.8, 13.5))
    ax = fig.add_axes([0.13, 0.15, 0.81, 0.6])
    cores_b = [LARANJA if d <= 2 else "#b9c9dc" for d in dc["decil"]]
    ax.bar(dc["decil"], dc["taxa_abandono"], color=cores_b, width=0.8)
    for d, t in zip(dc["decil"], dc["taxa_abandono"]):
        ax.text(d, t + 0.004, f"{t:.0%}", ha="center", fontsize=14, color=TEXTO, fontweight="bold" if d <= 2 else None,
                bbox={"facecolor": "white", "edgecolor": "none", "pad": 1})
    media = mt.get(("todos", "taxa_abandono"), dc["taxa_abandono"].mean())
    ax.axhline(media, color=TEXTO2, lw=1.5, ls="--", zorder=1)
    ax.text(10.4, media + 0.004, f"média {media:.0%}", fontsize=13, color=TEXTO2, ha="right", va="bottom")
    ax.set_ylim(0, max(dc["taxa_abandono"]) * 1.12)
    ax.set_xticks(range(1, 11), ["1º\nmaior\nrisco"] + [f"{i}º" for i in range(2, 10)] + ["10º\nmenor\nrisco"])
    ax.yaxis.set_major_formatter(matplotlib.ticker.PercentFormatter(1.0, decimals=0))
    ax.grid(axis="y", color=GRADE)
    ax.set_axisbelow(True)
    ax.tick_params(axis="x", length=0)
    ax.set_xlabel("alunos ordenados pelo risco previsto (grupos de 10%)", labelpad=10)
    ax.set_ylabel("% que sumiu nas 2 semanas seguintes")
    rec = mt.get(("logistica", "recall_top20"), 0)
    auc = mt.get(("logistica", "auc"), 0)
    _cabecalho(fig, "Prever quem vai sumir",
               f"Falando com os 20% de maior risco, o time alcança\n{rec:.0%} de quem ia abandonar (AUC {auc:.2f} em semanas\nque o modelo não viu no treino)".replace("0.", "0,"))
    _salvar(fig, "4_modelo_decis")
