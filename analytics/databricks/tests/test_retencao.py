"""Notebook 08 (retenção e risco de abandono) com a saída do gerador sintético.

Confere a curva de Kaplan-Meier contra uma conta feita à parte em pandas, o abandono contra o
gabarito do gerador (que o lakehouse nunca vê) e o desempenho do modelo fora do tempo.
Rodar a partir de analytics/databricks:  pytest tests/test_retencao.py
"""
import hashlib
import sys
from pathlib import Path

import pytest

pyspark = pytest.importorskip("pyspark")
pd = pytest.importorskip("pandas")
pytest.importorskip("sklearn")

from pyspark.sql import SparkSession  # noqa: E402

from executar_local import executar  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "synthetic"))
from gerador import Config, gerar  # noqa: E402

SAL = "sal-de-teste-retencao"
NOTEBOOKS = ["01_bronze.py", "02_prata.py", "03_ouro.py", "04_kpis.py", "08_retencao.py"]


@pytest.fixture(scope="module")
def lake(tmp_path_factory):
    raiz = tmp_path_factory.mktemp("lake_retencao")
    volume = raiz / "volume"
    (volume / "sintetico").mkdir(parents=True)
    tabelas = gerar(Config(alunos=200, seed=20261202))
    for nome in ("eventos", "profiles", "vinculos", "profissionais"):
        tabelas[nome].to_parquet(volume / "sintetico" / f"{nome}.parquet", index=False)

    spark = (SparkSession.builder.master("local[2]").appName("foco-fit-retencao")
             .config("spark.sql.warehouse.dir", str(raiz / "warehouse"))
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.ui.enabled", "false")
             .config("spark.sql.ansi.enabled", "true")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    for nb in NOTEBOOKS:
        executar(nb, spark, volume, segredos={("foco_fit", "hash_sal"): SAL})
    yield spark, tabelas
    spark.stop()


def _tabela(spark, nome):
    return spark.table(f"foco_fit_ouro.{nome}").toPandas()


def _km_pandas(tempos, eventos):
    """Kaplan-Meier de referência, escrito à parte: {t: S(t)} nos tempos com abandono ou censura."""
    df = pd.DataFrame({"t": tempos, "e": eventos}).sort_values("t")
    s, em_risco, curva = 1.0, len(df), {}
    for t, g in df.groupby("t"):
        s *= 1 - g["e"].sum() / em_risco
        curva[int(t)] = s
        em_risco -= len(g)
    return curva


def test_kaplan_meier_bate_com_referencia(lake):
    spark, _ = lake
    ra = _tabela(spark, "retencao_aluno")
    km = _tabela(spark, "retencao_sobrevivencia")
    for seg, col in (("acompanhamento", "seg_acompanhamento"), ("primeira_semana", "seg_semana1")):
        for grupo, g in ra.groupby(col):
            ref = _km_pandas(g["tempo_dias"], g["abandonou"].astype(int))
            nosso = km[(km.segmento == seg) & (km.grupo == grupo)].set_index("dia_de_vida")["sobrevivencia"]
            assert set(nosso.index) == set(ref)
            for t, s in ref.items():
                assert nosso[t] == pytest.approx(s, abs=1e-4)


def test_abandono_bate_com_o_gabarito(lake):
    spark, tabelas = lake
    ra = _tabela(spark, "retencao_aluno")
    gab = tabelas["gabarito_alunos"].copy()
    gab["aluno_hash"] = [hashlib.sha256((SAL + str(i).lower()).encode()).hexdigest() for i in gab["aluno_id"]]
    m = ra.merge(gab, on="aluno_hash")
    assert len(m) == len(ra)                     # todo aluno ativado existe no gabarito
    assert "desistiu_no_cadastro" not in set(m["perfil"])
    concorda = (m["abandonou"] == m["abandonou_em"].notna()).mean()
    assert concorda > 0.9
    por_perfil = m.groupby("perfil")["abandonou"].mean()
    assert por_perfil["desistente_precoce"] > por_perfil["disciplinado"] + 0.5


def test_coortes_comecam_em_100(lake):
    spark, _ = lake
    c = _tabela(spark, "retencao_coorte_mes")
    assert (c[c.semana_num == 1]["pct_ativos"] == 1.0).all()
    assert (c["alunos_ativos"] <= c["alunos_elegiveis"]).all()


def test_modelo_supera_o_acaso_fora_do_tempo(lake):
    spark, _ = lake
    m = {(r.modelo, r.metrica): r.valor for r in _tabela(spark, "churn_modelo_metricas").itertuples()}
    assert m[("logistica", "auc")] > 0.75
    assert m[("logistica", "lift_top20")] > 2
    dec = _tabela(spark, "churn_decis").sort_values("decil")
    assert dec["taxa_abandono"].iloc[:2].mean() > dec["taxa_abandono"].iloc[-5:].mean()


def test_rotulo_nao_vaza_o_futuro(lake):
    spark, _ = lake
    b = _tabela(spark, "churn_base_modelo")
    ref = pd.Timestamp(spark.table("foco_fit_ouro.dim_data").agg({"data": "max"}).first()[0])
    rotulados = b[b.rotulo_disponivel]
    assert (pd.to_datetime(rotulados["semana_fim"]) + pd.Timedelta(days=14) <= ref).all()
    assert (b["dias_desde_ultimo_uso"].between(0, 6)).all()


def test_risco_atual_so_para_quem_segue_ativo(lake):
    spark, _ = lake
    r = _tabela(spark, "churn_risco_atual")
    ra = _tabela(spark, "retencao_aluno")
    assert len(r) > 0
    assert set(r["aluno_hash"]) <= set(ra.loc[~ra["abandonou"], "aluno_hash"])
    assert r["prob_desistencia"].between(0, 1).all()
    assert set(r["faixa"]) <= {"alto", "médio", "baixo"}
