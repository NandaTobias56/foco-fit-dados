-- Foco Fit: retenção e risco de abandono (2026-12-02)
--
-- O modelo é treinado no lakehouse (foco-fit-dados, notebook analytics/databricks/notebooks/08_retencao.py):
-- regressão logística que estima a chance de o aluno sumir do app nas próximas 2 semanas.
-- O notebook gera um SQL com a média, o desvio e o coeficiente de cada feature; colado aqui ele vira uma
-- linha de modelo_risco. O banco faz a mesma conta para cada aluno, todo dia, com o que o app já guarda
-- (registros_dia): ninguém precisa rodar nada no celular e nenhum dado sai do Supabase.
--
-- Quem vê o quê:
--   * personal e nutri: risco_alunos() devolve só os alunos com vínculo ativo com quem chamou.
--   * admin: retencao_admin() devolve só números da base inteira (contagens e porcentagens),
--     sem nome, id ou dado de nenhum aluno. Grupos com menos de 3 alunos não aparecem.
--
-- Janela das features: os 7 dias que terminam ontem (hoje ainda está acontecendo), como a semana
-- encerrada do lakehouse. Aluno sem nenhum registro nessa janela não recebe nota: já está "sumido"
-- no semáforo do painel.

-- ---------- o modelo (coeficientes vindos do lakehouse) ----------
create table if not exists public.modelo_risco (
  id bigint generated always as identity primary key,
  versao text not null check (char_length(versao) <= 60),
  intercepto numeric not null,
  features jsonb not null check (jsonb_typeof(features) = 'array' and octet_length(features::text) <= 8000),
  limiar_alto numeric not null check (limiar_alto > 0 and limiar_alto < 1),
  limiar_medio numeric not null check (limiar_medio > 0 and limiar_medio <= limiar_alto),
  metricas jsonb not null default '{}'::jsonb,
  ativo boolean not null default false,
  criado_em timestamptz not null default now()
);
create unique index if not exists modelo_risco_um_ativo on public.modelo_risco (ativo) where ativo;
alter table public.modelo_risco enable row level security;
-- Só o SQL Editor (dono do banco) grava modelos. O app não lê a tabela direto: usa as funções abaixo.
revoke all on public.modelo_risco from anon, authenticated;

-- Primeiro modelo: treinado nos dados sintéticos (500 alunos, maio a outubro de 2026).
-- Quando houver dados reais suficientes, rode o notebook com fonte_supabase e cole o SQL novo.
insert into public.modelo_risco (versao, intercepto, features, limiar_alto, limiar_medio, metricas, ativo)
select 'sintetico-2026-10-31', -4.039768,
  '[{"f": "semanas_de_vida", "media": 7.596961, "desvio": 5.060326, "coef": -0.373638, "motivo": "aluno novo"}, {"f": "dias_registrados", "media": 4.621271, "desvio": 1.913442, "coef": 0.477977, "motivo": null}, {"f": "tendencia_dias", "media": 0.176519, "desvio": 1.881885, "coef": -0.122898, "motivo": "uso caindo"}, {"f": "dias_sem_registro", "media": 1.153867, "desvio": 1.46801, "coef": 0.739149, "motivo": "dias sem registrar"}, {"f": "sequencia_fim_semana", "media": 6.939503, "desvio": 15.020536, "coef": -0.775568, "motivo": "sequência curta"}, {"f": "adesao_dieta", "media": 0.483307, "desvio": 0.254352, "coef": -0.614472, "motivo": "adesão à dieta baixa"}, {"f": "treinos_semana", "media": 2.275138, "desvio": 1.488627, "coef": -0.167294, "motivo": "poucos treinos"}, {"f": "cardio_minutos", "media": 29.755801, "desvio": 31.387615, "coef": -0.194104, "motivo": null}, {"f": "tem_personal", "media": 0.474309, "desvio": 0.49934, "coef": -0.35064, "motivo": "sem personal"}, {"f": "tem_nutri", "media": 0.359392, "desvio": 0.479822, "coef": -0.481986, "motivo": "sem nutricionista"}]'::jsonb,
  0.067843, 0.033921,
  '{"auc": 0.8346, "brier": 0.0396, "precisao_top20": 0.1583, "recall_top20": 0.6593, "lift_top20": 3.295}'::jsonb, true
where not exists (select 1 from public.modelo_risco);

-- ---------- features e nota de cada aluno (uso interno) ----------
-- Mesmas definições do lakehouse (churn_base_modelo):
--   dias_registrados   dias com registro na janela
--   tendencia_dias     dias_registrados menos os da janela anterior (0 na primeira semana do aluno)
--   dias_sem_registro  ontem menos o último dia com registro na janela
--   sequencia          dias seguidos com registro terminando ontem (gaps and islands)
--   adesao_dieta       refeições principais seguidas / (refeições previstas por dia × 7), até 100%
--   treinos_semana, cardio_minutos, semanas_de_vida, tem_personal, tem_nutri
create or replace function public.risco_calcular(alunos uuid[])
returns table(aluno_id uuid, prob numeric, faixa text, motivo text, dias_registrados int, dias_sem_registro int,
  sequencia int, adesao_dieta numeric, treinos_semana int, modelo text)
language sql stable security definer set search_path = public as $$
  with par as (select current_date - 1 as d0),
  modelo as (select * from modelo_risco where ativo limit 1),
  d as (
    select x.* from dias_resumo(current_date - 400) x where x.aluno_id = any(alunos) and x.dia <= (select d0 from par)
  ),
  ilhas as (  -- dias consecutivos têm o mesmo (dia - posição)
    select aluno_id, dia, dia - (row_number() over (partition by aluno_id order by dia))::int as ilha from d
  ),
  seq as (
    select aluno_id, count(*)::int as sequencia from ilhas i
    where ilha = (select i2.ilha from ilhas i2 where i2.aluno_id = i.aluno_id and i2.dia = (select d0 from par))
    group by aluno_id
  ),
  agg as (
    select a.aluno_id,
      min(d.dia) as primeiro,
      count(d.dia) filter (where d.dia > p.d0 - 7)::int as dias7,
      count(d.dia) filter (where d.dia > p.d0 - 14 and d.dia <= p.d0 - 7)::int as dias_ant,
      max(d.dia) filter (where d.dia > p.d0 - 7) as ultimo7,
      sum(d.g) filter (where d.dia > p.d0 - 7) as g7,
      avg(d.m) filter (where d.dia > p.d0 - 7 and d.m > 0) as m_dia,
      coalesce(sum(d.treinou) filter (where d.dia > p.d0 - 7), 0)::int as treinos,
      coalesce(sum(d.cardio_min) filter (where d.dia > p.d0 - 7), 0)::int as cardio
    from unnest(alunos) as a(aluno_id) cross join par p
    left join d on d.aluno_id = a.aluno_id
    group by a.aluno_id
  ),
  x as (
    select g.aluno_id, g.dias7,
      jsonb_build_object(
        'semanas_de_vida', ((p.d0 - g.primeiro) / 7) + 1,
        'dias_registrados', g.dias7,
        'tendencia_dias', case when g.primeiro > p.d0 - 7 then 0 else g.dias7 - g.dias_ant end,
        'dias_sem_registro', p.d0 - g.ultimo7,
        'sequencia_fim_semana', coalesce(s.sequencia, 0),
        'adesao_dieta', least(1, coalesce(g.g7, 0) / (coalesce(g.m_dia, 5) * 7)),
        'treinos_semana', g.treinos,
        'cardio_minutos', g.cardio,
        'tem_personal', (exists (select 1 from vinculos v where v.aluno_id = g.aluno_id and v.tipo = 'personal' and v.status = 'ativo'))::int,
        'tem_nutri', (exists (select 1 from vinculos v where v.aluno_id = g.aluno_id and v.tipo = 'nutri' and v.status = 'ativo'))::int
      ) as f
    from agg g cross join par p left join seq s using (aluno_id)
  ),
  contrib as (  -- coeficiente × valor padronizado, feature por feature
    select x.aluno_id, e->>'motivo' as motivo,
      (e->>'coef')::numeric * ((x.f->>(e->>'f'))::numeric - (e->>'media')::numeric) / nullif((e->>'desvio')::numeric, 0) as c
    from x cross join modelo m cross join jsonb_array_elements(m.features) e
    where x.dias7 > 0
  ),
  nota as (
    select c.aluno_id, 1 / (1 + exp(-((select intercepto from modelo) + sum(coalesce(c.c, 0))))) as prob,
      (array_agg(c.motivo order by c.c desc) filter (where c.motivo is not null and c.c > 0))[1] as motivo
    from contrib c group by c.aluno_id
  )
  select x.aluno_id,
    round(n.prob, 4),
    case when (select count(*) from modelo) = 0 then null
         when x.dias7 = 0 then 'sem_uso'
         when n.prob >= (select limiar_alto from modelo) then 'alto'
         when n.prob >= (select limiar_medio from modelo) then 'medio'
         else 'baixo' end,
    n.motivo,
    x.dias7, (x.f->>'dias_sem_registro')::int, (x.f->>'sequencia_fim_semana')::int,
    round((x.f->>'adesao_dieta')::numeric, 4), (x.f->>'treinos_semana')::int,
    (select versao from modelo)
  from x left join nota n using (aluno_id)
$$;
revoke execute on function public.risco_calcular(uuid[]) from public, anon, authenticated;

-- ---------- personal e nutri: risco de cada aluno vinculado ----------
create or replace function public.risco_alunos()
returns table(aluno_id uuid, prob numeric, faixa text, motivo text, dias_registrados int, dias_sem_registro int,
  sequencia int, adesao_dieta numeric, treinos_semana int, modelo text)
language sql stable security definer set search_path = public as $$
  select r.* from risco_calcular(array(
    select distinct v.aluno_id from vinculos v
    join profissionais p on p.id = v.profissional_id and p.status = 'aprovado'
    where v.profissional_id = auth.uid() and v.status = 'ativo')) r
$$;

-- ---------- admin: retenção da base inteira (só números agregados) ----------
create or replace function public.retencao_admin() returns jsonb
language plpgsql stable security definer set search_path = public as $$
declare res jsonb; ids uuid[];
begin
  if not is_admin() then raise exception 'só administrador'; end if;
  select array_agg(distinct r.aluno_id) into ids from registros_dia r
    join profiles p on p.id = r.aluno_id and p.papel = 'aluno' where r.dados <> '{}'::jsonb;
  ids := coalesce(ids, '{}');
  with d as (select x.aluno_id, x.dia from dias_resumo(current_date - 400) x where x.aluno_id = any(ids)),
  al as (
    select aluno_id, min(dia) as primeiro, max(dia) as ultimo,
      exists (select 1 from vinculos v where v.aluno_id = d.aluno_id and v.status = 'ativo') as com_prof
    from d group by aluno_id
  ),
  semanas as (  -- semana de vida: 1 = os 7 primeiros dias a partir do primeiro registro
    select al.aluno_id, date_trunc('month', al.primeiro)::date as coorte, n.semana,
      exists (select 1 from d where d.aluno_id = al.aluno_id
              and d.dia >= al.primeiro + 7 * (n.semana - 1) and d.dia < al.primeiro + 7 * n.semana) as ativo
    from al cross join generate_series(1, 12) as n(semana)
    where al.primeiro + 7 * n.semana - 1 < current_date   -- só semanas já encerradas
  ),
  por_semana as (
    select coorte, semana, round(avg(ativo::int)::numeric, 4) as pct from semanas group by coorte, semana
  ),
  coortes as (
    select coorte, (select count(*) from al where date_trunc('month', al.primeiro)::date = s.coorte) as alunos,
      jsonb_agg(jsonb_build_object('semana', semana, 'pct', pct) order by semana) as semanas
    from por_semana s group by coorte
  ),
  r as (select faixa, count(*) as n from risco_calcular(ids) group by faixa),
  d30 as (  -- seguem usando depois de 30 dias: algum registro do dia 30 em diante
    select com_prof, count(*) as alunos, avg((ultimo >= primeiro + 30)::int) as pct
    from al where primeiro <= current_date - 30 group by com_prof
  )
  select jsonb_build_object(
    'alunos', (select count(*) from al),
    'ativos_7d', (select count(*) from al where ultimo >= current_date - 7),
    'sem_uso_14d', (select count(*) from al where ultimo < current_date - 14),
    'risco', jsonb_build_object(
      'alto', coalesce((select n from r where faixa = 'alto'), 0),
      'medio', coalesce((select n from r where faixa = 'medio'), 0),
      'baixo', coalesce((select n from r where faixa = 'baixo'), 0),
      'sem_uso', coalesce((select n from r where faixa = 'sem_uso'), 0)),
    'd30', coalesce((select jsonb_object_agg(case when com_prof then 'com_profissional' else 'sem_profissional' end,
                       jsonb_build_object('alunos', alunos, 'pct', round(pct, 4)))
                     from d30 where alunos >= 3), '{}'::jsonb),
    'coortes', coalesce((select jsonb_agg(jsonb_build_object('mes', coorte, 'alunos', alunos, 'semanas', semanas) order by coorte)
                         from coortes where alunos >= 3), '[]'::jsonb),
    'modelo', (select jsonb_build_object('versao', versao, 'metricas', metricas, 'criado_em', criado_em)
               from modelo_risco where ativo limit 1)
  ) into res;
  return res;
end $$;

revoke execute on function public.risco_alunos(), public.retencao_admin() from public, anon;
grant execute on function public.risco_alunos(), public.retencao_admin() to authenticated;
