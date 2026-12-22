#!/usr/bin/env python3
"""
Sincronizador do supervisório
Espelha as tabelas do banco do supervisório (SQL Server da RAPFUF10) no Postgres da VPS.

Como funciona, por tabela:
- Primeira vez (tabela vazia ou inexistente no Postgres): copia a tabela inteira.
- Depois, a cada ciclo: relê da origem os últimos N dias e, numa transação só, troca esse
  período no Postgres pelo que veio. Se ficou parado mais que N dias, relê desde o último
  registro gravado, para não deixar buraco.
- O resultado de cada tabela fica em sincronizacao_status, para o painel mostrar.

Só faz SELECT na origem. Configuração por variáveis de ambiente (ou .env na mesma pasta).
"""
import csv
import io
import logging
import os
import sys
import time

import pg8000.native
import pytds

# tabela de origem -> (coluna da janela, dias da janela)
TABELAS = {
    "PRODUCAO_FBOXII_DB": ("Time_Stamp_INICIO", 2),
    "PRODUCAO_VICK_DB": ("Time_Stamp_INICIO", 2),
    "PRODUCAO_MT1_DB": ("DATA_INICIO", 2),
    "PRODUCAO_MT2_DB": ("DATA_INICIO", 2),
    # Pela data do evento: a normalização é outra linha, com o Al_Start_Time antigo
    "ALARMHISTORY": ("Al_Event_Time", 7),
    "EVENTHISTORY": ("Ev_Time", 2),
}

LOTE = 5000

# Recargas completas já feitas neste processo (RECARGA_COMPLETA roda uma vez por início)
RECARGAS_FEITAS = set()

# O que está falhando agora -> (falhas seguidas, hora da primeira), para o log mostrar há quanto tempo
FALHAS = {}

TIPOS = {
    "int": "integer", "bigint": "bigint", "smallint": "smallint", "tinyint": "smallint",
    "bit": "boolean", "real": "real", "float": "double precision",
    "money": "numeric(19,4)", "smallmoney": "numeric(10,4)",
    "date": "date", "time": "time",
    "datetime": "timestamp", "datetime2": "timestamp", "smalldatetime": "timestamp",
    "datetimeoffset": "timestamptz",
    "binary": "bytea", "varbinary": "bytea", "image": "bytea",
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s",
                    datefmt="%d/%m/%Y %H:%M:%S")
log = logging.getLogger("supervisorio")
logging.getLogger("pytds").setLevel(logging.WARNING)


def num(n):
    return f"{n:,}".replace(",", ".")


def data_br(v):
    """27/11/2026 18:31:11, ou só a data quando a coluna não tem hora."""
    if v is None:
        return "nenhum"
    return v.strftime("%d/%m/%Y %H:%M:%S" if hasattr(v, "hour") else "%d/%m/%Y")


def anotar_falha(nome, erro):
    vezes, desde = FALHAS.get(nome, (0, time.strftime("%d/%m %H:%M")))
    FALHAS[nome] = (vezes + 1, desde)
    seguidas = f" [{vezes + 1}ª falha seguida, desde {desde}]" if vezes else ""
    log.error("%s | FALHOU%s: %s: %s", nome, seguidas, type(erro).__name__, erro)


def anotar_sucesso(nome):
    if nome in FALHAS:
        vezes, desde = FALHAS.pop(nome)
        log.info("%s | voltou ao normal depois de %s falha(s), desde %s", nome, vezes, desde)


def carregar_env(caminho):
    if not os.path.exists(caminho):
        return
    with open(caminho, encoding="utf-8") as f:
        for linha in f:
            linha = linha.strip()
            if not linha or linha.startswith("#") or "=" not in linha:
                continue
            chave, valor = linha.split("=", 1)
            os.environ.setdefault(chave.strip(), valor.strip().strip('"').strip("'"))


def cfg(nome, padrao=None):
    valor = os.environ.get(nome, padrao)
    if valor is None:
        log.error("Faltando a configuração %s", nome)
        sys.exit(2)
    return valor


def q(nome):
    """Nome de coluna/tabela no Postgres: minúsculo e entre aspas."""
    return '"' + nome.lower().replace('"', '""') + '"'


def tipo_pg(data_type, precisao, escala):
    t = data_type.lower()
    if t in ("decimal", "numeric"):
        return f"numeric({precisao},{escala})"
    return TIPOS.get(t, "text")  # textos, uniqueidentifier, xml etc.


def valor_csv(v):
    if isinstance(v, (bytes, bytearray)):
        return "\\x" + bytes(v).hex()
    if isinstance(v, str):
        return v.replace("\x00", "")
    return v


def copiar_para_pg(pg, tabela_pg, colunas, linhas):
    """Insere linhas via COPY (rápido). None vira NULL; texto vazio continua texto vazio."""
    if not linhas:
        return
    buf = io.StringIO()
    w = csv.writer(buf, quoting=csv.QUOTE_NOTNULL, lineterminator="\n")
    for linha in linhas:
        w.writerow([valor_csv(v) for v in linha])
    buf.seek(0)
    cols = ", ".join(q(c) for c in colunas)
    pg.run(f"COPY {tabela_pg} ({cols}) FROM STDIN WITH (FORMAT csv)", stream=buf)


def colunas_origem(ms, tabela):
    with ms.cursor() as cur:
        cur.execute(
            "SELECT COLUMN_NAME, DATA_TYPE, NUMERIC_PRECISION, NUMERIC_SCALE "
            "FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = 'dbo' AND TABLE_NAME = %s "
            "ORDER BY ORDINAL_POSITION",
            (tabela,),
        )
        return cur.fetchall()


def preparar_tabela_pg(pg, tabela, cols, coluna_janela):
    """Cria a tabela espelho se não existir e acrescenta colunas novas da origem."""
    tabela_pg = q(tabela)
    defs = ", ".join(f"{q(c)} {tipo_pg(t, p, e)}" for c, t, p, e in cols)
    pg.run(f"CREATE TABLE IF NOT EXISTS {tabela_pg} ({defs}, "
           "synced_at timestamptz NOT NULL DEFAULT now())")
    existentes = {r[0] for r in pg.run(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = 'public' AND table_name = :t", t=tabela.lower())}
    for c, t, p, e in cols:
        if c.lower() not in existentes:
            log.info("%s: coluna nova na origem, adicionando %s", tabela, c)
            pg.run(f"ALTER TABLE {tabela_pg} ADD COLUMN {q(c)} {tipo_pg(t, p, e)}")
    indice = q(f"idx_{tabela}_{coluna_janela}"[:63])
    pg.run(f"CREATE INDEX IF NOT EXISTS {indice} ON {tabela_pg} ({q(coluna_janela)})")
    return tabela_pg


def carga_completa(ms, pg, tabela, tabela_pg, nomes, coluna_janela):
    """Esvazia a tabela no Postgres e copia a origem inteira, numa transação só."""
    antes = pg.run(f"SELECT count(*) FROM {tabela_pg}")[0][0]
    log.info("%s | carga completa: copiando a tabela inteira...", tabela)
    with ms.cursor() as cur:
        cur.execute(f"SELECT {', '.join(f'[{c}]' for c in nomes)} FROM dbo.[{tabela}] WITH (NOLOCK)")
        pg.run("START TRANSACTION")
        try:
            pg.run(f"TRUNCATE {tabela_pg}")
            total = 0
            while True:
                linhas = cur.fetchmany(LOTE)
                if not linhas:
                    break
                copiar_para_pg(pg, tabela_pg, nomes, linhas)
                total += len(linhas)
            pg.run("COMMIT")
        except Exception:
            pg.run("ROLLBACK")
            raise
    ultimo = pg.run(f"SELECT max({q(coluna_janela)}) FROM {tabela_pg}")[0][0]
    return total, total - antes, ultimo


def sincronizar_tabela(ms, pg, tabela, coluna_janela, dias):
    """Sincroniza uma tabela e devolve (linhas lidas, linhas novas, data do último registro)."""
    cols = colunas_origem(ms, tabela)
    if not cols:
        raise RuntimeError("tabela não encontrada na origem")
    nomes = [c[0] for c in cols]
    tipo_janela = next(t for c, t, _, _ in cols if c.lower() == coluna_janela.lower()).lower()
    tabela_pg = preparar_tabela_pg(pg, tabela, cols, coluna_janela)
    col = q(coluna_janela)

    ultimo = pg.run(f"SELECT max({col}) FROM {tabela_pg}")[0][0]
    pedidas = {t.strip().upper() for t in os.environ.get("RECARGA_COMPLETA", "").split(",")}
    forcar = tabela.upper() in pedidas and tabela not in RECARGAS_FEITAS
    if ultimo is None or forcar:
        RECARGAS_FEITAS.add(tabela)
        return carga_completa(ms, pg, tabela, tabela_pg, nomes, coluna_janela)

    with ms.cursor() as cur:
        # Janela deslizante: o corte vem do relógio da RAPFUF10, o mesmo dos dados
        cur.execute(f"SELECT DATEADD(day, -{int(dias)}, GETDATE())")
        corte = cur.fetchone()[0]
        if tipo_janela == "date":
            corte = corte.date()
        # Ficou parado mais que a janela (ou a fábrica parou): recomeça do último gravado
        corte = min(corte, ultimo)
        cur.execute(
            f"SELECT {', '.join(f'[{c}]' for c in nomes)} FROM dbo.[{tabela}] WITH (NOLOCK) "
            f"WHERE [{coluna_janela}] >= %s", (corte,))
        linhas = cur.fetchall()

    if not linhas:
        return 0, 0, ultimo
    pos = [n.lower() for n in nomes].index(coluna_janela.lower())
    inicio = min(linha[pos] for linha in linhas)

    pg.run("START TRANSACTION")
    try:
        apagadas = pg.run(
            f"WITH d AS (DELETE FROM {tabela_pg} WHERE {col} >= :inicio RETURNING 1) "
            "SELECT count(*) FROM d", inicio=inicio)[0][0]
        copiar_para_pg(pg, tabela_pg, nomes, linhas)
        pg.run("COMMIT")
    except Exception:
        pg.run("ROLLBACK")
        raise
    return len(linhas), len(linhas) - apagadas, max(linha[pos] for linha in linhas)


def preparar_status(pg):
    pg.run("CREATE TABLE IF NOT EXISTS sincronizacao_status ("
           "tabela text PRIMARY KEY, ultima_tentativa timestamptz NOT NULL, "
           "ultimo_sucesso timestamptz, linhas_lidas integer, erro text)")


def gravar_status(pg, tabela, linhas=None, erro=None):
    """Sem erro: marca sucesso. Com erro: mantém o último sucesso e guarda a mensagem."""
    pg.run(
        "INSERT INTO sincronizacao_status AS s "
        "(tabela, ultima_tentativa, ultimo_sucesso, linhas_lidas, erro) "
        "VALUES (:t, now(), CASE WHEN CAST(:e AS text) IS NULL THEN now() END, "
        "CAST(:n AS integer), CAST(:e AS text)) "
        "ON CONFLICT (tabela) DO UPDATE SET ultima_tentativa = now(), "
        "ultimo_sucesso = COALESCE(EXCLUDED.ultimo_sucesso, s.ultimo_sucesso), "
        "linhas_lidas = COALESCE(EXCLUDED.linhas_lidas, s.linhas_lidas), erro = EXCLUDED.erro",
        t=tabela.lower(), n=linhas, e=erro)


def ciclo(numero=1):
    """Sincroniza todas as tabelas. No log: uma linha por tabela com novidade e um resumo."""
    comeco = time.monotonic()
    novas_total, falharam = 0, []
    pg = pg8000.native.Connection(
        host=cfg("PG_HOST"), port=int(cfg("PG_PORT", "5432")), database=cfg("PG_DATABASE"),
        user=cfg("PG_USER"), password=cfg("PG_PASSWORD"), timeout=300,
    )
    ms = None
    try:
        preparar_status(pg)
        try:
            ms = pytds.connect(
                dsn=cfg("MSSQL_HOST"), port=int(cfg("MSSQL_PORT", "1433")),
                database=cfg("MSSQL_DATABASE"), user=cfg("MSSQL_USER"),
                password=cfg("MSSQL_PASSWORD"),
                login_timeout=15, timeout=300, autocommit=True,
            )
        except Exception as erro:
            for tabela in TABELAS:
                gravar_status(pg, tabela, erro=f"sem conexão com a origem: {erro!r}"[:500])
            raise
        for tabela, (coluna, dias) in TABELAS.items():
            inicio = time.monotonic()
            try:
                lidas, novas, ultimo = sincronizar_tabela(ms, pg, tabela, coluna, dias)
                gravar_status(pg, tabela, linhas=lidas)
            except Exception as erro:
                falharam.append(tabela)
                anotar_falha(tabela, erro)
                gravar_status(pg, tabela, erro=repr(erro)[:500])
                continue
            anotar_sucesso(tabela)
            novas_total += novas
            # No primeiro ciclo mostra todas; depois, só as que mudaram
            if novas or numero == 1:
                log.info("%-18s | %s novas | %s lidas | último registro %s | %.1fs", tabela,
                         num(novas), num(lidas), data_br(ultimo), time.monotonic() - inicio)
        log.log(logging.WARNING if falharam else logging.INFO,
                "Ciclo %s: %s de %s tabelas ok, %s linhas novas, %.1fs%s", numero,
                len(TABELAS) - len(falharam), len(TABELAS), num(novas_total),
                time.monotonic() - comeco,
                f" | com falha: {', '.join(falharam)}" if falharam else "")
    finally:
        if ms is not None:
            ms.close()
        pg.close()


def main():
    carregar_env(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))
    intervalo = int(cfg("INTERVALO_SEGUNDOS", "600"))
    log.info("Sincronizador do supervisório iniciado")
    log.info("Origem: SQL Server %s, banco %s", cfg("MSSQL_HOST"), cfg("MSSQL_DATABASE"))
    log.info("Destino: Postgres %s, banco %s", cfg("PG_HOST"), cfg("PG_DATABASE"))
    log.info("%s tabelas, a cada %s segundos", len(TABELAS), intervalo)
    if os.environ.get("RECARGA_COMPLETA", "").strip():
        log.warning("RECARGA_COMPLETA ligada para: %s", os.environ["RECARGA_COMPLETA"])
    numero = 0
    while True:
        numero += 1
        inicio = time.monotonic()
        try:
            ciclo(numero)
            anotar_sucesso("Conexão")
        except Exception as erro:
            anotar_falha("Conexão", erro)
        time.sleep(max(30, intervalo - (time.monotonic() - inicio)))


if __name__ == "__main__":
    main()
