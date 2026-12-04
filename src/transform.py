import argparse
import hashlib
import json
import calendar

from pathlib import Path
from datetime import date
from decimal import Decimal, localcontext
from collections import Counter, defaultdict

import pyarrow as pa
import pyarrow.parquet as pq


# ==========================================================
# CONFIGURACOES
# ==========================================================

ROOT = Path(__file__).resolve().parents[1]

BRONZE = ROOT / "data" / "bronze" / "carambei"
SILVER = ROOT / "data" / "silver" / "carambei"
METADATA = ROOT / "metadata"

MUNICIPIO = "Carambei"
CENTAVOS = Decimal("0.01")
TIPO_MONETARIO = pa.decimal128(20, 2)

CAMPOS_ORGAO = [
    "orgaoCodigo",
    "orgaoDescricao",
    "unidadeCodigo",
    "unidadeDescricao"
]

CAMPOS_CREDOR = CAMPOS_ORGAO + [
    "fonteRecurso",
    "fonteRecursoDescricao",
    "cpfCnpjCredor",
    "nomeCredor"
]

CAMPOS_RECEITA = [
    "contaCodigo",
    "contaDescricao"
]

ENDPOINTS = {
    "despesas": {
        "granularidade": "movimentacao",
        "textos": CAMPOS_CREDOR,
        "valores": [
            "valorEmpenhado",
            "valorAnulado",
            "valorLiquidado",
            "valorPago",
            "valorRetido"
        ]
    },
    "receitas": {
        "granularidade": "movimentacao",
        "textos": CAMPOS_RECEITA,
        "valores": [
            "valorArrecadado"
        ]
    },
    "despesaRestos": {
        "granularidade": "snapshot",
        "textos": CAMPOS_CREDOR,
        "valores": [
            "valorEmpenhado",
            "valorNaoProcessadoCancelado",
            "valorNaoProcessadoInscrito",
            "valorNaoProcessadoLiquidado",
            "valorPagar",
            "valorPago",
            "valorPagoNaoProcessado",
            "valorPagoProcessado",
            "valorProcessadoCancelado",
            "valorProcessadoInscrito"
        ]
    },
    "despesasOrcadas": {
        "granularidade": "snapshot",
        "textos": CAMPOS_ORGAO,
        "valores": [
            "valorOrcado"
        ]
    },
    "receitasOrcadas": {
        "granularidade": "snapshot",
        "textos": CAMPOS_RECEITA,
        "valores": [
            "valorOrcado"
        ]
    }
}


# ==========================================================
# FUNCOES AUXILIARES
# ==========================================================

def exigir(condicao, mensagem):

    if not condicao:
        raise RuntimeError(mensagem)


def snake_case(nome):

    resultado = []

    for caractere in nome:

        if caractere.isupper():
            resultado.append("_")
            resultado.append(caractere.lower())
        else:
            resultado.append(caractere)

    return "".join(resultado)


def limpar_texto(valor):

    if valor is None:
        return None

    exigir(
        isinstance(valor, (str, int)),
        "Tipo inesperado em campo textual."
    )

    exigir(
        not isinstance(valor, bool),
        "Booleano encontrado em campo textual."
    )

    texto = str(valor).strip()

    return texto if texto else None


def moeda(valor):

    if valor is None or str(valor).strip() == "":
        return None

    with localcontext() as ctx:

        ctx.prec = 50

        numero = Decimal(str(valor).strip())

        exigir(
            numero.is_finite(),
            "Valor monetario nao finito."
        )

        normalizado = numero.quantize(CENTAVOS)

        exigir(
            numero == normalizado,
            "Valor monetario possui mais de duas casas decimais."
        )

        exigir(
            abs(normalizado) < Decimal("1000000000000000000"),
            "Valor fora da precisao monetaria definida."
        )

        return normalizado


def hash_registros(registros):

    serializado = json.dumps(
        registros,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False
    )

    return hashlib.sha256(
        serializado.encode("utf-8")
    ).hexdigest()


def chave(*valores):

    if any(v is None for v in valores):
        return None

    return json.dumps(
        list(valores),
        ensure_ascii=False,
        separators=(",", ":")
    )


def total_decimal(valores):

    with localcontext() as ctx:

        ctx.prec = 50

        return sum(
            (v for v in valores if v is not None),
            Decimal("0.00")
        )


# ==========================================================
# ESQUEMA EXPLICITO
# ==========================================================

def criar_schema(endpoint):

    config = ENDPOINTS[endpoint]

    campos = [

        pa.field("municipio", pa.string()),
        pa.field("endpoint", pa.string()),
        pa.field("exercicio", pa.int32()),
        pa.field("mes", pa.int8()),
        pa.field("ano_mes", pa.int32()),
        pa.field("competencia", pa.date32()),
        pa.field("data_inicial", pa.date32()),
        pa.field("data_posicao", pa.date32()),
        pa.field("periodo_completo", pa.bool_()),
        pa.field("granularidade", pa.string()),
        pa.field("extraido_em", pa.string()),
        pa.field("arquivo_origem", pa.string()),
        pa.field("hash_origem", pa.string()),
        pa.field("linha_origem", pa.int64()),
        pa.field("id_registro", pa.string())

    ]

    for campo in config["textos"]:

        campos.append(
            pa.field(
                snake_case(campo),
                pa.string()
            )
        )

    for campo in config["valores"]:

        campos.append(
            pa.field(
                snake_case(campo),
                TIPO_MONETARIO
            )
        )

    if "orgaoCodigo" in config["textos"]:

        campos.extend([

            pa.field("id_orgao", pa.string()),
            pa.field("id_unidade", pa.string())

        ])

    if "fonteRecurso" in config["textos"]:

        campos.append(
            pa.field("id_fonte_recurso", pa.string())
        )

    if "contaCodigo" in config["textos"]:

        campos.append(
            pa.field("id_conta", pa.string())
        )

    return pa.schema(campos)


# ==========================================================
# VALIDACAO DA BRONZE
# ==========================================================

def ler_bronze(arquivo, endpoint):

    dados = json.loads(
        arquivo.read_text(encoding="utf-8")
    )

    meta = dados["metadata"]
    registros = dados["registros"]

    exigir(
        meta["status"] == "ok",
        "Status Bronze invalido."
    )

    exigir(
        meta["endpoint"] == endpoint,
        "Endpoint divergente."
    )

    exigir(
        isinstance(registros, list),
        "Registros invalidos."
    )

    exigir(
        all(isinstance(r, dict) for r in registros),
        "Registro fora do formato esperado."
    )

    exigir(
        len(registros) == meta["quantidade"],
        "Quantidade divergente."
    )

    exigir(
        hash_registros(registros) == meta["sha256"],
        "Hash Bronze divergente."
    )

    exigir(
        meta["granularidade"]
        == ENDPOINTS[endpoint]["granularidade"],
        "Granularidade divergente."
    )

    inicio = date.fromisoformat(meta["data_inicial"])
    fim = date.fromisoformat(meta["data_final"])

    exigir(
        inicio.day == 1
        and inicio <= fim
        and inicio.year == fim.year
        and inicio.month == fim.month,
        "Intervalo mensal invalido."
    )

    exigir(
        meta["exercicio"] == inicio.year
        and meta["mes"] == inicio.month
        and meta["competencia"] == inicio.strftime("%Y-%m"),
        "Competencia divergente."
    )

    exigir(
        arquivo.stem == inicio.strftime("%Y-%m")
        and arquivo.parent.name == str(inicio.year),
        "Caminho de origem divergente."
    )

    ultimo_dia = calendar.monthrange(
        inicio.year, inicio.month
    )[1]

    exigir(
        meta["periodo_completo"] == (fim.day == ultimo_dia),
        "Indicador de periodo completo divergente."
    )

    return meta, registros


# ==========================================================
# TRANSFORMACAO DE UMA PARTICAO
# ==========================================================

def transformar(arquivo, endpoint):

    config = ENDPOINTS[endpoint]

    meta, registros = ler_bronze(
        arquivo, endpoint
    )

    schema = criar_schema(endpoint)

    esperados = set(
        config["textos"] + config["valores"]
    )

    inicio = date.fromisoformat(meta["data_inicial"])
    fim = date.fromisoformat(meta["data_final"])

    ano = meta["exercicio"]
    mes = meta["mes"]

    linhas = []

    totais_bronze = {
        campo: Decimal("0.00")
        for campo in config["valores"]
    }

    nulos_monetarios = Counter()

    assinaturas = Counter(
        json.dumps(
            r,
            ensure_ascii=False,
            sort_keys=True
        )
        for r in registros
    )

    duplicatas = sum(
        quantidade - 1
        for quantidade in assinaturas.values()
        if quantidade > 1
    )

    for ordinal, registro in enumerate(registros, 1):

        exigir(
            set(registro) == esperados,
            f"Schema drift: {endpoint} {arquivo.name}. "
            f"Ausentes: {sorted(esperados - set(registro))}. "
            f"Novos: {sorted(set(registro) - esperados)}"
        )

        identificador = hashlib.sha256(
            chave(
                MUNICIPIO,
                endpoint,
                meta["competencia"],
                meta["sha256"],
                ordinal
            ).encode("utf-8")
        ).hexdigest()

        linha = {

            "municipio": MUNICIPIO,
            "endpoint": endpoint,
            "exercicio": ano,
            "mes": mes,
            "ano_mes": ano * 100 + mes,
            "competencia": inicio,
            "data_inicial": inicio,
            "data_posicao": fim,
            "periodo_completo": meta["periodo_completo"],
            "granularidade": meta["granularidade"],
            "extraido_em": meta["extraido_em"],
            "arquivo_origem": arquivo.relative_to(ROOT).as_posix(),
            "hash_origem": meta["sha256"],
            "linha_origem": ordinal,
            "id_registro": identificador

        }

        for campo in config["textos"]:

            linha[snake_case(campo)] = limpar_texto(
                registro[campo]
            )

        for campo in config["valores"]:

            valor = moeda(registro[campo])

            linha[snake_case(campo)] = valor

            if valor is None:

                nulos_monetarios[campo] += 1

            else:

                with localcontext() as ctx:

                    ctx.prec = 50
                    totais_bronze[campo] += valor

        if "orgaoCodigo" in config["textos"]:

            linha["id_orgao"] = chave(
                MUNICIPIO,
                ano,
                linha["orgao_codigo"]
            )

            linha["id_unidade"] = chave(
                MUNICIPIO,
                ano,
                linha["orgao_codigo"],
                linha["unidade_codigo"]
            )

        if "fonteRecurso" in config["textos"]:

            linha["id_fonte_recurso"] = chave(
                MUNICIPIO,
                ano,
                linha["fonte_recurso"]
            )

        if "contaCodigo" in config["textos"]:

            linha["id_conta"] = chave(
                MUNICIPIO,
                ano,
                linha["conta_codigo"]
            )

        linhas.append(linha)

    tabela = pa.Table.from_pylist(
        linhas,
        schema=schema
    )

    tabela = tabela.replace_schema_metadata({

        b"municipio": MUNICIPIO.encode("utf-8"),
        b"endpoint": endpoint.encode("utf-8"),
        b"competencia": meta["competencia"].encode("utf-8"),
        b"data_posicao": fim.isoformat().encode("utf-8"),
        b"hash_origem": meta["sha256"].encode("utf-8"),
        b"periodo_completo": str(meta["periodo_completo"]).encode("utf-8")

    })

    exigir(
        tabela.num_rows == len(registros),
        "Quantidade transformada divergente."
    )

    destino = (
        SILVER
        / endpoint
        / str(ano)
        / f"{ano}-{mes:02d}.parquet"
    )

    destino.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    temporario = destino.with_suffix(".parquet.tmp")

    try:

        pq.write_table(
            tabela,
            temporario,
            compression="zstd"
        )

        leitura = pq.ParquetFile(temporario).read()

        exigir(
            leitura.schema.equals(
                tabela.schema,
                check_metadata=True
            ),
            "Schema Parquet divergente."
        )

        exigir(
            leitura.num_rows == len(registros),
            "Quantidade Parquet divergente."
        )

        exigir(
            leitura.equals(tabela),
            "Conteudo Parquet divergente."
        )

        totais_silver = {}

        for campo in config["valores"]:

            coluna = leitura[snake_case(campo)]

            total = total_decimal(
                coluna.to_pylist()
            )

            exigir(
                total == totais_bronze[campo],
                f"Total monetario divergente: {campo}"
            )

            exigir(
                coluna.null_count == nulos_monetarios[campo],
                f"Nulos monetarios divergentes: {campo}"
            )

            totais_silver[campo] = total

        temporario.replace(destino)

    finally:

        if temporario.exists():
            temporario.unlink()

    print(
        f"[OK] {endpoint:20s} | "
        f"{ano}-{mes:02d} | "
        f"registros={len(registros):6,d} | "
        f"duplicatas={duplicatas:3d} | "
        f"totais=OK",
        flush=True
    )

    return {

        "endpoint": endpoint,
        "exercicio": ano,
        "mes": mes,
        "competencia": meta["competencia"],
        "data_posicao": fim.isoformat(),
        "periodo_completo": meta["periodo_completo"],
        "granularidade": meta["granularidade"],
        "registros_bronze": len(registros),
        "registros_silver": tabela.num_rows,
        "duplicatas_preservadas": duplicatas,
        "arquivo_vazio": len(registros) == 0,
        "nulos_monetarios": dict(nulos_monetarios),
        "hash_origem": meta["sha256"],
        "bytes_bronze": arquivo.stat().st_size,
        "bytes_silver": destino.stat().st_size,
        "arquivo_silver": destino.relative_to(ROOT).as_posix(),
        "totais_bronze": {
            k: str(v)
            for k, v in totais_bronze.items()
        },
        "totais_silver": {
            k: str(v)
            for k, v in totais_silver.items()
        },
        "status": "ok"

    }


# ==========================================================
# RECONCILIACAO FINANCEIRA DE 2025
# ==========================================================

def reconciliar_2025(resultados):

    referencias = [

        ("despesas", "valorEmpenhado", "191833420.08"),
        ("despesas", "valorAnulado", "16646010.46"),
        ("despesas", "valorLiquidado", "182131877.29"),
        ("despesas", "valorPago", "180247543.50"),
        ("receitas", "valorArrecadado", "183320864.59"),
        ("despesasOrcadas", "valorOrcado", "265913915.54"),
        ("receitasOrcadas", "valorOrcado", "287708523.87")

    ]

    auditoria = []

    print("\n=== RECONCILIACAO FINANCEIRA 2025 ===")

    for endpoint, campo, referencia in referencias:

        ref = Decimal(referencia)

        itens = [

            r for r in resultados
            if r["endpoint"] == endpoint
            and r["exercicio"] == 2025

        ]

        meses = {r["mes"] for r in itens}

        if meses != set(range(1, 13)):

            print(
                f"[PENDENTE] {endpoint} | "
                f"{campo} | ano incompleto"
            )

            continue

        if ENDPOINTS[endpoint]["granularidade"] == "snapshot":

            itens = [
                r for r in itens
                if r["mes"] == 12
            ]

        calculado = total_decimal(

            Decimal(r["totais_silver"][campo])
            for r in itens

        )

        diferenca = calculado - ref

        status = (
            "OK"
            if diferenca == 0
            else "DIVERGENCIA"
        )

        item = {

            "endpoint": endpoint,
            "campo": campo,
            "referencia": str(ref),
            "calculado": str(calculado),
            "diferenca": str(diferenca),
            "status": status

        }

        auditoria.append(item)

        print(
            f"[{status}] {endpoint:20s} | "
            f"{campo:20s} | "
            f"ref={ref:,.2f} | "
            f"silver={calculado:,.2f} | "
            f"diff={diferenca:,.2f}"
        )

    return auditoria


# ==========================================================
# EXECUCAO PRINCIPAL
# ==========================================================

def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--ano-inicial",
        type=int,
        required=True
    )

    parser.add_argument(
        "--ano-final",
        type=int,
        required=True
    )

    parser.add_argument(
        "--endpoint",
        choices=["todos", *ENDPOINTS],
        default="todos"
    )

    args = parser.parse_args()

    exigir(
        args.ano_inicial <= args.ano_final,
        "Intervalo de anos invalido."
    )

    endpoints = (
        list(ENDPOINTS)
        if args.endpoint == "todos"
        else [args.endpoint]
    )

    arquivos = []

    for endpoint in endpoints:

        pasta = BRONZE / endpoint

        for arquivo in sorted(pasta.glob("*/*.json")):

            ano = int(arquivo.parent.name)

            if args.ano_inicial <= ano <= args.ano_final:

                arquivos.append(
                    (endpoint, arquivo)
                )

    exigir(
        len(arquivos) > 0,
        "Nenhum arquivo Bronze encontrado."
    )

    print("=" * 70)
    print("CIVICA ANALYTICS | SILVER")
    print("=" * 70)

    print("PyArrow:", pa.__version__)
    print("Arquivos encontrados:", len(arquivos))
    print("Requisicoes a API: 0")

    resultados = []

    for endpoint, arquivo in arquivos:

        resultados.append(
            transformar(arquivo, endpoint)
        )

    resumo = defaultdict(
        lambda: {
            "arquivos": 0,
            "registros": 0,
            "duplicatas": 0,
            "vazios": 0,
            "bytes_bronze": 0,
            "bytes_silver": 0
        }
    )

    for item in resultados:

        chave_resumo = (
            item["endpoint"],
            item["exercicio"]
        )

        grupo = resumo[chave_resumo]

        grupo["arquivos"] += 1

        grupo["registros"] += (
            item["registros_silver"]
        )

        grupo["duplicatas"] += (
            item["duplicatas_preservadas"]
        )

        grupo["vazios"] += int(
            item["arquivo_vazio"]
        )

        grupo["bytes_bronze"] += (
            item["bytes_bronze"]
        )

        grupo["bytes_silver"] += (
            item["bytes_silver"]
        )

    print("\n=== INVENTARIO SILVER ===")

    for (endpoint, ano), grupo in sorted(resumo.items()):

        print(
            f"{endpoint:20s} | "
            f"{ano} | "
            f"arquivos={grupo['arquivos']:3d} | "
            f"registros={grupo['registros']:8,d} | "
            f"duplicatas={grupo['duplicatas']:4,d} | "
            f"vazios={grupo['vazios']:2d} | "
            f"MB={grupo['bytes_silver']/1024/1024:.3f}"
        )

    total_bronze = sum(
        r["registros_bronze"]
        for r in resultados
    )

    total_silver = sum(
        r["registros_silver"]
        for r in resultados
    )

    bytes_bronze = sum(
        r["bytes_bronze"]
        for r in resultados
    )

    bytes_silver = sum(
        r["bytes_silver"]
        for r in resultados
    )

    exigir(
        total_bronze == total_silver,
        "Quantidade total divergente."
    )

    reconciliacao = reconciliar_2025(resultados)

    divergencias = [

        item for item in reconciliacao
        if item["status"] != "OK"

    ]

    METADATA.mkdir(
        parents=True,
        exist_ok=True
    )

    manifest = {

        "municipio": MUNICIPIO,
        "arquivos_processados": len(resultados),
        "registros_bronze": total_bronze,
        "registros_silver": total_silver,
        "bytes_bronze": bytes_bronze,
        "bytes_silver": bytes_silver,
        "duplicatas_preservadas": sum(
            r["duplicatas_preservadas"]
            for r in resultados
        ),
        "reconciliacao_2025": reconciliacao,
        "particoes": resultados,
        "status": (
            "revisao_financeira"
            if divergencias
            else "ok"
        )

    }

    destino_manifest = (
        METADATA / "silver_manifest.json"
    )

    tmp_manifest = destino_manifest.with_suffix(".json.tmp")

    tmp_manifest.write_text(
        json.dumps(
            manifest,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    tmp_manifest.replace(destino_manifest)

    print("\n=== RESUMO FINAL SILVER ===")

    print("Arquivos processados:", len(resultados))
    print("Registros Bronze:", total_bronze)
    print("Registros Silver:", total_silver)

    print(
        "Duplicatas preservadas:",
        manifest["duplicatas_preservadas"]
    )

    print(
        "Bronze MB:",
        round(bytes_bronze / 1024 / 1024, 3)
    )

    print(
        "Silver MB:",
        round(bytes_silver / 1024 / 1024, 3)
    )

    print(
        "Reducao armazenamento (%):",
        round(
            (1 - bytes_silver / max(bytes_bronze, 1)) * 100,
            2
        )
    )

    print("Requisicoes a API:", 0)
    print("Registros descartados:", 0)
    print("Manifest:", destino_manifest)

    print("[OK] INTEGRIDADE BRONZE -> SILVER")

    if divergencias:

        print("[ATENCAO] RECONCILIACAO FINANCEIRA PENDENTE")

        return 2

    print("[OK] TRANSFORMACAO SILVER CONCLUIDA")

    return 0


if __name__ == "__main__":

    raise SystemExit(main())