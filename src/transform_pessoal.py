import json
import hashlib
import re

from pathlib import Path
from datetime import date, datetime
from decimal import Decimal
from collections import Counter
from statistics import median

import pyarrow as pa
import pyarrow.parquet as pq

from extract_pessoal import (
    BRONZE,
    validar_snapshot,
    hash_registros
)


ROOT = Path(__file__).resolve().parents[1]

SILVER = (
    ROOT / "data" / "silver" / "carambei"
    / "pessoal" / "funcionarios"
)

MANIFEST = (
    ROOT / "metadata"
    / "silver_pessoal_manifest.json"
)

MOEDA = pa.decimal128(20, 2)
HORAS = pa.decimal128(12, 4)

CAMPOS_TEXTO = {
    "entidade": "entidade",
    "matricula": "matricula",
    "cargo": "cargo",
    "funcao": "funcao",
    "regime": "regime",
    "situacao": "situacao",
    "classificacao": "classificacao",
    "formaInvestidura": "forma_investidura",
    "centroCusto": "centro_custo",
    "localTrabalho": "local_trabalho",
    "nivel": "nivel",
    "horario": "horario"
}

SCHEMA = pa.schema([
    ("municipio", pa.string()),
    ("data_referencia", pa.date32()),
    ("granularidade", pa.string()),

    *[
        (campo, pa.string())
        for campo in CAMPOS_TEXTO.values()
    ],

    ("data_admissao", pa.date32()),
    ("ano_admissao", pa.int32()),
    ("tempo_servico_dias", pa.int32()),
    ("tempo_servico_anos", pa.int32()),

    ("salario_base", MOEDA),
    ("salario_zerado", pa.bool_()),
    ("faixa_salarial", pa.string()),
    ("faixa_salarial_ordem", pa.int32()),

    ("horas_mensais", HORAS),
    ("horas_semanais", HORAS),
    ("minutos_mensais", pa.int32()),
    ("minutos_semanais", pa.int32()),

    ("hash_origem", pa.string())
])


def exigir(condicao, mensagem):

    if not condicao:
        raise RuntimeError(mensagem)


def texto(valor):

    if valor is None:
        return None

    resultado = str(valor).strip()

    return resultado or None


def moeda(valor):

    valor = texto(valor)

    if valor is None:
        return None

    valor = valor.replace("R$", "").strip()

    if re.fullmatch(
        r"-?\d{1,3}(?:\.\d{3})*,\d{2}", valor
    ) or re.fullmatch(
        r"-?\d+,\d{2}", valor
    ):

        valor = valor.replace(".", "").replace(",", ".")

    elif not re.fullmatch(
        r"-?\d+(?:\.\d{1,2})?", valor
    ):

        raise ValueError("Formato monetario invalido.")

    numero = Decimal(valor)

    exigir(
        numero.is_finite(),
        "Salario nao finito."
    )

    exigir(
        numero >= 0,
        "Salario negativo."
    )

    exigir(
        numero < Decimal("1000000000000000000"),
        "Salario excede precisao."
    )

    return numero.quantize(
        Decimal("0.01")
    )


def converter_data(valor):

    valor = texto(valor)

    if valor is None:
        return None

    for formato in (
        "%d/%m/%Y",
        "%Y-%m-%d"
    ):

        try:

            return datetime.strptime(
                valor,
                formato
            ).date()

        except ValueError:
            pass

    raise ValueError("Data de admissao invalida.")


def converter_jornada(valor):

    valor = texto(valor)

    if valor is None:
        return None, None

    correspondencia = re.fullmatch(
        r"(\d{1,4}):([0-5]\d)",
        valor
    )

    exigir(
        correspondencia is not None,
        "Formato de jornada inesperado."
    )

    horas = int(correspondencia.group(1))
    minutos = int(correspondencia.group(2))

    total_minutos = horas * 60 + minutos

    decimal = (
        Decimal(total_minutos)
        / Decimal(60)
    ).quantize(
        Decimal("0.0001")
    )

    return decimal, total_minutos


def faixa_salarial(valor):

    if valor is None:
        return "Nao informado", 7

    if valor == 0:
        return "Zerado", 1

    if valor <= 2000:
        return "Ate 2.000", 2

    if valor <= 4000:
        return "2.000 a 4.000", 3

    if valor <= 6000:
        return "4.000 a 6.000", 4

    if valor <= 10000:
        return "6.000 a 10.000", 5

    return "Acima de 10.000", 6


def anos_completos(inicio, final):

    anos = final.year - inicio.year

    if (
        final.month,
        final.day
    ) < (
        inicio.month,
        inicio.day
    ):

        anos -= 1

    return anos


def transformar(registro, referencia, hash_origem):

    linha = {
        "municipio": "Carambei",
        "data_referencia": referencia,
        "granularidade": "snapshot_diario"
    }

    for original, destino in CAMPOS_TEXTO.items():

        linha[destino] = texto(
            registro.get(original)
        )

    admissao = converter_data(
        registro.get("admissao")
    )

    if admissao is not None:

        exigir(
            admissao <= referencia,
            "Admissao posterior ao snapshot."
        )

    salario = moeda(
        registro.get("salarioBase")
    )

    faixa, ordem = faixa_salarial(
        salario
    )

    horas_mensais, minutos_mensais = (
        converter_jornada(
            registro.get("horasMensais")
        )
    )

    horas_semanais, minutos_semanais = (
        converter_jornada(
            registro.get("horasSemanais")
        )
    )

    linha.update({

        "data_admissao": admissao,

        "ano_admissao": (
            admissao.year
            if admissao else None
        ),

        "tempo_servico_dias": (
            (referencia - admissao).days
            if admissao else None
        ),

        "tempo_servico_anos": (
            anos_completos(admissao, referencia)
            if admissao else None
        ),

        "salario_base": salario,

        "salario_zerado": (
            salario == 0
            if salario is not None else None
        ),

        "faixa_salarial": faixa,
        "faixa_salarial_ordem": ordem,

        "horas_mensais": horas_mensais,
        "horas_semanais": horas_semanais,

        "minutos_mensais": minutos_mensais,
        "minutos_semanais": minutos_semanais,

        "hash_origem": hash_origem
    })

    return linha


def hash_arquivo(arquivo):

    return hashlib.sha256(
        arquivo.read_bytes()
    ).hexdigest()


def processar(arquivo):

    documento = validar_snapshot(arquivo)

    metadata = documento["metadata"]
    registros = documento["registros"]

    referencia = date.fromisoformat(
        metadata["data_referencia"]
    )

    # Validar a integridade de cada pagina

    paginas = metadata["paginas"]

    exigir(
        len(paginas) == metadata["total_paginas"],
        "Quantidade de paginas divergente."
    )

    posicao = 0

    for numero, pagina in enumerate(
        paginas, start=1
    ):

        exigir(
            pagina["pagina"] == numero,
            "Ordem das paginas divergente."
        )

        quantidade = pagina["quantidade"]

        exigir(
            quantidade > 0,
            "Pagina sem registros."
        )

        lote = registros[
            posicao:posicao + quantidade
        ]

        exigir(
            len(lote) == quantidade,
            "Contagem de pagina divergente."
        )

        exigir(
            hash_registros(lote)
            == pagina["sha256"],
            "Hash de pagina divergente."
        )

        posicao += quantidade

    exigir(
        posicao == len(registros),
        "Contagem de paginas divergente."
    )

    linhas = []

    for numero, registro in enumerate(
        registros, start=1
    ):

        try:

            linha = transformar(
                registro,
                referencia,
                metadata["sha256"]
            )

        except Exception as erro:

            raise RuntimeError(
                f"Falha na linha {numero}: "
                f"{type(erro).__name__}"
            ) from None

        linhas.append(linha)

    tabela = pa.Table.from_pylist(
        linhas,
        schema=SCHEMA
    )

    exigir(
        tabela.num_rows == len(registros),
        "Contagem Silver divergente."
    )

    chaves = {

        (
            linha["entidade"],
            linha["matricula"]
        )

        for linha in linhas
    }

    exigir(
        len(chaves) == len(linhas),
        "Duplicidade na Silver."
    )

    salarios_origem = [
        moeda(r["salarioBase"])
        for r in registros
    ]

    salarios_silver = (
        tabela["salario_base"].to_pylist()
    )

    exigir(
        salarios_origem == salarios_silver,
        "Salarios divergentes."
    )

    salarios = [
        v for v in salarios_silver
        if v is not None
    ]

    destino = (
        SILVER / str(referencia.year)
        / f"{referencia.isoformat()}.parquet"
    )

    destino.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    temporario = destino.with_suffix(
        ".parquet.tmp"
    )

    try:

        pq.write_table(
            tabela,
            temporario,
            compression="zstd"
        )

        leitura = pq.ParquetFile(
            temporario
        ).read()

        exigir(
            leitura.schema.equals(
                tabela.schema
            ),
            "Schema Parquet divergente."
        )

        exigir(
            leitura.equals(tabela),
            "Conteudo Parquet divergente."
        )

        temporario.replace(destino)

    finally:

        if temporario.exists():
            temporario.unlink()

    faixas = Counter(
        linha["faixa_salarial"]
        for linha in linhas
    )

    nulos = {

        campo: tabela[campo].null_count

        for campo in tabela.column_names

        if tabela[campo].null_count > 0
    }

    total_salarios = sum(
        salarios,
        Decimal("0.00")
    )

    resumo = {

        "data_referencia": referencia.isoformat(),

        "registros_bronze": len(registros),
        "registros_silver": tabela.num_rows,

        "vinculos_distintos": len(chaves),

        "salarios_validos": len(salarios),

        "salarios_zerados": sum(
            v == 0 for v in salarios
        ),

        "salarios_ausentes": (
            tabela.num_rows - len(salarios)
        ),

        "soma_salarios_base": str(
            total_salarios
        ),

        "media_salarios_base": (
            str(round(
                total_salarios / len(salarios), 2
            ))
            if salarios else None
        ),

        "mediana_salarios_base": (
            str(median(salarios))
            if salarios else None
        ),

        "faixas_salariais": dict(faixas),

        "nulos_por_coluna": nulos,

        "bytes_bronze": arquivo.stat().st_size,

        "bytes_silver": destino.stat().st_size,

        "hash_origem": metadata["sha256"],

        "sha256_parquet": hash_arquivo(destino),

        "arquivo_silver": (
            destino.relative_to(ROOT).as_posix()
        ),

        "status": "ok"
    }

    print(
        "[OK]", referencia,
        "| registros:", tabela.num_rows,
        "| salarios-base:", total_salarios
    )

    print(
        "Media salarial:",
        resumo["media_salarios_base"]
    )

    print(
        "Mediana salarial:",
        resumo["mediana_salarios_base"]
    )

    print(
        "Salarios zerados:",
        resumo["salarios_zerados"]
    )

    print(
        "Arquivo:",
        resumo["arquivo_silver"]
    )

    return resumo


def main():

    print("=== CIVICA ANALYTICS - SILVER PESSOAL ===")

    arquivos = sorted(
        BRONZE.glob("*/*.json")
    )

    exigir(
        len(arquivos) > 0,
        "Nenhum snapshot Bronze encontrado."
    )

    resultados = []

    for arquivo in arquivos:

        resultados.append(
            processar(arquivo)
        )

    total_bronze = sum(
        r["registros_bronze"]
        for r in resultados
    )

    total_silver = sum(
        r["registros_silver"]
        for r in resultados
    )

    exigir(
        total_bronze == total_silver,
        "Contagem consolidada divergente."
    )

    bytes_bronze = sum(
        r["bytes_bronze"]
        for r in resultados
    )

    bytes_silver = sum(
        r["bytes_silver"]
        for r in resultados
    )

    manifest = {

        "municipio": "Carambei",
        "dominio": "pessoal",

        "snapshots_processados": len(resultados),

        "registros_bronze": total_bronze,
        "registros_silver": total_silver,

        "bytes_bronze": bytes_bronze,
        "bytes_silver": bytes_silver,

        "requisicoes_api": 0,

        "snapshots": resultados,

        "status": "ok"
    }

    MANIFEST.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    temporario = MANIFEST.with_suffix(
        ".json.tmp"
    )

    temporario.write_text(
        json.dumps(
            manifest,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    temporario.replace(MANIFEST)

    print("\n=== PERFIL DO SNAPSHOT MAIS RECENTE ===")

    ultimo = resultados[-1]

    for campo, quantidade in (
        ultimo["nulos_por_coluna"].items()
    ):

        print(
            "Nulos:",
            campo,
            quantidade
        )

    print("\n=== RESULTADO FINAL ===")

    print("Snapshots:", len(resultados))
    print("Registros Bronze:", total_bronze)
    print("Registros Silver:", total_silver)
    print("Colunas Silver:", len(SCHEMA))
    print("Bytes Bronze:", bytes_bronze)
    print("Bytes Silver:", bytes_silver)

    print(
        "Reducao de armazenamento:",
        round(
            (1 - bytes_silver / bytes_bronze)
            * 100,
            2
        ),
        "%"
    )

    print(
        "Manifest:",
        MANIFEST.relative_to(ROOT)
    )

    print("[OK] SILVER PESSOAL VALIDADA")
    print("[OK] SALARIOS RECONCILIADOS")
    print("[OK] PARQUET VALIDADO")
    print("[OK] NOMES E CPFS AUSENTES DO SCHEMA")
    print("[OK] NENHUMA CONSULTA API")
    print("[OK] CONTABILIDADE PRESERVADA")


if __name__ == "__main__":
    main()