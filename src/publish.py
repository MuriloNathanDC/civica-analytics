import csv
import json
import hashlib
import calendar
import unicodedata

from pathlib import Path
from datetime import date, timedelta
from decimal import Decimal, localcontext
from collections import defaultdict, Counter
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq


# ==========================================================
# 1. CONFIGURACOES
# ==========================================================

ROOT = Path(__file__).resolve().parents[1]

SILVER = ROOT / "data/silver/carambei"
GOLD = ROOT / "data/gold/carambei"
METADATA = ROOT / "metadata"

MANIFEST = METADATA / "silver_manifest.json"

ZERO = Decimal("0.00")

MESES = [
    "Janeiro", "Fevereiro", "Marco",
    "Abril", "Maio", "Junho",
    "Julho", "Agosto", "Setembro",
    "Outubro", "Novembro", "Dezembro"
]

CONFIG = {

    "despesas": {
        "tabela": "fDespesas",
        "dimensoes": [
            "id_unidade",
            "id_fonte_recurso"
        ],
        "valores": [
            "valor_empenhado",
            "valor_anulado",
            "valor_liquidado",
            "valor_pago",
            "valor_retido"
        ],
        "granularidade": "movimentacao"
    },

    "receitas": {
        "tabela": "fReceitas",
        "dimensoes": ["id_conta"],
        "valores": ["valor_arrecadado"],
        "granularidade": "movimentacao"
    },

    "despesaRestos": {
        "tabela": "fRestosPagar",
        "dimensoes": [
            "id_unidade",
            "id_fonte_recurso"
        ],
        "valores": [
            "valor_empenhado",
            "valor_nao_processado_cancelado",
            "valor_nao_processado_inscrito",
            "valor_nao_processado_liquidado",
            "valor_pagar",
            "valor_pago",
            "valor_pago_nao_processado",
            "valor_pago_processado",
            "valor_processado_cancelado",
            "valor_processado_inscrito"
        ],
        "granularidade": "snapshot"
    },

    "despesasOrcadas": {
        "tabela": "fDespesasOrcadas",
        "dimensoes": ["id_unidade"],
        "valores": ["valor_orcado"],
        "granularidade": "snapshot"
    },

    "receitasOrcadas": {
        "tabela": "fReceitasOrcadas",
        "dimensoes": ["id_conta"],
        "valores": ["valor_orcado"],
        "granularidade": "snapshot"
    }

}

DIMENSOES = {
    "dOrgao": {},
    "dUnidade": {},
    "dFonteRecurso": {},
    "dContaReceita": {}
}

VARIANTES = defaultdict(set)


# ==========================================================
# 2. FUNCOES AUXILIARES
# ==========================================================

def exigir(condicao, mensagem):

    if not condicao:
        raise RuntimeError(mensagem)


def serializar(valor):

    return json.dumps(
        valor,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        default=str
    )


def gerar_id(*valores):

    return hashlib.sha256(
        serializar(valores).encode("utf-8")
    ).hexdigest()


def limpar_descricao(valor):

    exigir(
        isinstance(valor, str),
        "Descricao dimensional invalida."
    )

    texto = unicodedata.normalize(
        "NFC",
        valor
    )

    texto = " ".join(texto.split())

    exigir(
        bool(texto),
        "Descricao dimensional vazia."
    )

    return texto


def normalizar(valor):

    texto = limpar_descricao(valor)

    texto = unicodedata.normalize(
        "NFKD", texto
    )

    texto = "".join(
        c for c in texto
        if not unicodedata.combining(c)
    )

    return texto.casefold()


def somar(valores):

    with localcontext() as ctx:

        ctx.prec = 50

        return sum(
            (v for v in valores if v is not None),
            ZERO
        )


def snake_case(nome):

    return "".join(
        "_" + c.lower()
        if c.isupper()
        else c
        for c in nome
    )


def registrar_dimensao(
    nome,
    chave_original,
    atributos,
    contexto=None
):

    exigir(
        chave_original is not None,
        f"Chave nula em {nome}"
    )

    atributos_limpos = {
        k: limpar_descricao(v)
        for k, v in atributos.items()
    }

    assinatura = tuple(
        (k, normalizar(v))
        for k, v in sorted(
            atributos_limpos.items()
        )
    )

    identificador = gerar_id(
        nome,
        chave_original,
        assinatura,
        contexto
    )

    VARIANTES[
        (nome, chave_original)
    ].add(identificador)

    dimensao = DIMENSOES[nome]

    if identificador not in dimensao:

        dimensao[identificador] = {

            "id": identificador,
            "chave_original": chave_original,
            **atributos_limpos

        }

    else:

        # Escolha textual deterministica entre
        # variantes equivalentes apos normalizacao.

        for campo, valor in atributos_limpos.items():

            anterior = dimensao[identificador][campo]

            if valor < anterior:

                dimensao[identificador][campo] = valor

    return identificador


# ==========================================================
# 3. CONSTRUCAO DAS DIMENSOES
# ==========================================================

def obter_chaves(linha):

    resultado = {}

    ano = linha["exercicio"]

    municipio = linha["municipio"]

    if "id_orgao" in linha:

        id_orgao = registrar_dimensao(

            "dOrgao",
            linha["id_orgao"],

            {
                "orgao_descricao":
                    linha["orgao_descricao"]
            }

        )

        orgao = DIMENSOES["dOrgao"][id_orgao]

        orgao.update({

            "municipio": municipio,
            "exercicio": ano,
            "orgao_codigo": linha["orgao_codigo"]

        })

        resultado["id_orgao"] = id_orgao

    if "id_unidade" in linha:

        id_unidade = registrar_dimensao(

            "dUnidade",
            linha["id_unidade"],

            {
                "unidade_descricao":
                    linha["unidade_descricao"]
            },

            contexto=resultado["id_orgao"]

        )

        unidade = DIMENSOES["dUnidade"][id_unidade]

        unidade.update({

            "municipio": municipio,
            "exercicio": ano,
            "id_orgao": resultado["id_orgao"],
            "orgao_codigo": linha["orgao_codigo"],
            "unidade_codigo": linha["unidade_codigo"]

        })

        resultado["id_unidade"] = id_unidade

    if "id_fonte_recurso" in linha:

        id_fonte = registrar_dimensao(

            "dFonteRecurso",
            linha["id_fonte_recurso"],

            {
                "fonte_recurso_descricao":
                    linha["fonte_recurso_descricao"]
            }

        )

        fonte = DIMENSOES["dFonteRecurso"][id_fonte]

        fonte.update({

            "municipio": municipio,
            "exercicio": ano,
            "fonte_recurso": linha["fonte_recurso"]

        })

        resultado["id_fonte_recurso"] = id_fonte

    if "id_conta" in linha:

        id_conta = registrar_dimensao(

            "dContaReceita",
            linha["id_conta"],

            {
                "conta_descricao":
                    linha["conta_descricao"]
            }

        )

        conta = DIMENSOES["dContaReceita"][id_conta]

        conta.update({

            "municipio": municipio,
            "exercicio": ano,
            "conta_codigo": linha["conta_codigo"]

        })

        resultado["id_conta"] = id_conta

    return resultado


# ==========================================================
# 4. TRANSFORMACAO DAS FATOS
# ==========================================================

def processar_particao(particao):

    endpoint = particao["endpoint"]

    config = CONFIG[endpoint]

    arquivo = ROOT / particao["arquivo_silver"]

    exigir(
        arquivo.is_file(),
        f"Parquet ausente: {arquivo.name}"
    )

    parquet = pq.ParquetFile(arquivo)

    metadados = parquet.schema_arrow.metadata or {}

    exigir(

        metadados.get(b"hash_origem", b"").decode()
        == particao["hash_origem"],

        f"Hash de origem divergente: {arquivo.name}"

    )

    # Apenas campos necessarios para a Gold.
    # CPF, CNPJ e nome de credor nao sao carregados.

    colunas = {

        "municipio",
        "exercicio",
        "competencia",
        "data_posicao",
        "periodo_completo",
        "granularidade",
        "id_registro"

    }

    colunas.update(config["valores"])

    campos_dimensionais = {

        "id_orgao",
        "id_unidade",
        "id_fonte_recurso",
        "id_conta",
        "orgao_codigo",
        "orgao_descricao",
        "unidade_codigo",
        "unidade_descricao",
        "fonte_recurso",
        "fonte_recurso_descricao",
        "conta_codigo",
        "conta_descricao"

    }

    colunas.update(

        campos_dimensionais.intersection(
            parquet.schema_arrow.names
        )

    )

    tabela = parquet.read(
        columns=sorted(colunas)
    )

    exigir(

        tabela.num_rows
        == particao["registros_silver"],

        "Quantidade Silver divergente."

    )

    grupos = {}

    ids = set()

    for linha in tabela.to_pylist():

        exigir(
            linha["id_registro"] is not None,
            "ID Silver nulo."
        )

        exigir(
            linha["id_registro"] not in ids,
            "ID Silver duplicado."
        )

        ids.add(linha["id_registro"])

        exigir(

            linha["competencia"].strftime("%Y-%m")
            == particao["competencia"]
            and linha["data_posicao"].isoformat()
            == particao["data_posicao"]
            and linha["granularidade"]
            == config["granularidade"],

            "Metadados da linha divergentes."

        )

        chaves = obter_chaves(linha)

        dimensoes = {

            campo: chaves[campo]

            for campo in config["dimensoes"]

        }

        chave = (

            linha["municipio"],
            linha["competencia"],
            linha["data_posicao"],
            *dimensoes.values()

        )

        if chave not in grupos:

            grupos[chave] = {

                "id_fato": gerar_id(
                    endpoint, chave
                ),

                "municipio": linha["municipio"],
                "exercicio": linha["exercicio"],
                "competencia": linha["competencia"],
                "data_posicao": linha["data_posicao"],
                "periodo_completo":
                    linha["periodo_completo"],
                "granularidade":
                    linha["granularidade"],

                **dimensoes,

                "registros_origem": 0,

                "_valores": {
                    campo: []
                    for campo in config["valores"]
                }

            }

        grupo = grupos[chave]

        grupo["registros_origem"] += 1

        for campo in config["valores"]:

            grupo["_valores"][campo].append(
                linha[campo]
            )

    resultado = []

    for grupo in grupos.values():

        valores = grupo.pop("_valores")

        for campo, numeros in valores.items():

            validos = [
                v for v in numeros
                if v is not None
            ]

            grupo[campo] = (

                somar(validos)
                if validos
                else None

            )

            grupo[f"nulos_{campo}"] = (
                len(numeros) - len(validos)
            )

        resultado.append(grupo)

    exigir(

        sum(
            r["registros_origem"]
            for r in resultado
        ) == tabela.num_rows,

        "Registros de origem nao preservados."

    )

    # Conciliacao de todos os valores monetarios.

    for campo, total_silver in (
        particao["totais_silver"].items()
    ):

        nome = snake_case(campo)

        calculado = somar(

            r[nome] for r in resultado

        )

        exigir(

            calculado == Decimal(total_silver),

            f"Divergencia monetaria: "
            f"{endpoint} {nome} "
            f"{particao['competencia']}"

        )

        nulos_gold = sum(

            r[f"nulos_{nome}"]
            for r in resultado

        )

        exigir(

            nulos_gold
            == particao["nulos_monetarios"].get(
                campo, 0
            ),

            "Nulos monetarios divergentes."

        )

    qualidade = {

        "endpoint": endpoint,
        "exercicio": particao["exercicio"],
        "competencia":
            particao["competencia"] + "-01",

        "data_posicao":
            particao["data_posicao"],

        "periodo_completo":
            particao["periodo_completo"],

        "granularidade":
            config["granularidade"],

        "registros_origem":
            tabela.num_rows,

        "registros_gold":
            len(resultado),

        "duplicatas_origem":
            particao["duplicatas_preservadas"],

        "arquivo_vazio":
            particao["arquivo_vazio"],

        "status": (

            "SEM_REGISTROS_NA_ORIGEM"
            if tabela.num_rows == 0
            else "VALIDADO"

        )

    }

    print(

        f"[OK] {endpoint:20s} | "
        f"{particao['competencia']} | "
        f"Silver={tabela.num_rows:5d} | "
        f"Gold={len(resultado):5d} | "
        f"totais=OK",

        flush=True

    )

    return resultado, qualidade


# ==========================================================
# 5. DIMENSAO CALENDARIO
# ==========================================================

def criar_calendario(ano_inicial, ano_final):

    atual = date(ano_inicial, 1, 1)

    fim = date(ano_final, 12, 31)

    resultado = []

    while atual <= fim:

        mes = atual.month

        resultado.append({

            "data": atual.isoformat(),
            "ano": atual.year,
            "mes": mes,
            "mes_nome": MESES[mes - 1],
            "mes_abreviado": MESES[mes - 1][:3],
            "ano_mes": atual.year * 100 + mes,

            "ano_mes_texto":
                atual.strftime("%Y-%m"),

            "trimestre": (mes - 1) // 3 + 1,

            "semestre": (
                1 if mes <= 6 else 2
            ),

            "inicio_mes":
                atual.replace(day=1).isoformat(),

            "fim_mes":
                atual.replace(

                    day=calendar.monthrange(
                        atual.year, mes
                    )[1]

                ).isoformat(),

            "dia": atual.day,

            "dia_semana":
                atual.weekday() + 1

        })

        atual += timedelta(days=1)

    return resultado


# ==========================================================
# 6. INTEGRIDADE REFERENCIAL
# ==========================================================

def validar_relacionamentos(fatos, calendario):

    mapa = {

        "id_unidade": "dUnidade",

        "id_fonte_recurso":
            "dFonteRecurso",

        "id_conta": "dContaReceita"

    }

    datas = {
        r["data"] for r in calendario
    }

    for nome, linhas in fatos.items():

        ids = set()

        for linha in linhas:

            exigir(

                linha["id_fato"] not in ids,

                f"Fato duplicada: {nome}"

            )

            ids.add(linha["id_fato"])

            exigir(

                str(linha["competencia"]) in datas
                and str(linha["data_posicao"]) in datas,

                "Data fora da dimensao calendario."

            )

            for campo, dimensao in mapa.items():

                if campo not in linha:
                    continue

                exigir(

                    linha[campo]
                    in DIMENSOES[dimensao],

                    f"Chave orfa: {nome} {campo}"

                )

    for unidade in DIMENSOES["dUnidade"].values():

        exigir(

            unidade["id_orgao"]
            in DIMENSOES["dOrgao"],

            "Unidade sem orgao correspondente."

        )

    print("[OK] INTEGRIDADE REFERENCIAL")


# ==========================================================
# 7. EXPORTACAO CSV
# ==========================================================

def salvar_csv(pasta, nome, linhas):

    exigir(
        bool(linhas),
        f"Tabela sem linhas: {nome}"
    )

    campos = list(linhas[0])

    proibidos = {

        "cpf",
        "cnpj",
        "cpf_cnpj_credor",
        "nome_credor",
        "matricula",
        "id_registro",
        "arquivo_origem"

    }

    exigir(

        not proibidos.intersection(campos),

        "Coluna privada encontrada na Gold."

    )

    caminho = pasta / f"{nome}.csv"

    with caminho.open(

        "w",
        encoding="utf-8-sig",
        newline=""

    ) as arquivo:

        writer = csv.DictWriter(

            arquivo,
            fieldnames=campos,
            delimiter=","

        )

        writer.writeheader()

        writer.writerows(linhas)

    with caminho.open(

        encoding="utf-8-sig",
        newline=""

    ) as arquivo:

        leitura = list(
            csv.DictReader(arquivo)
        )

    exigir(

        len(leitura) == len(linhas),

        "Quantidade CSV divergente."

    )

    # Verificar os valores escritos e relidos,
    # inclusive os campos monetarios.

    for original, exportado in zip(

        linhas, leitura

    ):

        for campo in campos:

            esperado = (

                ""
                if original[campo] is None
                else str(original[campo])

            )

            exigir(

                exportado[campo] == esperado,

                f"CSV divergente: {nome} {campo}"

            )

    return {

        "tabela": nome,
        "registros": len(linhas),
        "bytes": caminho.stat().st_size,

        "sha256": hashlib.sha256(
            caminho.read_bytes()
        ).hexdigest()

    }


# ==========================================================
# 8. EXECUCAO PRINCIPAL
# ==========================================================

def main():

    manifest = json.loads(

        MANIFEST.read_text(
            encoding="utf-8"
        )

    )

    exigir(

        manifest["status"] == "ok",

        "Silver nao aprovada."

    )

    referencias = manifest["reconciliacao_2025"]

    exigir(

        len(referencias) == 7
        and all(
            r["status"] == "OK"
            for r in referencias
        ),

        "Conciliacao de 2025 incompleta."

    )

    particoes = manifest["particoes"]

    exigir(

        len(particoes)
        == manifest["arquivos_processados"],

        "Manifest inconsistente."

    )

    chaves_particoes = {

        (r["endpoint"], r["competencia"])

        for r in particoes

    }

    exigir(

        len(chaves_particoes) == len(particoes),

        "Particoes repetidas."

    )

    fatos = {

        config["tabela"]: []

        for config in CONFIG.values()

    }

    qualidade = []

    print("=" * 70)

    print("CIVICA ANALYTICS | GOLD")

    print("=" * 70)

    print("Particoes:", len(particoes))

    print("Requisicoes a API: 0")

    for particao in particoes:

        exigir(

            particao["status"] == "ok",

            "Particao Silver nao aprovada."

        )

        registros, auditoria = (
            processar_particao(particao)
        )

        nome = CONFIG[
            particao["endpoint"]
        ]["tabela"]

        fatos[nome].extend(registros)

        qualidade.append(auditoria)

    total_origem = sum(

        linha["registros_origem"]

        for linhas in fatos.values()

        for linha in linhas

    )

    exigir(

        total_origem
        == manifest["registros_silver"],

        "Total de origem divergente."

    )

    anos = [

        p["exercicio"]

        for p in particoes

    ]

    calendario = criar_calendario(

        min(anos), max(anos)

    )

    # Dimensao unidade denormalizada para
    # facilitar o modelo estrela no Power BI.

    for unidade in DIMENSOES["dUnidade"].values():

        orgao = DIMENSOES["dOrgao"][
            unidade["id_orgao"]
        ]

        unidade["orgao_descricao"] = (
            orgao["orgao_descricao"]
        )

    validar_relacionamentos(

        fatos, calendario

    )

    tabelas = {

        "dCalendario": calendario,

        **{

            nome: list(registros.values())

            for nome, registros
            in DIMENSOES.items()

        },

        **fatos,

        "fQualidadeDados": qualidade

    }

    print("\n=== CONCILIACAO GOLD 2025 ===")

    for referencia in referencias:

        endpoint = referencia["endpoint"]

        config = CONFIG[endpoint]

        nome = config["tabela"]

        campo = snake_case(
            referencia["campo"]
        )

        linhas = [

            r for r in fatos[nome]

            if r["exercicio"] == 2025

        ]

        if config["granularidade"] == "snapshot":

            linhas = [

                r for r in linhas

                if r["competencia"].month == 12

            ]

        calculado = somar(

            r[campo] for r in linhas

        )

        esperado = Decimal(
            referencia["referencia"]
        )

        exigir(

            calculado == esperado,

            f"Conciliacao Gold divergente: "
            f"{nome} {campo}"

        )

        print(

            f"[OK] {nome} | {campo} | "
            f"{calculado:,.2f}"

        )

    conflitos = []

    for (nome, chave), variantes in (
        VARIANTES.items()
    ):

        if len(variantes) > 1:

            conflitos.append({

                "dimensao": nome,
                "chave_original": chave,
                "variantes": len(variantes)

            })

    GOLD.mkdir(
        parents=True,
        exist_ok=True
    )

    METADATA.mkdir(
        parents=True,
        exist_ok=True
    )

    inventario = []

    # Todas as tabelas sao validadas em pasta
    # temporaria antes de substituir os CSVs.

    with TemporaryDirectory(

        prefix="gold_",
        dir=GOLD.parent

    ) as temporario:

        pasta = Path(temporario)

        for nome, linhas in tabelas.items():

            item = salvar_csv(
                pasta, nome, linhas
            )

            inventario.append(item)

        for item in inventario:

            nome = item["tabela"] + ".csv"

            (pasta / nome).replace(
                GOLD / nome
            )

    resultado = {

        "status": "ok",

        "particoes": len(particoes),

        "registros_silver": total_origem,

        "registros_gold_fatos": sum(

            len(linhas)
            for linhas in fatos.values()

        ),

        "conflitos_preservados": conflitos,

        "tabelas": inventario,

        "requisicoes_api": 0

    }

    destino = METADATA / "gold_manifest.json"

    tmp = destino.with_suffix(".json.tmp")

    tmp.write_text(

        json.dumps(
            resultado,
            ensure_ascii=False,
            indent=2
        ),

        encoding="utf-8"

    )

    tmp.replace(destino)

    print("\n=== INVENTARIO GOLD ===")

    for item in inventario:

        print(

            f"{item['tabela']:22s} | "
            f"{item['registros']:8,d} linhas"

        )

    print("\n=== CONFLITOS PRESERVADOS ===")

    for conflito in conflitos:

        print(serializar(conflito))

    print("\n=== RESUMO FINAL ===")

    print("Registros de origem:", total_origem)

    print(

        "Registros Gold:",

        resultado["registros_gold_fatos"]

    )

    print("Tabelas geradas:", len(inventario))

    print(

        "Chaves com variantes:",

        len(conflitos)

    )

    print("Conciliacao financeira: 7/7")

    print("Chaves orfas: 0")

    print("Requisicoes API: 0")

    print("Bronze e Silver alteradas: 0")

    print("[OK] GOLD VALIDADA")

    return 0


if __name__ == "__main__":

    raise SystemExit(main())