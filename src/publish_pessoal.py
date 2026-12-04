import csv
import hashlib
import json

from pathlib import Path
from collections import defaultdict, Counter
from datetime import date
from decimal import Decimal
from statistics import median

import pyarrow.parquet as pq


ROOT = Path(__file__).resolve().parents[1]

GOLD = (
    ROOT / "data" / "gold"
    / "carambei" / "pessoal"
)

MANIFEST_SILVER = (
    ROOT / "metadata"
    / "silver_pessoal_manifest.json"
)

MANIFEST_GOLD = (
    GOLD / "gold_pessoal_manifest.json"
)

DIMENSOES = {
    "dCargo": "cargo",
    "dEntidade": "entidade",
    "dRegime": "regime",
    "dCentroCusto": "centro_custo",
    "dSituacaoFuncional": "situacao",
    "dFaixaSalarial": "faixa_salarial"
}

DIM_KEYS = {
    "dCargo": "id_cargo",
    "dEntidade": "id_entidade",
    "dRegime": "id_regime",
    "dCentroCusto": "id_centro_custo",
    "dSituacaoFuncional": "id_situacao",
    "dFaixaSalarial": "id_faixa_salarial"
}

CHAVES = list(DIM_KEYS.values())

PROIBIDOS = {
    "nome",
    "cpf",
    "matricula",
    "horario",
    "data_admissao",
    "hash_origem"
}


def exigir(condicao, mensagem):

    if not condicao:
        raise RuntimeError(mensagem)


def hash_arquivo(arquivo):

    return hashlib.sha256(
        arquivo.read_bytes()
    ).hexdigest()


def chave(*valores):

    conteudo = json.dumps(
        valores,
        ensure_ascii=False,
        separators=(",", ":")
    )

    return hashlib.sha256(
        conteudo.encode("utf-8")
    ).hexdigest()


def texto(valor):

    if valor is None:
        return "Nao informado"

    valor = str(valor).strip()

    return valor or "Nao informado"


def total(valores):

    return sum(
        (
            v for v in valores
            if v is not None
        ),
        Decimal("0.00")
    )


def criar_dimensoes(linhas):

    dimensoes = {}

    for nome, campo in DIMENSOES.items():

        membros = {}

        for linha in linhas:

            valor = texto(linha[campo])

            # Centro de custo depende da entidade.

            contexto = (
                texto(linha["entidade"])
                if nome == "dCentroCusto"
                else "Carambei"
            )

            identificador = chave(
                nome,
                contexto,
                valor
            )

            membro = {
                "id": identificador,
                campo: valor
            }

            if nome == "dCentroCusto":

                membro["entidade"] = contexto

            if nome == "dFaixaSalarial":

                membro["faixa_salarial_ordem"] = (
                    linha["faixa_salarial_ordem"]
                )

            if identificador in membros:

                exigir(
                    membros[identificador] == membro,
                    "Conflito dimensional."
                )

            membros[identificador] = membro

            linha[DIM_KEYS[nome]] = identificador

        dimensoes[nome] = sorted(
            membros.values(),
            key=lambda r: r["id"]
        )

    return dimensoes


def agregar_quadro(linhas):

    grupos = defaultdict(list)

    for linha in linhas:

        grupo = (
            linha["data_referencia"].isoformat(),
            *[linha[c] for c in CHAVES]
        )

        grupos[grupo].append(linha)

    fatos = []

    for grupo, registros in sorted(grupos.items()):

        salarios = [
            r["salario_base"]
            for r in registros
            if r["salario_base"] is not None
        ]

        dias = [
            r["tempo_servico_dias"]
            for r in registros
            if r["tempo_servico_dias"] is not None
        ]

        minutos_mensais = [
            r["minutos_mensais"]
            for r in registros
            if r["minutos_mensais"] is not None
        ]

        minutos_semanais = [
            r["minutos_semanais"]
            for r in registros
            if r["minutos_semanais"] is not None
        ]

        fato = {
            "id_fato": chave(*grupo),
            "data_referencia": grupo[0],
            "municipio": "Carambei",
            "granularidade": "snapshot_diario",
            **dict(zip(CHAVES, grupo[1:])),

            "qtd_vinculos": len(registros),

            "qtd_salarios_validos": len(salarios),

            "qtd_salarios_zerados": sum(
                s == 0 for s in salarios
            ),

            "qtd_salarios_ausentes": (
                len(registros) - len(salarios)
            ),

            "valor_salario_base_total": (
                total(salarios)
                if salarios else None
            ),

            "total_minutos_mensais": (
                sum(minutos_mensais)
                if minutos_mensais else None
            ),

            "qtd_jornadas_mensais_validas": (
                len(minutos_mensais)
            ),

            "total_minutos_semanais": (
                sum(minutos_semanais)
                if minutos_semanais else None
            ),

            "qtd_jornadas_semanais_validas": (
                len(minutos_semanais)
            ),

            "total_tempo_servico_dias": (
                sum(dias)
                if dias else None
            ),

            "qtd_admissoes_validas": len(dias)
        }

        fatos.append(fato)

    return fatos


def criar_resumo(linhas, snapshot):

    salarios = [
        r["salario_base"]
        for r in linhas
        if r["salario_base"] is not None
    ]

    situacoes = Counter(
        texto(r["situacao"]).casefold()
        for r in linhas
    )

    return {
        "data_referencia": snapshot["data_referencia"],
        "municipio": "Carambei",

        "qtd_vinculos": len(linhas),

        "qtd_trabalhando": situacoes["trabalhando"],

        "qtd_afastados": situacoes["afastado"],

        "qtd_salarios_validos": len(salarios),

        "qtd_salarios_zerados": sum(
            s == 0 for s in salarios
        ),

        "valor_salario_base_total": (
            total(salarios)
            if salarios else None
        ),

        "valor_salario_base_medio": (
            round(total(salarios) / len(salarios), 2)
            if salarios else None
        ),

        "valor_salario_base_mediana": (
            median(salarios)
            if salarios else None
        ),

        "valor_salario_base_minimo": (
            min(salarios)
            if salarios else None
        ),

        "valor_salario_base_maximo": (
            max(salarios)
            if salarios else None
        ),

        "qtd_cargos": len({
            r["cargo"] for r in linhas
            if r["cargo"] is not None
        }),

        "qtd_entidades": len({
            r["entidade"] for r in linhas
            if r["entidade"] is not None
        }),

        "qtd_regimes": len({
            r["regime"] for r in linhas
            if r["regime"] is not None
        })
    }


def criar_qualidade(snapshot):

    return {
        "data_referencia": snapshot["data_referencia"],
        "registros_bronze": snapshot["registros_bronze"],
        "registros_silver": snapshot["registros_silver"],
        "qtd_salarios_ausentes": snapshot["salarios_ausentes"],
        "qtd_salarios_zerados": snapshot["salarios_zerados"],
        "qtd_local_trabalho_ausente": (
            snapshot["nulos_por_coluna"].get(
                "local_trabalho", 0
            )
        ),
        "qtd_classificacao_ausente": (
            snapshot["nulos_por_coluna"].get(
                "classificacao", 0
            )
        ),
        "qtd_jornada_semanal_ausente": (
            snapshot["nulos_por_coluna"].get(
                "horas_semanais", 0
            )
        ),
        "status": "VALIDADO"
    }


def escrever_csv(nome, linhas):

    exigir(
        len(linhas) > 0,
        "Tabela vazia: " + nome
    )

    campos = list(linhas[0].keys())

    exigir(
        not PROIBIDOS.intersection(campos),
        "Campo privado na Gold."
    )

    destino = GOLD / f"{nome}.csv"

    temporario = destino.with_suffix(".csv.tmp")

    try:

        with temporario.open(
            "w",
            encoding="utf-8-sig",
            newline=""
        ) as arquivo:

            writer = csv.DictWriter(
                arquivo,
                fieldnames=campos
            )

            writer.writeheader()
            writer.writerows(linhas)

        with temporario.open(
            encoding="utf-8-sig",
            newline=""
        ) as arquivo:

            leitura = list(csv.DictReader(arquivo))

        esperado = [
            {
                campo: (
                    "" if r[campo] is None
                    else str(r[campo])
                )
                for campo in campos
            }
            for r in linhas
        ]

        exigir(
            leitura == esperado,
            "Conteudo CSV divergente."
        )

        temporario.replace(destino)

    finally:

        if temporario.exists():
            temporario.unlink()

    print(
        "[OK]", nome,
        "| registros:", len(linhas)
    )

    return {
        "tabela": nome,
        "registros": len(linhas),
        "bytes": destino.stat().st_size,
        "sha256": hash_arquivo(destino)
    }


def main():

    print("=== CIVICA ANALYTICS - GOLD PESSOAL ===")

    manifest = json.loads(
        MANIFEST_SILVER.read_text(
            encoding="utf-8"
        )
    )

    exigir(
        manifest["status"] == "ok",
        "Silver nao validada."
    )

    snapshots = manifest["snapshots"]

    exigir(
        len(snapshots) > 0,
        "Nenhum snapshot encontrado."
    )

    linhas = []
    resumos = []
    qualidade = []
    referencias = set()

    for snapshot in snapshots:

        exigir(
            snapshot["status"] == "ok",
            "Snapshot invalido."
        )

        referencia = date.fromisoformat(
            snapshot["data_referencia"]
        )

        exigir(
            referencia not in referencias,
            "Snapshot duplicado."
        )

        referencias.add(referencia)

        arquivo = (
            ROOT / snapshot["arquivo_silver"]
        )

        exigir(
            hash_arquivo(arquivo)
            == snapshot["sha256_parquet"],
            "Hash Silver divergente."
        )

        registros = pq.ParquetFile(
            arquivo
        ).read().to_pylist()

        exigir(
            len(registros)
            == snapshot["registros_silver"],
            "Contagem Silver divergente."
        )

        exigir(
            all(
                r["data_referencia"] == referencia
                for r in registros
            ),
            "Data de referencia divergente."
        )

        exigir(
            len({
                (r["entidade"], r["matricula"])
                for r in registros
            }) == len(registros),
            "Duplicidade de vinculo."
        )

        salarios = total(
            r["salario_base"]
            for r in registros
        )

        exigir(
            salarios == Decimal(
                snapshot["soma_salarios_base"]
            ),
            "Total salarial divergente."
        )

        linhas.extend(registros)

        resumos.append(
            criar_resumo(registros, snapshot)
        )

        qualidade.append(
            criar_qualidade(snapshot)
        )

    exigir(
        len(linhas) == manifest["registros_silver"],
        "Total consolidado divergente."
    )

    dimensoes = criar_dimensoes(linhas)

    fatos = agregar_quadro(linhas)

    # Validar integridade referencial

    for nome, membros in dimensoes.items():

        ids = {m["id"] for m in membros}

        exigir(
            len(ids) == len(membros),
            "Chave dimensional duplicada."
        )

        exigir(
            all(
                r[DIM_KEYS[nome]] in ids
                for r in fatos
            ),
            "Chave orfa."
        )

    print("\n=== RECONCILIACAO POR SNAPSHOT ===")

    for resumo in resumos:

        referencia = resumo["data_referencia"]

        grupos = [
            f for f in fatos
            if f["data_referencia"] == referencia
        ]

        vinculos = sum(
            f["qtd_vinculos"]
            for f in grupos
        )

        salarios = total(
            f["valor_salario_base_total"]
            for f in grupos
        )

        exigir(
            vinculos == resumo["qtd_vinculos"],
            "Quantidade de vinculos divergente."
        )

        exigir(
            salarios == (
                resumo["valor_salario_base_total"]
                or Decimal("0.00")
            ),
            "Total salarial Gold divergente."
        )

        exigir(
            sum(
                f["qtd_salarios_zerados"]
                for f in grupos
            ) == resumo["qtd_salarios_zerados"],
            "Salarios zerados divergentes."
        )

        exigir(
            sum(
                f["qtd_salarios_validos"]
                for f in grupos
            ) == resumo["qtd_salarios_validos"],
            "Salarios validos divergentes."
        )

        print(
            "[OK]", referencia,
            "| vinculos:", vinculos,
            "| salarios-base:", salarios
        )

    pequenos = sum(
        f["qtd_vinculos"] < 5
        for f in fatos
    )

    print("\n=== REVISAO DE PRIVACIDADE ===")

    print(
        "Grupos com menos de 5 vinculos:",
        pequenos
    )

    print(
        "Classificacao: ANALITICO LOCAL RESTRITO"
    )

    GOLD.mkdir(
        parents=True,
        exist_ok=True
    )

    # Manifesto escrito somente ao final.

    tabelas = {
        **dimensoes,
        "fQuadroFuncional": fatos,
        "fResumoPessoal": resumos,
        "fQualidadePessoal": qualidade
    }

    print("\n=== GERACAO DOS CSVs ===")

    inventario = []

    for nome, registros in tabelas.items():

        inventario.append(
            escrever_csv(nome, registros)
        )

    resultado = {
        "status": "ok",
        "municipio": "Carambei",
        "dominio": "pessoal",
        "classificacao": "local_restrito",
        "publicacao_aberta_autorizada": False,
        "snapshots": len(snapshots),
        "registros_silver": len(linhas),
        "registros_quadro_funcional": len(fatos),
        "grupos_menores_que_5": pequenos,
        "requisicoes_api": 0,
        "tabelas": inventario
    }

    temporario = MANIFEST_GOLD.with_suffix(
        ".json.tmp"
    )

    temporario.write_text(
        json.dumps(
            resultado,
            ensure_ascii=False,
            indent=2
        ),
        encoding="utf-8"
    )

    temporario.replace(MANIFEST_GOLD)

    for tabela in inventario:

        arquivo = (
            GOLD / f'{tabela["tabela"]}.csv'
        )

        exigir(
            hash_arquivo(arquivo) == tabela["sha256"],
            "Hash Gold divergente."
        )

    print("\n=== RESULTADO FINAL ===")

    print("Snapshots:", len(snapshots))
    print("Vinculos Silver:", len(linhas))
    print("Linhas fato Gold:", len(fatos))
    print("Tabelas Gold:", len(inventario))

    print(
        "Total linhas Gold:",
        sum(
            t["registros"]
            for t in inventario
        )
    )

    print("[OK] GOLD PESSOAL VALIDADA")
    print("[OK] SALARIOS RECONCILIADOS")
    print("[OK] VINCULOS PRESERVADOS")
    print("[OK] NENHUMA CHAVE ORFA")
    print("[OK] NENHUMA CONSULTA API")
    print("[OK] CONTABILIDADE PRESERVADA")
    print("[OK] USO LOCAL RESTRITO")


if __name__ == "__main__":
    main()