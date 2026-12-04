import argparse
import hashlib
import json
import time

from collections import Counter
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import requests


ROOT = Path(__file__).resolve().parents[1]

URL = (
    "https://carambei.atende.net"
    "/api/transparencia-pessoal-funcionarios"
)

BRONZE = (
    ROOT / "data" / "bronze" / "carambei"
    / "pessoal" / "funcionarios"
)

TZ = ZoneInfo("America/Sao_Paulo")

INTERVALO = 10
TIMEOUT = 120
TENTATIVAS = 6

CAMPOS_ESPERADOS = {
    "entidade",
    "matricula",
    "nome",
    "cpf",
    "situacao",
    "admissao",
    "regime",
    "classificacao",
    "formaInvestidura",
    "centroCusto",
    "localTrabalho",
    "cargo",
    "funcao",
    "nivel",
    "salarioBase",
    "horario",
    "horasMensais",
    "horasSemanais"
}

CAMPOS_EXCLUIDOS = {
    "nome",
    "cpf"
}

CAMPOS_BRONZE = (
    CAMPOS_ESPERADOS - CAMPOS_EXCLUIDOS
)


def exigir(condicao, mensagem):

    if not condicao:
        raise RuntimeError(mensagem)


def texto(valor):

    if valor is None:
        return ""

    return str(valor).strip()


def hash_registros(registros):

    conteudo = json.dumps(
        registros,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False
    )

    return hashlib.sha256(
        conteudo.encode("utf-8")
    ).hexdigest()


def validar_registros(registros):

    exigir(
        isinstance(registros, list),
        "Lista de registros invalida."
    )

    exigir(
        len(registros) > 0,
        "Extracao vazia."
    )

    chaves = []

    for registro in registros:

        exigir(
            isinstance(registro, dict),
            "Registro invalido."
        )

        exigir(
            set(registro) == CAMPOS_BRONZE,
            "Schema Bronze divergente."
        )

        entidade = texto(
            registro.get("entidade")
        )

        matricula = texto(
            registro.get("matricula")
        )

        exigir(
            entidade and matricula,
            "Chave funcional incompleta."
        )

        chaves.append(
            (entidade, matricula)
        )

    contagem = Counter(chaves)

    exigir(
        len(contagem) == len(registros),
        "Duplicidade de entidade e matricula."
    )


def espera_retry(resposta):

    valor = resposta.headers.get(
        "Retry-After", ""
    )

    if valor.isdigit():
        return max(65, int(valor))

    if valor:

        try:

            data = parsedate_to_datetime(valor)

            if data.tzinfo is None:
                data = data.replace(
                    tzinfo=timezone.utc
                )

            segundos = (
                data - datetime.now(timezone.utc)
            ).total_seconds()

            return max(65, segundos)

        except (ValueError, TypeError):
            pass

    return 65


class ClientePessoal:

    def __init__(self):

        self.sessao = requests.Session()

        self.sessao.headers.update({
            "Accept": "application/json",
            "User-Agent": "CivicaAnalytics/0.1"
        })

        self.ultima_requisicao = None
        self.requisicoes = 0

    def controlar_intervalo(self):

        if self.ultima_requisicao is not None:

            espera = INTERVALO - (
                time.monotonic()
                - self.ultima_requisicao
            )

            if espera > 0:
                time.sleep(espera)

        self.ultima_requisicao = time.monotonic()

    def consultar(self, pagina):

        for tentativa in range(1, TENTATIVAS + 1):

            self.controlar_intervalo()

            self.requisicoes += 1

            try:

                resposta = self.sessao.get(
                    URL,
                    params={
                        "pagina": pagina
                    },
                    timeout=TIMEOUT
                )

            except requests.exceptions.SSLError:
                raise

            except (
                requests.ConnectionError,
                requests.Timeout
            ):

                if tentativa == TENTATIVAS:
                    raise

                print(
                    "[RETRY] Falha de conexao",
                    "| pagina:", pagina,
                    "| tentativa:", tentativa
                )

                time.sleep(65)
                continue

            if resposta.status_code in (
                429, 500, 502, 503, 504
            ):

                if tentativa == TENTATIVAS:
                    resposta.raise_for_status()

                espera = espera_retry(resposta)

                print(
                    "[RETRY] HTTP",
                    resposta.status_code,
                    "| pagina:", pagina
                )

                time.sleep(espera)
                continue

            resposta.raise_for_status()

            dados = resposta.json()

            exigir(
                isinstance(dados, dict),
                "Resposta inesperada."
            )

            exigir(
                int(dados["paginaAtual"]) == pagina,
                "Pagina divergente."
            )

            registros = dados["registros"]

            exigir(
                isinstance(registros, list),
                "Registros invalidos."
            )

            minimizados = []

            for registro in registros:

                exigir(
                    isinstance(registro, dict),
                    "Registro invalido."
                )

                exigir(
                    set(registro) == CAMPOS_ESPERADOS,
                    "Alteracao no schema da API."
                )

                minimizados.append({
                    campo: valor
                    for campo, valor in registro.items()
                    if campo in CAMPOS_BRONZE
                })

            return {
                "paginaAtual": pagina,
                "totalPaginas": int(
                    dados["totalPaginas"]
                ),
                "totalRegistros": int(
                    dados["totalRegistros"]
                ),
                "registros": minimizados
            }

        raise RuntimeError(
            "Tentativas esgotadas."
        )


def validar_snapshot(arquivo):

    dados = json.loads(
        arquivo.read_text(encoding="utf-8")
    )

    metadata = dados["metadata"]
    registros = dados["registros"]

    exigir(
        metadata["status"] == "ok",
        "Snapshot nao validado."
    )

    exigir(
        metadata["endpoint"] == "funcionarios",
        "Endpoint divergente."
    )

    exigir(
        metadata["data_referencia"] == arquivo.stem,
        "Data de referencia divergente."
    )

    exigir(
        len(registros) == metadata["quantidade"],
        "Contagem divergente."
    )

    exigir(
        hash_registros(registros) == metadata["sha256"],
        "SHA256 divergente."
    )

    validar_registros(registros)

    return dados


def extrair(forcar=False):

    inicio = datetime.now(TZ)

    hoje = inicio.date()

    destino = (
        BRONZE / str(hoje.year)
        / f"{hoje.isoformat()}.json"
    )

    if destino.exists() and not forcar:

        dados = validar_snapshot(destino)

        print("[OK] Snapshot existente validado")
        print("Registros:", dados["metadata"]["quantidade"])
        print("Requisicoes API: 0")

        return

    cliente = ClientePessoal()

    registros = []
    paginas = []

    try:

        primeira = cliente.consultar(1)

        total_paginas = primeira["totalPaginas"]
        total_registros = primeira["totalRegistros"]

        exigir(
            1 <= total_paginas <= 1000,
            "Paginacao inesperada."
        )

        for pagina in range(1, total_paginas + 1):

            dados = (
                primeira
                if pagina == 1
                else cliente.consultar(pagina)
            )

            exigir(
                dados["totalPaginas"] == total_paginas,
                "Quantidade de paginas alterada."
            )

            exigir(
                dados["totalRegistros"] == total_registros,
                "Quantidade de registros alterada."
            )

            lote = dados["registros"]

            exigir(
                len(lote) > 0,
                "Pagina inesperadamente vazia."
            )

            registros.extend(lote)

            paginas.append({
                "pagina": pagina,
                "quantidade": len(lote),
                "sha256": hash_registros(lote)
            })

            print(
                f"[OK] Pagina {pagina}/{total_paginas}",
                "| registros:", len(lote),
                "| acumulado:", len(registros),
                flush=True
            )

    finally:

        cliente.sessao.close()

    exigir(
        len(registros) == total_registros,
        "Contagem final divergente."
    )

    validar_registros(registros)

    documento = {
        "metadata": {
            "municipio": "Carambei",
            "endpoint": "funcionarios",
            "data_referencia": hoje.isoformat(),
            "inicio_extracao": inicio.isoformat(),
            "fim_extracao": datetime.now(TZ).isoformat(),
            "granularidade": "snapshot_diario",
            "escopo": "consulta_padrao_api",
            "total_paginas": total_paginas,
            "quantidade": len(registros),
            "requisicoes_api": cliente.requisicoes,
            "campos_excluidos": sorted(
                CAMPOS_EXCLUIDOS
            ),
            "sha256": hash_registros(registros),
            "status": "ok",
            "paginas": paginas
        },
        "registros": registros
    }

    destino.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    temporario = destino.with_suffix(
        ".json.tmp"
    )

    try:

        temporario.write_text(
            json.dumps(
                documento,
                ensure_ascii=False,
                indent=2,
                allow_nan=False
            ),
            encoding="utf-8"
        )

        leitura = json.loads(
            temporario.read_text(
                encoding="utf-8"
            )
        )

        exigir(
            leitura == documento,
            "Falha na gravacao."
        )

        temporario.replace(destino)

    finally:

        if temporario.exists():
            temporario.unlink()

    validar_snapshot(destino)

    print("\n=== RESULTADO FINAL ===")

    print("Registros:", len(registros))
    print("Paginas:", total_paginas)
    print("Requisicoes API:", cliente.requisicoes)
    print("SHA256:", documento["metadata"]["sha256"])
    print("Arquivo:", destino.relative_to(ROOT))

    print("[OK] BRONZE PESSOAL VALIDADA")
    print("[OK] ENTIDADE E MATRICULA UNICAS")
    print("[OK] NOMES E CPFS NAO ARMAZENADOS")
    print("[OK] CONTABILIDADE PRESERVADA")


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--forcar",
        action="store_true",
        help="Atualizar snapshot da data atual."
    )

    args = parser.parse_args()

    extrair(forcar=args.forcar)


if __name__ == "__main__":
    main()