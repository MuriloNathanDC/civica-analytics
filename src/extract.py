import sys
import argparse
import calendar
import hashlib
import json
import logging
import time
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo
from email.utils import parsedate_to_datetime

import requests
import yaml

ROOT = Path(__file__).resolve().parents[1]

CONFIG = yaml.safe_load(
    (ROOT / "config/endpoints.yaml")
    .read_text(encoding="utf-8-sig")
)

API = CONFIG["api"]
ENDPOINTS = CONFIG["endpoints"]
BRONZE = ROOT / "data/bronze/carambei"
LOGS = ROOT / "logs"

TZ = ZoneInfo("America/Sao_Paulo")
HOJE = datetime.now(TZ).date()

LOGS.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(
            LOGS / "extract.log",
            encoding="utf-8"
        )
    ]
)

log = logging.getLogger("civica")

session = requests.Session()

session.headers.update({
    "Accept": "application/json",
    "User-Agent": "CivicaAnalytics/0.1"
})

ultima_requisicao = 0.0


def adicionar_mes(data, quantidade=1):
    total = data.year * 12 + data.month - 1 + quantidade
    ano, mes = divmod(total, 12)
    return date(ano, mes + 1, 1)


def ultimo_dia(data):
    return date(
        data.year,
        data.month,
        calendar.monthrange(data.year, data.month)[1]
    )


def gerar_periodos(inicio, fim):
    atual = inicio.replace(day=1)

    while atual <= fim:
        yield atual, min(ultimo_dia(atual), fim)
        atual = adicionar_mes(atual)


def hash_registros(registros):
    texto = json.dumps(
        registros,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False
    )

    return hashlib.sha256(
        texto.encode("utf-8")
    ).hexdigest()


def destino(endpoint, inicio):
    return (
        BRONZE / endpoint / str(inicio.year)
        / f"{inicio:%Y-%m}.json"
    )


def checkpoint_valido(path, endpoint, inicio, fim):
    try:
        dados = json.loads(
            path.read_text(encoding="utf-8")
        )

        meta = dados["metadata"]
        registros = dados["registros"]

        return (
            meta["status"] == "ok"
            and meta["endpoint"] == endpoint
            and meta["data_inicial"] == inicio.isoformat()
            and meta["data_final"] == fim.isoformat()
            and isinstance(registros, list)
            and all(isinstance(r, dict) for r in registros)
            and meta["quantidade"] == len(registros)
            and meta["sha256"] == hash_registros(registros)
        )

    except (OSError, ValueError, KeyError, TypeError):
        return False


def salvar(path, dados):
    path.parent.mkdir(parents=True, exist_ok=True)

    tmp = path.with_suffix(".json.tmp")

    tmp.write_text(
        json.dumps(
            dados,
            ensure_ascii=False,
            indent=2,
            allow_nan=False
        ),
        encoding="utf-8"
    )

    tmp.replace(path)


def controlar_intervalo():
    global ultima_requisicao

    espera = API["intervalo"] - (
        time.monotonic() - ultima_requisicao
    )

    if espera > 0:
        time.sleep(espera)

    ultima_requisicao = time.monotonic()


def espera_servidor(resposta):
    espera = API["espera_retry"]
    valor = resposta.headers.get("Retry-After")

    if valor:
        try:
            segundos = int(valor)
        except ValueError:
            try:
                segundos = (
                    parsedate_to_datetime(valor)
                    - datetime.now(TZ)
                ).total_seconds()
            except (ValueError, TypeError):
                segundos = 0

        espera = max(espera, segundos)

    return espera


def consultar(endpoint, inicio, fim):
    url = (
        f"{API['base_url']}/{endpoint}"
        f"?dataInicial={inicio:%d/%m/%Y}"
        f"&dataFinal={fim:%d/%m/%Y}"
    )

    erro = "Falha desconhecida"

    for tentativa in range(1, API["tentativas"] + 1):
        controlar_intervalo()
        espera = API["espera_retry"]

        try:
            resposta = session.get(
                url,
                timeout=(15, API["timeout"])
            )

            if resposta.status_code in (
                429, 500, 502, 503, 504
            ):
                erro = f"HTTP {resposta.status_code}"
                espera = espera_servidor(resposta)

            else:
                resposta.raise_for_status()

                dados = resposta.json()

                if not isinstance(dados, dict):
                    raise RuntimeError("JSON inesperado")

                if str(dados.get("status")).lower() != "ok":
                    raise RuntimeError("API retornou status invalido")

                registros = dados.get("retorno")

                if not isinstance(registros, list):
                    raise RuntimeError("Campo retorno invalido")

                if not all(
                    isinstance(r, dict) for r in registros
                ):
                    raise RuntimeError("Estrutura invalida")

                return registros

        except requests.exceptions.SSLError:
            raise

        except (
            requests.ConnectionError,
            requests.Timeout
        ) as exc:
            erro = type(exc).__name__

        if tentativa < API["tentativas"]:
            log.warning(
                "%s | tentativa %s | %s | retry em %ss",
                endpoint, tentativa, erro, espera
            )

            time.sleep(espera)

    raise RuntimeError(
        f"Limite de tentativas atingido: {erro}"
    )


def extrair(endpoint, inicio, fim, forcar):
    path = destino(endpoint, inicio)

    if not forcar and checkpoint_valido(
        path, endpoint, inicio, fim
    ):
        return "CHECKPOINT", 0

    registros = consultar(endpoint, inicio, fim)

    dados = {
        "metadata": {
            "municipio": "Carambei",
            "endpoint": endpoint,
            "exercicio": inicio.year,
            "mes": inicio.month,
            "competencia": f"{inicio:%Y-%m}",
            "data_inicial": inicio.isoformat(),
            "data_final": fim.isoformat(),
            "periodo_completo": fim == ultimo_dia(inicio),
            "granularidade": ENDPOINTS[endpoint]["granularidade"],
            "extraido_em": datetime.now(TZ).isoformat(),
            "quantidade": len(registros),
            "sha256": hash_registros(registros),
            "status": "ok"
        },
        "registros": registros
    }

    salvar(path, dados)

    return "EXTRAIDO", len(registros)


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--modo",
        choices=["teste", "historico", "incremental"],
        default="teste"
    )

    parser.add_argument(
        "--endpoint",
        choices=["todos", *ENDPOINTS],
        default="todos"
    )

    parser.add_argument("--ano-inicial", type=int)
    parser.add_argument("--ano-final", type=int)
    parser.add_argument("--forcar", action="store_true")
    parser.add_argument("--dry-run", action="store_true")

    args = parser.parse_args()

    endpoints = (
        list(ENDPOINTS)
        if args.endpoint == "todos"
        else [args.endpoint]
    )

    plano = []

    for endpoint in endpoints:
        minimo = ENDPOINTS[endpoint]["ano_inicial"]

        if args.modo == "teste":
            inicio = date(2025, 11, 1)
            fim = date(2025, 11, 30)

        elif args.modo == "incremental":
            inicio = adicionar_mes(
                HOJE.replace(day=1),
                -(CONFIG["incremental"]["meses"] - 1)
            )
            fim = HOJE

        else:
            inicio = date(
                args.ano_inicial or minimo, 1, 1
            )

            fim = min(
                date(args.ano_final or HOJE.year, 12, 31),
                HOJE
            )

        inicio = max(inicio, date(minimo, 1, 1))

        for ini, final in gerar_periodos(inicio, fim):
            plano.append((endpoint, ini, final))

    total = len(plano)

    if not total:
        parser.error("Nenhum periodo valido")

    print("\n" + "=" * 60)
    print("CIVICA ANALYTICS | BRONZE")
    print("=" * 60)
    print("Modo:", args.modo)
    print("Periodos:", total)
    print("Simulacao:", args.dry_run)

    extraidos = 0
    preservados = 0
    registros = 0
    inicio_execucao = time.monotonic()

    try:
        for i, (ep, ini, fim) in enumerate(plano, 1):

            if args.dry_run:
                print(f"[PLANO] {ep} | {ini} ate {fim}")
                continue

            status, qtd = extrair(
                ep,
                ini,
                fim,
                args.forcar or args.modo == "incremental"
            )

            if status == "EXTRAIDO":
                extraidos += 1
                registros += qtd
            else:
                preservados += 1

            log.info(
                "[%s/%s] %s | %s | %s | novos registros: %s",
                i, total, ep, ini.strftime("%Y-%m"),
                status, qtd
            )

    except KeyboardInterrupt:
        log.warning("Interrompido. Checkpoints preservados.")
        return 130

    except Exception as exc:
        log.error("Carga interrompida: %s", exc)
        return 1

    print("\n=== RESUMO ===")
    print("Planejados:", total)
    print("Extraidos:", extraidos)
    print("Preservados:", preservados)
    print("Novos registros:", registros)
    print("Duracao:", round(time.monotonic() - inicio_execucao, 2))

    if args.dry_run:
        print("[OK] Nenhuma requisicao realizada.")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
