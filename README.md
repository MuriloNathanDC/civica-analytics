# Civica Analytics

![Python](https://img.shields.io/badge/Python-3.12-blue)
![Power BI](https://img.shields.io/badge/Power_BI-Analytics-F2C811)
![Architecture](https://img.shields.io/badge/Architecture-Medallion-6366F1)

## Sobre o projeto

Projeto independente de engenharia e analise de dados publicos municipais.

Municipio piloto: Carambei - Parana, Brasil.

Sem vinculo oficial com a Prefeitura.

## Arquitetura

```mermaid
flowchart LR
    A[API REST] --> B[Bronze JSON]
    B --> C[Silver Parquet]
    C --> D[Gold CSV]
    D --> E[Power BI]
```

## Resultados da carga inicial

| Indicador | Resultado |
|---|---:|
| Endpoints integrados | 5 |
| Particoes Bronze | 120 |
| Particoes Silver | 120 |
| Registros de origem | 35.134 |
| Registros nas fatos financeiras Gold | 9.867 |
| Tabelas Gold | 11 |
| Conciliacoes financeiras | 7/7 |
| Chaves orfas | 0 |

Periodo: 2025 e 2026 parcial.

## Tecnologias

- Python
- REST API
- PyArrow
- Apache Parquet
- JSON
- YAML
- Git e GitHub
- Power BI e DAX (planejados)

## Estrutura

- config: configuracao dos endpoints.
- src: scripts de extracao, transformacao e publicacao.
- data/gold: fatos e dimensoes.
- metadata: manifestos de auditoria.

## Qualidade dos dados

- Validacao SHA256.
- Conciliacao financeira.
- Integridade referencial.
- Controle de checkpoints.
- Preservacao de variantes dimensionais.

## Roadmap

- [x] Integracao com API
- [x] Camada Bronze
- [x] Camada Silver
- [x] Camada Gold
- [x] Validacao financeira
- [x] Backup local
- [ ] Versionamento remoto
- [ ] Integracao de pessoal
- [ ] Automacao do pipeline
- [ ] GitHub Actions
- [ ] Power BI
- [ ] Publicacao do dashboard

## Fonte dos dados

https://carambei.atende.net/

## Privacidade

Bronze e Silver permanecem fora do repositorio.
A publicacao aberta depende de revisao de privacidade.

## Autor

Murilo

Data Analytics | Business Intelligence | Data Engineering
