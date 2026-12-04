#!/usr/bin/env python3
"""
Script diário de precificação (one-shot, pronto para Docker + cron):
- Consulta instâncias/taxas no BD preferencialmente via HTTP (GET {API_BASE_URL}/agente/instancias),
  com fallback opcional para conexão direta ao MySQL quando configurada.
- Em nuvem (AWS_BUCKET_GOLD configurado): lista e lê diretamente do Bucket Gold em RAM
  (sem baixar arquivos para o disco), lê <empresa>/alertas.json para apurar downtime
  (Tipo_alerta == POSSIVEL_DOWNTIME, sem fallback pelo Gold quando alertas.json não existe),
  calcula Valor_Por_Instancia (janela 24h descontando downtime) e Prejuizo_downtime
  (usando média das últimas 10 ou menos capturas de rede_established), e grava no próprio
  Bucket Gold o arquivo diário de precificação por empresa e o histórico consolidado.
- Em execução local (--local ou sem AWS_BUCKET_GOLD): lê de DIR_GOLD (com fallback para
  DIR_SILVER apenas para métricas/hardware) e grava em DIR_GOLD_COSTS (igual a DIR_GOLD).
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import sys
import traceback
import urllib.error
import urllib.request
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path

try:
    from zoneinfo import ZoneInfo
except ImportError:
    ZoneInfo = None

try:
    from dotenv import load_dotenv
except ImportError:
    load_dotenv = None

SCRIPT_DIR = Path(__file__).resolve().parent
if load_dotenv is not None:
    load_dotenv(SCRIPT_DIR / ".env")

DIR_BASE = Path(os.getenv("TRACKCOMMERCE_DIR")) if os.getenv("TRACKCOMMERCE_DIR") else (SCRIPT_DIR / "track-commerce")
DIR_SILVER = DIR_BASE / "silver"
DIR_GOLD = DIR_BASE / "gold"
DIR_GOLD_COSTS = DIR_GOLD
CACHE_FILE = SCRIPT_DIR / ".pricing_cache.json"
RATES_FILE = SCRIPT_DIR / "instance_rates.json"  # compatibilidade local

# Config / constantes
HOURS_PER_MONTH = 730.0
JANELA_DIARIA_HORAS = 24.0
JANELA_DIARIA_MINUTOS = JANELA_DIARIA_HORAS * 60.0
QTD_CAPTURAS_MEDIA_ESTABLISHED = 10
DEFAULT_VALUE_PER_ESTABLISHED = float(os.getenv("DEFAULT_VALUE_PER_ESTABLISHED", "0.001"))  # USD por connection-minute
DEFAULT_CRITICAL_FACTOR = float(os.getenv("DEFAULT_CRITICAL_FACTOR", "1.0"))
FALLBACK_PER_VCPU_HOUR = float(os.getenv("FALLBACK_PER_VCPU_HOUR", "0.02"))
FALLBACK_PER_GB_RAM_HOUR = float(os.getenv("FALLBACK_PER_GB_RAM_HOUR", "0.005"))
FALLBACK_PER_GB_DISK_MONTH = float(os.getenv("FALLBACK_PER_GB_DISK_MONTH", "0.01"))

# Integração HTTP com API Express (MySQL em instância separada)
API_BASE_URL = os.getenv("API_BASE_URL", "").strip().rstrip("/")
API_INTERNAL_KEY = os.getenv("API_INTERNAL_KEY", "").strip()
API_TIMEOUT_S = float(os.getenv("API_TIMEOUT_S", "8"))

AWS_BUCKET_GOLD = os.getenv("AWS_BUCKET_GOLD", "").strip()
GOLD_PREFIX = os.getenv("GOLD_PREFIX", "").strip().strip("/")
AWS_REGION = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION") or "us-east-1"
AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID", "").strip()
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "").strip()
AWS_SESSION_TOKEN = os.getenv("AWS_SESSION_TOKEN", "").strip()

PREFIXOS_SEM_EMPRESA = {"", "sem_empresa", "none", "null", "nan", "undefined"}
FORMATO_TS = "%Y-%m-%d %H:%M:%S"

# Mapeamento region_code -> location name usado pela AWS Pricing API
REGION_TO_LOCATION = {
    "us-east-1": "US East (N. Virginia)",
    "us-east-2": "US East (Ohio)",
    "us-west-1": "US West (N. California)",
    "us-west-2": "US West (Oregon)",
    "eu-west-1": "EU (Ireland)",
    "eu-west-2": "EU (London)",
    "eu-central-1": "EU (Frankfurt)",
    "sa-east-1": "South America (Sao Paulo)",
    "ap-southeast-1": "Asia Pacific (Singapore)",
    "ap-southeast-2": "Asia Pacific (Sydney)",
    "ap-northeast-1": "Asia Pacific (Tokyo)",
}

try:
    import boto3
    from botocore.exceptions import BotoCoreError, ClientError
except Exception:
    boto3 = None
    BotoCoreError = Exception
    ClientError = Exception

try:
    import mysql.connector as mysql_connector
except Exception:
    mysql_connector = None

_cliente_s3_cache = None
_cliente_pricing_cache = None


def agora_brasilia() -> datetime:
    """Retorna data/hora atual sempre no fuso horário de Brasília (America/Sao_Paulo, UTC-3)."""
    if ZoneInfo is not None:
        try:
            return datetime.now(ZoneInfo("America/Sao_Paulo")).replace(tzinfo=None)
        except Exception:
            pass
    fuso_brt = timezone(timedelta(hours=-3))
    return datetime.now(timezone.utc).astimezone(fuso_brt).replace(tzinfo=None)


def obter_cliente_s3():
    """Cria/reaproveita cliente S3 em memória usando credenciais explícitas ou IAM Role."""
    global _cliente_s3_cache
    if not boto3:
        return None
    if _cliente_s3_cache is not None:
        return _cliente_s3_cache

    if AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY:
        _cliente_s3_cache = boto3.client(
            "s3",
            aws_access_key_id=AWS_ACCESS_KEY_ID,
            aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
            aws_session_token=AWS_SESSION_TOKEN or None,
            region_name=AWS_REGION,
        )
    else:
        _cliente_s3_cache = boto3.client("s3", region_name=AWS_REGION)
    return _cliente_s3_cache


def obter_cliente_pricing():
    """Cria/reaproveita cliente AWS Price List API (us-east-1) com credenciais explícitas ou IAM Role."""
    global _cliente_pricing_cache
    if not boto3:
        return None
    if _cliente_pricing_cache is not None:
        return _cliente_pricing_cache

    if AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY:
        _cliente_pricing_cache = boto3.client(
            "pricing",
            aws_access_key_id=AWS_ACCESS_KEY_ID,
            aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
            aws_session_token=AWS_SESSION_TOKEN or None,
            region_name="us-east-1",
        )
    else:
        _cliente_pricing_cache = boto3.client("pricing", region_name="us-east-1")
    return _cliente_pricing_cache


def load_cache(use_disk: bool = True) -> dict:
    if not use_disk or not CACHE_FILE.exists():
        return {}
    try:
        return json.loads(CACHE_FILE.read_text(encoding="utf-8"))
    except Exception:
        return {}


def save_cache(cache: dict, use_disk: bool = True):
    if not use_disk:
        return
    try:
        CACHE_FILE.write_text(json.dumps(cache, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception:
        pass


def _normalizar_os_pricing(operating_system: str | None) -> str:
    texto = (operating_system or "").strip().lower()
    if texto.startswith("win"):
        return "Windows"
    return "Linux"


def _normalizar_tenancy_pricing(tenancy: str | None) -> str:
    texto = (tenancy or "").strip().lower()
    if texto == "dedicated":
        return "Dedicated"
    if texto == "host":
        return "Host"
    return "Shared"


def _normalizar_sw_pricing(preinstalled_sw: str | None) -> str:
    texto = (preinstalled_sw or "").strip()
    return texto if texto else "NA"


def pricing_lookup(
    instance_type: str,
    region_code: str,
    cache: dict,
    operating_system: str | None = None,
    tenancy: str | None = None,
    preinstalled_sw: str | None = None,
    license_model: str | None = None,
    vcpus: int | None = None,
    ram_gb: float | None = None,
    disk_gb: float | None = None,
    use_disk_cache: bool = True,
) -> dict:
    """
    Obtém preço horário via AWS Price List API com cache em memória (e opcionalmente em disco);
    retorna dict com keys: hourly (float) e basis ('aws_pricing_api'|'parametric_estimate'|'cache').
    """
    os_val = _normalizar_os_pricing(operating_system)
    tenancy_val = _normalizar_tenancy_pricing(tenancy)
    sw_val = _normalizar_sw_pricing(preinstalled_sw)
    lic_val = (license_model or "").strip() or "No License required"

    key = f"{instance_type}||{region_code}||{os_val}||{tenancy_val}||{sw_val}||{lic_val}"
    if key in cache:
        return {"hourly": cache[key].get("hourly"), "basis": cache[key].get("basis", "cache")}

    price_hourly = None
    basis = "parametric_estimate"
    client = obter_cliente_pricing() if (instance_type and region_code) else None
    if client is not None:
        try:
            location_candidates = [
                REGION_TO_LOCATION.get(region_code, ""),
                region_code,
                region_code.replace("-", " ").title(),
            ]
            for loc in dict.fromkeys(filter(None, location_candidates)):
                filtros_base = [
                    {"Type": "TERM_MATCH", "Field": "instanceType", "Value": instance_type},
                    {"Type": "TERM_MATCH", "Field": "location", "Value": loc},
                    {"Type": "TERM_MATCH", "Field": "operatingSystem", "Value": os_val},
                ]
                tentativas_filtros = [
                    filtros_base + [
                        {"Type": "TERM_MATCH", "Field": "tenancy", "Value": tenancy_val},
                        {"Type": "TERM_MATCH", "Field": "preInstalledSw", "Value": sw_val},
                        {"Type": "TERM_MATCH", "Field": "capacitystatus", "Value": "Used"},
                    ],
                    filtros_base + [
                        {"Type": "TERM_MATCH", "Field": "tenancy", "Value": tenancy_val},
                        {"Type": "TERM_MATCH", "Field": "preInstalledSw", "Value": sw_val},
                    ],
                    filtros_base,
                ]
                for filters in tentativas_filtros:
                    resp = client.get_products(ServiceCode="AmazonEC2", Filters=filters, MaxResults=50)
                    melhor_preco = None
                    for prod in resp.get("PriceList", []):
                        j = json.loads(prod)
                        attrs = j.get("product", {}).get("attributes", {}) or {}
                        prod_lic = (attrs.get("licenseModel") or "").strip()
                        terms = j.get("terms", {}).get("OnDemand", {})
                        for term in terms.values():
                            for dim in term.get("priceDimensions", {}).values():
                                price_str = dim.get("pricePerUnit", {}).get("USD")
                                if price_str and float(price_str) > 0:
                                    val_usd = float(price_str)
                                    if prod_lic == lic_val:
                                        price_hourly = val_usd
                                        basis = "aws_pricing_api"
                                        break
                                    if melhor_preco is None:
                                        melhor_preco = val_usd
                            if price_hourly is not None:
                                break
                        if price_hourly is not None:
                            break
                    if price_hourly is None and melhor_preco is not None:
                        price_hourly = melhor_preco
                        basis = "aws_pricing_api"
                    if price_hourly is not None:
                        break
                if price_hourly is not None:
                    break
        except Exception:
            price_hourly = None

    if price_hourly is None:
        price_hourly = parametric_estimate(instance_type, vcpus=vcpus, ram_gb=ram_gb, disk_gb=disk_gb)
        basis = "parametric_estimate"

    cache[key] = {"hourly": price_hourly, "basis": basis, "ts": datetime.now(timezone.utc).isoformat()}
    save_cache(cache, use_disk=use_disk_cache)
    return {"hourly": price_hourly, "basis": basis}


def parametric_estimate(
    instance_type: str = None,
    vcpus: int | None = None,
    ram_gb: float | None = None,
    disk_gb: float | None = None,
) -> float:
    """Estimativa simples por tabela paramétrica usando vcpus/ram/disk quando disponível."""
    if vcpus is None and ram_gb is None and instance_type:
        vcpus = 1
        ram_gb = 1.0
    v = vcpus or 0
    r = ram_gb or 0.0
    d = disk_gb or 0.0
    hourly = v * FALLBACK_PER_VCPU_HOUR + r * FALLBACK_PER_GB_RAM_HOUR
    hourly += (d * FALLBACK_PER_GB_DISK_MONTH) / HOURS_PER_MONTH
    return round(hourly, 6)


def _normalizar_identificador(valor: str | None) -> str:
    return (valor or "").replace("-", "").replace("_", "").strip().lower()


def _empresa_valida(empresa_id: str | None) -> bool:
    texto = str(empresa_id).strip() if empresa_id is not None else ""
    return texto.lower() not in PREFIXOS_SEM_EMPRESA


def _para_bool(valor) -> bool:
    if isinstance(valor, bool):
        return valor
    if valor is None:
        return False
    if isinstance(valor, (int, float)):
        return valor != 0
    return str(valor).strip().lower() in ("1", "true", "sim", "yes", "t")


def _indexar_instancias(registros: list[dict]) -> dict:
    mapa = {"por_exato": {}, "por_normalizado": {}}
    for reg in registros:
        ident = reg.get("identificador")
        if not ident:
            continue
        mapa["por_exato"][ident] = reg
        norm = _normalizar_identificador(ident)
        if norm:
            mapa["por_normalizado"][norm] = reg
    return mapa


def carregar_instancias_http() -> dict | None:
    """Consulta instâncias e taxas do MySQL via HTTP (GET {API_BASE_URL}/agente/instancias)."""
    base_url = os.getenv("API_BASE_URL", API_BASE_URL).strip().rstrip("/")
    if not base_url:
        return None

    api_key = os.getenv("API_INTERNAL_KEY", API_INTERNAL_KEY).strip()
    timeout_s = float(os.getenv("API_TIMEOUT_S", str(API_TIMEOUT_S)))
    headers = {"Accept": "application/json"}
    if api_key:
        headers["X-API-KEY"] = api_key

    url = f"{base_url}/agente/instancias"
    req = urllib.request.Request(url, headers=headers, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        lista = payload.get("instancias") if isinstance(payload, dict) else payload
        if not isinstance(lista, list):
            return None
        registros = []
        for row in lista:
            if not isinstance(row, dict):
                continue
            ident = row.get("identificador")
            if not ident:
                continue
            rate = _para_float(row.get("valor_por_established"))
            emp_id = row.get("id_empresa") if row.get("id_empresa") is not None else row.get("fk_empresa")
            registros.append(
                {
                    "id_instancia": row.get("id_instancia"),
                    "identificador": ident,
                    "valor_por_established": rate,
                    "ativo": _para_bool(row.get("ativo")),
                    "empresa_id": str(emp_id) if emp_id is not None else None,
                    "empresa_nome": row.get("empresa") or row.get("razao_social"),
                    "nome": row.get("nome"),
                }
            )
        return _indexar_instancias(registros)
    except urllib.error.HTTPError as erro:
        print(f"[AVISO HTTP BD] Falha ao consultar {url} (HTTP {erro.code}).")
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError, OSError) as erro:
        print(f"[AVISO HTTP BD] API indisponível em {url}: {erro}")
    return None


def _conectar_bd():
    """Abre conexão direta com o MySQL apenas como fallback quando HTTP não estiver configurado."""
    db_host = os.getenv("DB_HOST")
    db_user = os.getenv("DB_USER")
    db_pass = os.getenv("DB_PASS") or os.getenv("DB_PASSWORD")
    db_name = os.getenv("DB_NAME") or os.getenv("DB_DATABASE")
    db_port = int(os.getenv("DB_PORT", "3306"))
    if not (db_host and db_user and db_name) or db_pass is None:
        return None
    if mysql_connector is None:
        return None
    try:
        return mysql_connector.connect(
            host=db_host,
            port=db_port,
            user=db_user,
            password=db_pass,
            database=db_name,
            connection_timeout=5,
        )
    except Exception:
        return None


def carregar_instancias_bd() -> dict | None:
    """
    Carrega status (ativo), empresa e valor_por_established de todas as instâncias:
    1) Via HTTP ({API_BASE_URL}/agente/instancias) — padrão para BD em instância separada;
    2) Fallback direto via MySQL quando API_BASE_URL não estiver disponível.
    """
    via_http = carregar_instancias_http()
    if via_http is not None:
        return via_http

    conn = _conectar_bd()
    if conn is None:
        return None
    try:
        cursor = conn.cursor()
        cursor.execute(
            """
            SELECT i.id_instancia, i.identificador, i.valor_por_established, i.ativo,
                   i.fk_empresa, e.razao_social, i.nome
            FROM instancia i
            INNER JOIN empresa e ON e.id_empresa = i.fk_empresa
            WHERE i.ativo = 1
            """
        )
        registros = []
        for row in cursor.fetchall():
            inst_id, ident, valor_est, ativo, fk_empresa, razao_social, nome_inst = row
            if not ident:
                continue
            registros.append(
                {
                    "id_instancia": inst_id,
                    "identificador": ident,
                    "valor_por_established": _para_float(valor_est),
                    "ativo": _para_bool(ativo),
                    "empresa_id": str(fk_empresa) if fk_empresa is not None else None,
                    "empresa_nome": razao_social,
                    "nome": nome_inst,
                }
            )
        return _indexar_instancias(registros)
    finally:
        try:
            conn.close()
        except Exception:
            pass


def _buscar_instancia_no_mapa(mapa: dict, identifier: str) -> dict | None:
    if identifier in mapa["por_exato"]:
        return mapa["por_exato"][identifier]
    return mapa["por_normalizado"].get(_normalizar_identificador(identifier))


def _instancia_ativa_no_bd(instancias_bd: dict | None, identifier: str) -> bool:
    if instancias_bd is None:
        return True
    inst_bd = _buscar_instancia_no_mapa(instancias_bd, identifier)
    return bool(inst_bd and inst_bd.get("ativo"))


def get_rate_from_db(identifier: str, target_date: date):
    """Consulta HTTP/MySQL para obter o valor vigente por 'Established' de instância ativa."""
    mapa = carregar_instancias_bd()
    if mapa is not None:
        inst = _buscar_instancia_no_mapa(mapa, identifier)
        if inst and inst["ativo"]:
            return inst.get("valor_por_established")
    return None


def _calcular_metricas_established(registros: list[tuple[datetime, float]]):
    """
    Calcula a média de rede_established considerando as últimas 10 (ou menos) capturas
    em ordem cronológica do dia.
    """
    if not registros:
        return None
    registros.sort(key=lambda item: item[0])
    ultimos = [val for _, val in registros[-QTD_CAPTURAS_MEDIA_ESTABLISHED:] if val is not None]
    qtd_media = round(sum(ultimos) / len(ultimos), 3) if ultimos else 0.0
    return {
        "avg_established": qtd_media,
        "qtd_media_established": qtd_media,
        "established_amostras_usadas": len(ultimos),
        "samples": len(registros),
    }


def _texto_valido(valor, aceitar_na: bool = False) -> str | None:
    if valor is None:
        return None
    texto = str(valor).strip()
    if not texto:
        return None
    lower = texto.lower()
    if lower in ("none", "null", "nan"):
        return None
    if lower == "na" and not aceitar_na:
        return None
    return texto


def _para_int(valor) -> int | None:
    if valor is None or valor == "":
        return None
    try:
        return int(float(valor))
    except Exception:
        return None


def _para_float(valor) -> float | None:
    if valor is None or valor == "":
        return None
    try:
        return float(valor)
    except Exception:
        return None


def _parse_ts(texto: str | None) -> datetime | None:
    if not texto:
        return None
    try:
        return datetime.strptime(str(texto).strip()[:19], FORMATO_TS)
    except Exception:
        return None


def calcular_tempo_downtime_alertas(
    alertas_json: dict | None,
    identifier: str,
    report_date: date,
    agora: datetime | None = None,
) -> dict:
    """
    Lê os alertas POSSIVEL_DOWNTIME de alertas.json para a máquina no report_date.
    - Se alertas_json for None (empresa sem alertas.json), retorna tempo_downtime_minutos = 0.0
      (não usa Gold como fallback).
    - Se DataFimAlerta estiver null/vazio (alerta aberto), considera o instante `agora`.
    - Recorta e mescla os intervalos dentro da janela diária padrão (00:00 até 24:00 do report_date).
    """
    if not isinstance(alertas_json, dict):
        return {
            "tempo_downtime_minutos": 0.0,
            "alertas_downtime_considerados": 0,
            "possui_alerta_aberto": False,
            "fonte_downtime": "sem_alertas_json",
        }

    ref_agora = agora or agora_brasilia()
    janela_inicio = datetime.combine(report_date, time.min)
    janela_fim = datetime.combine(report_date + timedelta(days=1), time.min)

    id_norm = _normalizar_identificador(identifier)
    maquinas = (alertas_json.get("AlertasDias") or {}).get("maquinas") or []

    intervalos: list[tuple[datetime, datetime]] = []
    possui_aberto = False

    for maq in maquinas:
        if not isinstance(maq, dict):
            continue
        if _normalizar_identificador(maq.get("uuid")) != id_norm:
            continue
        for alerta in maq.get("alertas") or []:
            if not isinstance(alerta, dict):
                continue
            if alerta.get("Tipo_alerta") != "POSSIVEL_DOWNTIME":
                continue
            comp = alerta.get("ComponenteEmAlerta")
            if comp and comp != "Instancia":
                continue

            dt_ini = _parse_ts(alerta.get("DataInicioAlerta"))
            if dt_ini is None:
                continue

            dt_fim_raw = alerta.get("DataFimAlerta")
            if dt_fim_raw is None or str(dt_fim_raw).strip() == "":
                dt_fim = ref_agora
                possui_aberto = True
            else:
                dt_fim = _parse_ts(dt_fim_raw)
                if dt_fim is None:
                    continue

            if dt_fim <= dt_ini:
                continue

            ini_recortado = max(dt_ini, janela_inicio)
            fim_recortado = min(dt_fim, janela_fim)
            if fim_recortado > ini_recortado:
                intervalos.append((ini_recortado, fim_recortado))

    if not intervalos:
        return {
            "tempo_downtime_minutos": 0.0,
            "alertas_downtime_considerados": 0,
            "possui_alerta_aberto": possui_aberto,
            "fonte_downtime": "alertas_json",
        }

    intervalos.sort(key=lambda par: par[0])
    mesclados: list[list[datetime]] = [[intervalos[0][0], intervalos[0][1]]]
    for ini, fim in intervalos[1:]:
        if ini <= mesclados[-1][1]:
            if fim > mesclados[-1][1]:
                mesclados[-1][1] = fim
        else:
            mesclados.append([ini, fim])

    total_segundos = sum((fim - ini).total_seconds() for ini, fim in mesclados)
    tempo_minutos = round(min(JANELA_DIARIA_MINUTOS, max(0.0, total_segundos / 60.0)), 2)

    return {
        "tempo_downtime_minutos": tempo_minutos,
        "alertas_downtime_considerados": len(intervalos),
        "possui_alerta_aberto": possui_aberto,
        "fonte_downtime": "alertas_json",
    }


def analisar_gold_instancia(
    historico_json: dict,
    atual_json: dict | None,
    report_date: date,
    alertas_json: dict | None = None,
    agora: datetime | None = None,
) -> dict | None:
    """
    Extrai a média das últimas 10 (ou menos) capturas de rede_established e metadados de
    hardware/EC2 do Gold em RAM, além de apurar o tempo de downtime exclusivamente via alertas.json.
    """
    if not isinstance(historico_json, dict):
        return None

    registros_rede = (historico_json.get("rede") or {}).get("historico") or []
    capturas: list[tuple[datetime, float | None]] = []

    for item in registros_rede:
        if not isinstance(item, dict):
            continue
        t = _parse_ts(item.get("timestamp"))
        if t is None or t.date() != report_date:
            continue
        capturas.append((t, _para_float(item.get("rede_established"))))

    metricas_est = _calcular_metricas_established(capturas)
    if not metricas_est:
        return None

    infra_hist = historico_json.get("infra") or {}
    infra_atual = (atual_json or {}).get("infra") or {}
    maquina = historico_json.get("maquina") or (atual_json or {}).get("maquina") or {}
    cpu_atual = ((atual_json or {}).get("cpu") or {}).get("atual") or {}
    ram_atual = ((atual_json or {}).get("ram") or {}).get("atual") or {}
    disco_atual = ((atual_json or {}).get("disco") or {}).get("atual") or {}

    def _infra(campo, fallback=None, aceitar_na: bool = False):
        v = _texto_valido(infra_hist.get(campo), aceitar_na=aceitar_na)
        if v is None:
            v = _texto_valido(infra_atual.get(campo), aceitar_na=aceitar_na)
        return v if v is not None else fallback

    ident_real = maquina.get("identifier") or maquina.get("identifier_canonico") or ""
    downtime_info = calcular_tempo_downtime_alertas(alertas_json, ident_real, report_date, agora=agora)

    return {
        "vcpus": _para_int(_infra("vcpus", cpu_atual.get("nucleos_logicos"))),
        "ram_gb": _para_float(_infra("ram_gb", ram_atual.get("total_gb"))),
        "disk_gb": _para_float(_infra("disk_gb", disco_atual.get("total_gb"))),
        "declared_monthly_cost": _para_float(_infra("declared_monthly_cost")),
        "ec2_instance_type": _infra("ec2_instance_type"),
        "ec2_region": _infra("ec2_region"),
        "ec2_operating_system": _infra("ec2_operating_system", maquina.get("os")),
        "ec2_tenancy": _infra("ec2_tenancy"),
        "ec2_preinstalled_sw": _infra("ec2_preinstalled_sw", aceitar_na=True),
        "ec2_license_model": _infra("ec2_license_model"),
        **metricas_est,
        **downtime_info,
    }


def analyze_silver_for_instance(
    silver_path: Path,
    report_date: date,
    alertas_json: dict | None = None,
    agora: datetime | None = None,
):
    """Lê CSV Silver local (compatibilidade) e calcula média das últimas 10 capturas e hardware."""
    if not silver_path.exists():
        return None
    capturas: list[tuple[datetime, float | None]] = []
    vcpus = None
    ram_gb = None
    disk_gb = None
    declared_monthly_cost = None
    with silver_path.open(encoding="utf-8", newline="") as f:
        rdr = csv.DictReader(f, delimiter=";")
        last_row = None
        for r in rdr:
            t = _parse_ts(r.get("timestamp"))
            if t is None or t.date() != report_date:
                continue
            last_row = r
            capturas.append((t, _para_float(r.get("rede_established"))))
            if vcpus is None:
                vcpus = _para_int(r.get("vcpus") or r.get("cpu_nucleos_logicos") or r.get("cpu_count_logical"))
            if ram_gb is None:
                ram_gb = _para_float(r.get("ram_total_gb") or r.get("ram_gb"))
            if disk_gb is None:
                disk_gb = _para_float(r.get("disco_total_gb") or r.get("disk_gb"))
            if declared_monthly_cost is None:
                declared_monthly_cost = _para_float(r.get("declared_monthly_cost"))

    metricas_est = _calcular_metricas_established(capturas)
    if not metricas_est:
        return None

    identifier = (last_row or {}).get("identifier") or silver_path.stem.replace("_sistema", "")
    downtime_info = calcular_tempo_downtime_alertas(alertas_json, identifier, report_date, agora=agora)

    result = {
        "vcpus": vcpus,
        "ram_gb": ram_gb,
        "disk_gb": disk_gb,
        "declared_monthly_cost": declared_monthly_cost,
        **metricas_est,
        **downtime_info,
    }
    if last_row:
        result["ec2_instance_type"] = _texto_valido(last_row.get("ec2_instance_type")) or _texto_valido(last_row.get("instance_type"))
        result["ec2_region"] = _texto_valido(last_row.get("ec2_region")) or _texto_valido(last_row.get("region"))
        result["ec2_operating_system"] = _texto_valido(last_row.get("ec2_operating_system")) or _texto_valido(last_row.get("os"))
        result["ec2_tenancy"] = _texto_valido(last_row.get("ec2_tenancy"))
        result["ec2_preinstalled_sw"] = _texto_valido(last_row.get("ec2_preinstalled_sw"), aceitar_na=True)
        result["ec2_license_model"] = _texto_valido(last_row.get("ec2_license_model"))
        dec = _para_float(last_row.get("declared_monthly_cost"))
        if dec is not None:
            result["declared_monthly_cost"] = dec
    return result


def compute_costs_for_instance(info: dict, pricing_res: dict, rate_used: float | None, critical_factor: float):
    """
    Calcula os custos diários na janela padrão (24h = 1440 min):
    - Prejuizo_downtime = tempo_downtime * valor_por_established * qtd_media_established (últimas <=10 capturas)
    - Valor_Por_Instancia = custo diário em tempo de funcionamento (janela 24h - tempo_downtime)
    """
    hourly = pricing_res.get("hourly")
    basis = pricing_res.get("basis")
    monthly_cost = None
    if info.get("declared_monthly_cost") and basis == "parametric_estimate":
        monthly_cost = round(info["declared_monthly_cost"], 6)
        hourly = round(monthly_cost / HOURS_PER_MONTH, 6)
        basis = "declared_monthly_cost"
    elif hourly is not None:
        monthly_cost = round(hourly * HOURS_PER_MONTH, 6)
    elif info.get("declared_monthly_cost"):
        monthly_cost = round(info["declared_monthly_cost"], 6)
        hourly = round(monthly_cost / HOURS_PER_MONTH, 6)
        basis = "declared_monthly_cost"
    else:
        hourly = parametric_estimate(vcpus=info.get("vcpus"), ram_gb=info.get("ram_gb"), disk_gb=info.get("disk_gb"))
        monthly_cost = round(hourly * HOURS_PER_MONTH, 6)

    cost_per_min = hourly / 60.0 if hourly else 0.0
    tempo_downtime = float(info.get("tempo_downtime_minutos") if info.get("tempo_downtime_minutos") is not None else info.get("downtime_minutes") or 0.0)
    tempo_downtime = round(min(JANELA_DIARIA_MINUTOS, max(0.0, tempo_downtime)), 2)
    tempo_funcionamento = round(max(0.0, JANELA_DIARIA_MINUTOS - tempo_downtime), 2)

    custo_diario_bruto = round(cost_per_min * JANELA_DIARIA_MINUTOS, 6)
    custo_downtime_descontado = round(cost_per_min * tempo_downtime, 6)
    valor_por_instancia = round(max(0.0, custo_diario_bruto - custo_downtime_descontado), 6)

    qtd_media_established = float(info.get("qtd_media_established") if info.get("qtd_media_established") is not None else info.get("avg_established") or 0.0)
    taxa_est = float(rate_used) if rate_used is not None else 0.0
    prejuizo_downtime = round(tempo_downtime * taxa_est * qtd_media_established * critical_factor, 6)
    custo_total_dia = round(valor_por_instancia + prejuizo_downtime, 6)

    calculation_basis = "alerts_24h_with_established" if taxa_est > 0 else "alerts_24h_infra_only"

    return {
        "monthly_cost": monthly_cost,
        "hourly_cost": hourly,
        "cost_per_minute": round(cost_per_min, 9) if cost_per_min else None,
        "janela_diaria_minutos": JANELA_DIARIA_MINUTOS,
        "tempo_downtime_minutos": tempo_downtime,
        "tempo_funcionamento_minutos": tempo_funcionamento,
        "custo_diario_bruto": custo_diario_bruto,
        "custo_downtime_descontado": custo_downtime_descontado,
        "valor_por_instancia": valor_por_instancia,
        "qtd_media_established": qtd_media_established,
        "prejuizo_downtime": prejuizo_downtime,
        "custo_total_dia": custo_total_dia,
        # Campos mantidos para retrocompatibilidade
        "infra_cost_during_downtime": custo_downtime_descontado,
        "estimated_revenue_loss": prejuizo_downtime,
        "total_estimated_downtime_cost": prejuizo_downtime,
        "calculation_basis": calculation_basis,
        "pricing_basis": basis,
    }


def s3_get_json(bucket: str, key: str):
    if not boto3 or not bucket:
        return None
    s3 = obter_cliente_s3()
    if s3 is None:
        return None
    try:
        resp = s3.get_object(Bucket=bucket, Key=key)
        return json.loads(resp["Body"].read().decode("utf-8"))
    except Exception:
        return None


def s3_put_json(bucket: str, key: str, obj: dict) -> bool:
    if not boto3 or not bucket:
        return False
    s3 = obter_cliente_s3()
    if s3 is None:
        return False
    try:
        s3.put_object(
            Bucket=bucket,
            Key=key,
            Body=json.dumps(obj, ensure_ascii=False, indent=2).encode("utf-8"),
            ContentType="application/json",
        )
        return True
    except Exception:
        return False


def _carregar_alertas_empresa_s3(bucket: str, empresa_id: str, cache_alertas: dict) -> dict | None:
    if empresa_id in cache_alertas:
        return cache_alertas[empresa_id]
    candidatos = [f"{empresa_id}/alertas.json"]
    if GOLD_PREFIX:
        candidatos.append(f"{GOLD_PREFIX}/{empresa_id}/alertas.json")
    doc = None
    for chave in candidatos:
        doc = s3_get_json(bucket, chave)
        if isinstance(doc, dict):
            break
    cache_alertas[empresa_id] = doc
    return doc


def _carregar_alertas_empresa_local(empresa_id: str, cache_alertas: dict) -> dict | None:
    if empresa_id in cache_alertas:
        return cache_alertas[empresa_id]
    alertas_path = DIR_GOLD / empresa_id / "alertas.json"
    doc = None
    if alertas_path.is_file():
        try:
            doc = json.loads(alertas_path.read_text(encoding="utf-8"))
        except Exception:
            doc = None
    cache_alertas[empresa_id] = doc
    return doc


def _chave_s3_gold(subcaminho: str) -> str:
    limpo = subcaminho.strip("/")
    return f"{GOLD_PREFIX}/{limpo}" if GOLD_PREFIX else limpo


def _extrair_partes_historico_s3(key: str) -> tuple[str, str, str] | None:
    limpo = (key or "").strip("/")
    if GOLD_PREFIX:
        prefixo = f"{GOLD_PREFIX}/"
        if limpo.startswith(prefixo):
            limpo = limpo[len(prefixo):]
    partes = limpo.split("/")
    if len(partes) != 4 or partes[2] != "historico" or not partes[3].endswith(".json"):
        return None
    return partes[0], partes[1], partes[3][:-5]


def _listar_entradas_gold_s3(bucket: str, report_date: date) -> list[dict]:
    """
    Lista em RAM os objetos do Bucket Gold no padrão:
      <empresa>/<identificador>/historico/<YYYY-MM-DD>.json
    Ignora pastas sem empresa ('sem_empresa', etc.).
    """
    s3 = obter_cliente_s3()
    if s3 is None:
        return []

    alvo_data = report_date.isoformat()
    entradas = []
    seen = set()
    paginator = s3.get_paginator("list_objects_v2")
    list_kwargs = {"Bucket": bucket}
    if GOLD_PREFIX:
        list_kwargs["Prefix"] = f"{GOLD_PREFIX}/"
    for page in paginator.paginate(**list_kwargs):
        for obj in page.get("Contents", []):
            key = (obj.get("Key") or "").strip("/")
            extraido = _extrair_partes_historico_s3(key)
            if not extraido:
                continue
            empresa, identifier, data_str = extraido
            if data_str != alvo_data or not _empresa_valida(empresa):
                continue
            if key in seen:
                continue
            seen.add(key)
            entradas.append(
                {
                    "empresa": empresa,
                    "identifier": identifier,
                    "key_historico": key,
                    "key_atual": _chave_s3_gold(f"{empresa}/{identifier}/atual.json"),
                    "key_dashboard": _chave_s3_gold(f"{empresa}/{identifier}/dashboard.json"),
                }
            )
    return entradas


def _valor_registro_historico(reg: dict, campo_novo: str, campo_legado: str | None = None) -> float:
    costs = reg.get("costs") or {}
    val = costs.get(campo_novo)
    if val is None and campo_legado:
        val = costs.get(campo_legado)
    return float(val or 0.0)


def _atualizar_historico_empresa(
    hist: dict | None,
    empresa_id: str,
    empresa_nome: str | None,
    identifier: str,
    report_date: date,
    info: dict,
    pricing_res: dict,
    costs: dict,
    rate_used: float | None,
) -> dict:
    """
    Atualiza o histórico consolidado por empresa de forma idempotente por data,
    preservando registros de datas anteriores mesmo quando taxas/valores são ajustados depois,
    e acumulando os totais históricos gravados por instância.
    """
    if not isinstance(hist, dict) or not isinstance(hist.get("instancias"), list):
        hist = {"empresa": empresa_id, "empresa_nome": empresa_nome, "instancias": []}
    elif empresa_nome and not hist.get("empresa_nome"):
        hist["empresa_nome"] = empresa_nome

    inst_id_norm = _normalizar_identificador(identifier)
    inst_entry = None
    for e in hist["instancias"]:
        if _normalizar_identificador(e.get("instancia")) == inst_id_norm:
            inst_entry = e
            break
    if inst_entry is None:
        inst_entry = {"instancia": identifier, "historico_precos": []}
        hist["instancias"].append(inst_entry)

    data_iso = report_date.isoformat()
    hist_record = {
        "date": data_iso,
        "info": info,
        "pricing": pricing_res,
        "costs": costs,
        "rate_used": rate_used,
        "calculation_basis": costs.get("calculation_basis"),
    }

    historico_lista = [r for r in inst_entry.get("historico_precos", []) if r.get("date") != data_iso]
    historico_lista.append(hist_record)
    historico_lista.sort(key=lambda r: r.get("date") or "")
    inst_entry["historico_precos"] = historico_lista

    inst_entry["valor_por_instancia_acumulado"] = round(
        sum(_valor_registro_historico(r, "valor_por_instancia") for r in historico_lista), 6
    )
    inst_entry["prejuizo_downtime_acumulado"] = round(
        sum(_valor_registro_historico(r, "prejuizo_downtime", "estimated_revenue_loss") for r in historico_lista), 6
    )
    inst_entry["tempo_downtime_acumulado_minutos"] = round(
        sum(_valor_registro_historico(r, "tempo_downtime_minutos") for r in historico_lista), 2
    )
    inst_entry["tempo_funcionamento_acumulado_minutos"] = round(
        sum(_valor_registro_historico(r, "tempo_funcionamento_minutos") for r in historico_lista), 2
    )
    return hist


def _montar_arquivo_precificacao_empresa(
    report_date: date,
    empresa_id: str,
    empresa_nome: str | None,
    itens_empresa: list[dict],
) -> dict:
    """Consolida o arquivo diário de precificação de uma empresa."""
    custo_mensal_total = round(sum((i["costs"].get("monthly_cost") or 0.0) for i in itens_empresa), 6)
    custo_horario_total = round(sum((i["costs"].get("hourly_cost") or 0.0) for i in itens_empresa), 6)
    custo_diario_bruto_total = round(sum((i["costs"].get("custo_diario_bruto") or 0.0) for i in itens_empresa), 6)
    custo_downtime_desc_total = round(sum((i["costs"].get("custo_downtime_descontado") or 0.0) for i in itens_empresa), 6)
    valor_por_instancia_total = round(sum((i["costs"].get("valor_por_instancia") or 0.0) for i in itens_empresa), 6)
    downtime_total = round(sum((i["costs"].get("tempo_downtime_minutos") or 0.0) for i in itens_empresa), 2)
    funcionamento_total = round(sum((i["costs"].get("tempo_funcionamento_minutos") or 0.0) for i in itens_empresa), 2)
    prejuizo_downtime_total = round(sum((i["costs"].get("prejuizo_downtime") or 0.0) for i in itens_empresa), 6)
    custo_total_dia_empresa = round(valor_por_instancia_total + prejuizo_downtime_total, 6)

    return {
        "data_referencia": report_date.isoformat(),
        "gerado_em": datetime.now(timezone.utc).isoformat(),
        "empresa": {
            "id": empresa_id,
            "nome": empresa_nome,
        },
        "resumo": {
            "total_instancias": len(itens_empresa),
            "custo_mensal_infra_total": custo_mensal_total,
            "custo_horario_infra_total": custo_horario_total,
            "custo_diario_bruto_total": custo_diario_bruto_total,
            "custo_downtime_descontado_total": custo_downtime_desc_total,
            "valor_por_instancia_total": valor_por_instancia_total,
            "downtime_total_minutos": downtime_total,
            "tempo_funcionamento_total_minutos": funcionamento_total,
            "prejuizo_downtime_total": prejuizo_downtime_total,
            "custo_total_dia_empresa": custo_total_dia_empresa,
            # Retrocompatibilidade
            "custo_infra_durante_downtime_total": custo_downtime_desc_total,
            "perda_receita_estimada_total": prejuizo_downtime_total,
            "prejuizo_total_estimado": prejuizo_downtime_total,
        },
        "instancias": itens_empresa,
    }


def _processar_instancia(
    empresa_id: str,
    empresa_nome: str | None,
    identifier: str,
    nome_instancia: str | None,
    info: dict,
    instancias_bd: dict | None,
    cache: dict,
    report_date: date,
    use_disk_cache: bool,
) -> dict | None:
    """Valida instância no BD (via HTTP/fallback MySQL), calcula preços e retorna o item da empresa."""
    if not _empresa_valida(empresa_id):
        return None

    if instancias_bd is not None:
        inst_bd = _buscar_instancia_no_mapa(instancias_bd, identifier)
        if not inst_bd or not inst_bd["ativo"]:
            print(f"[INFO] Instância '{identifier}' inativa ou não cadastrada no BD; atualização de preço ignorada.")
            return None
        rate_used = inst_bd["valor_por_established"]
        if rate_used is None:
            rate_used = DEFAULT_VALUE_PER_ESTABLISHED
        if inst_bd.get("empresa_id") and _empresa_valida(inst_bd["empresa_id"]):
            empresa_id = inst_bd["empresa_id"]
        if inst_bd.get("empresa_nome"):
            empresa_nome = inst_bd["empresa_nome"]
        if inst_bd.get("nome"):
            nome_instancia = inst_bd["nome"]
    else:
        rate_used = DEFAULT_VALUE_PER_ESTABLISHED

    pricing_res = pricing_lookup(
        info.get("ec2_instance_type") or "",
        info.get("ec2_region") or "",
        cache,
        operating_system=info.get("ec2_operating_system"),
        tenancy=info.get("ec2_tenancy"),
        preinstalled_sw=info.get("ec2_preinstalled_sw"),
        license_model=info.get("ec2_license_model"),
        vcpus=info.get("vcpus"),
        ram_gb=info.get("ram_gb"),
        disk_gb=info.get("disk_gb"),
        use_disk_cache=use_disk_cache,
    )
    critical_factor = DEFAULT_CRITICAL_FACTOR
    costs = compute_costs_for_instance(info, pricing_res, rate_used, critical_factor)

    return {
        "empresa": empresa_id,
        "empresa_nome": empresa_nome,
        "date": report_date.isoformat(),
        "identifier": identifier,
        "nome": nome_instancia,
        "info": info,
        "pricing": pricing_res,
        "rate_used": rate_used,
        "critical_factor": critical_factor,
        "costs": costs,
    }


def _executar_s3_em_memoria(
    report_date: date,
    instancias_bd: dict | None,
    cache: dict,
    agora: datetime | None = None,
) -> list[str]:
    """Lê Gold e alertas.json diretamente do S3 em RAM (sem baixar arquivos) e grava precificação + histórico no S3."""
    if not boto3:
        raise RuntimeError("Biblioteca boto3 indisponível para leitura do Bucket Gold.")
    entradas = _listar_entradas_gold_s3(AWS_BUCKET_GOLD, report_date)
    if not entradas:
        print(f"[INFO] Nenhum histórico Gold encontrado em s3://{AWS_BUCKET_GOLD} para {report_date.isoformat()}.")
        return []

    ref_agora = agora or agora_brasilia()
    cache_alertas: dict[str, dict | None] = {}
    por_empresa: dict[str, dict] = {}
    processados_norm: set[tuple[str, str]] = set()

    for ent in entradas:
        empresa_dir = ent["empresa"]
        identifier = ent["identifier"]
        if not _instancia_ativa_no_bd(instancias_bd, identifier):
            print(f"[INFO] Instância '{identifier}' inativa ou não cadastrada no BD; atualização de preço ignorada.")
            continue
        try:
            hist_json = s3_get_json(AWS_BUCKET_GOLD, ent["key_historico"])
            if not hist_json:
                continue
            emp_bloco = hist_json.get("empresa") or {}
            emp_id_json = str(emp_bloco.get("id") or empresa_dir).strip()
            if not _empresa_valida(emp_id_json):
                continue

            infra_hist = hist_json.get("infra") or {}
            atual_json = None
            if not infra_hist or not infra_hist.get("ec2_instance_type") or not infra_hist.get("ec2_region"):
                atual_json = s3_get_json(AWS_BUCKET_GOLD, ent["key_atual"])

            alertas_json = _carregar_alertas_empresa_s3(AWS_BUCKET_GOLD, emp_id_json, cache_alertas)
            if alertas_json is None and emp_id_json != empresa_dir:
                alertas_json = _carregar_alertas_empresa_s3(AWS_BUCKET_GOLD, empresa_dir, cache_alertas)

            info = analisar_gold_instancia(
                hist_json, atual_json, report_date, alertas_json=alertas_json, agora=ref_agora
            )
            if not info:
                continue

            maq_bloco = hist_json.get("maquina") or (atual_json or {}).get("maquina") or {}
            item = _processar_instancia(
                empresa_id=emp_id_json,
                empresa_nome=emp_bloco.get("nome"),
                identifier=maq_bloco.get("identifier") or identifier,
                nome_instancia=maq_bloco.get("nome") or maq_bloco.get("hostname"),
                info=info,
                instancias_bd=instancias_bd,
                cache=cache,
                report_date=report_date,
                use_disk_cache=False,
            )
            if not item:
                continue

            emp_final = item["empresa"]
            chave_dedup = (emp_final, _normalizar_identificador(item["identifier"]))
            if chave_dedup in processados_norm:
                continue
            processados_norm.add(chave_dedup)
            grupo = por_empresa.setdefault(
                emp_final,
                {"empresa_nome": item.get("empresa_nome"), "itens": []},
            )
            if item.get("empresa_nome") and not grupo["empresa_nome"]:
                grupo["empresa_nome"] = item["empresa_nome"]
            grupo["itens"].append(item)
        except Exception:
            print(f"Falha ao processar s3://{AWS_BUCKET_GOLD}/{ent['key_historico']}:")
            traceback.print_exc()

    chaves_geradas = []
    for emp_id, grupo in sorted(por_empresa.items()):
        itens = grupo["itens"]
        if not itens:
            continue
        emp_nome = grupo.get("empresa_nome")
        doc_precificacao = _montar_arquivo_precificacao_empresa(report_date, emp_id, emp_nome, itens)
        key_precificacao = _chave_s3_gold(f"{emp_id}/precificacao_{report_date.isoformat()}.json")
        if not s3_put_json(AWS_BUCKET_GOLD, key_precificacao, doc_precificacao):
            raise RuntimeError(f"Falha ao gravar s3://{AWS_BUCKET_GOLD}/{key_precificacao}")
        chaves_geradas.append(key_precificacao)

        key_hist = _chave_s3_gold(f"{emp_id}/pricing_history.json")
        hist = s3_get_json(AWS_BUCKET_GOLD, key_hist)
        for item in itens:
            hist = _atualizar_historico_empresa(
                hist=hist,
                empresa_id=emp_id,
                empresa_nome=emp_nome,
                identifier=item["identifier"],
                report_date=report_date,
                info=item["info"],
                pricing_res=item["pricing"],
                costs=item["costs"],
                rate_used=item["rate_used"],
            )
        if not s3_put_json(AWS_BUCKET_GOLD, key_hist, hist):
            raise RuntimeError(f"Falha ao gravar s3://{AWS_BUCKET_GOLD}/{key_hist}")

    return chaves_geradas


def _executar_local(
    report_date: date,
    instancias_bd: dict | None,
    cache: dict,
    agora: datetime | None = None,
) -> list[str]:
    """
    Execução local padrão: prioriza DIR_GOLD (<empresa>/<identificador>/historico/<YYYY-MM-DD>.json)
    com fallback para DIR_SILVER (<empresa>/**/<identificador>_sistema.csv) e grava em
    DIR_GOLD_COSTS (igual a DIR_GOLD).
    """
    ref_agora = agora or agora_brasilia()
    cache_alertas: dict[str, dict | None] = {}
    por_empresa: dict[str, dict] = {}
    processados_norm: set[tuple[str, str]] = set()

    # 1. Leitura de Gold local (preferencial)
    if DIR_GOLD.exists():
        for pasta in sorted(DIR_GOLD.iterdir()):
            if not pasta.is_dir() or not _empresa_valida(pasta.name):
                continue
            empresa_dir = pasta.name
            for maq_dir in sorted(pasta.iterdir()):
                if not maq_dir.is_dir():
                    continue
                if not _instancia_ativa_no_bd(instancias_bd, maq_dir.name):
                    print(f"[INFO] Instância '{maq_dir.name}' inativa ou não cadastrada no BD; atualização de preço ignorada.")
                    continue
                hist_path = maq_dir / "historico" / f"{report_date.isoformat()}.json"
                if not hist_path.is_file():
                    continue
                try:
                    hist_json = json.loads(hist_path.read_text(encoding="utf-8"))
                    emp_bloco = hist_json.get("empresa") or {}
                    emp_id_json = str(emp_bloco.get("id") or empresa_dir).strip()
                    if not _empresa_valida(emp_id_json):
                        continue

                    atual_path = maq_dir / "atual.json"
                    atual_json = (
                        json.loads(atual_path.read_text(encoding="utf-8"))
                        if atual_path.is_file()
                        else None
                    )
                    alertas_json = _carregar_alertas_empresa_local(emp_id_json, cache_alertas)
                    if alertas_json is None and emp_id_json != empresa_dir:
                        alertas_json = _carregar_alertas_empresa_local(empresa_dir, cache_alertas)

                    info = analisar_gold_instancia(
                        hist_json, atual_json, report_date, alertas_json=alertas_json, agora=ref_agora
                    )
                    if not info:
                        continue

                    maq_bloco = hist_json.get("maquina") or (atual_json or {}).get("maquina") or {}
                    ident = maq_bloco.get("identifier") or maq_dir.name
                    item = _processar_instancia(
                        empresa_id=emp_id_json,
                        empresa_nome=emp_bloco.get("nome"),
                        identifier=ident,
                        nome_instancia=maq_bloco.get("nome") or maq_bloco.get("hostname"),
                        info=info,
                        instancias_bd=instancias_bd,
                        cache=cache,
                        report_date=report_date,
                        use_disk_cache=True,
                    )
                    if not item:
                        continue
                    processados_norm.add((item["empresa"], _normalizar_identificador(item["identifier"])))
                    grupo = por_empresa.setdefault(
                        item["empresa"],
                        {"empresa_nome": item.get("empresa_nome"), "itens": []},
                    )
                    grupo["itens"].append(item)
                except Exception:
                    print(f"Falha ao processar Gold local {hist_path}:")
                    traceback.print_exc()

    # 2. Fallback para DIR_SILVER local quando não houver Gold para a máquina/data
    if DIR_SILVER.exists():
        for pasta in sorted(DIR_SILVER.iterdir()):
            if not pasta.is_dir() or not _empresa_valida(pasta.name):
                continue
            empresa_dir = pasta.name
            for csvfile in sorted(pasta.rglob("*_sistema.csv")):
                identifier = csvfile.stem.replace("_sistema", "")
                if (empresa_dir, _normalizar_identificador(identifier)) in processados_norm:
                    continue
                if not _instancia_ativa_no_bd(instancias_bd, identifier):
                    print(f"[INFO] Instância '{identifier}' inativa ou não cadastrada no BD; atualização de preço ignorada.")
                    continue
                try:
                    alertas_json = _carregar_alertas_empresa_local(empresa_dir, cache_alertas)
                    info = analyze_silver_for_instance(
                        csvfile, report_date, alertas_json=alertas_json, agora=ref_agora
                    )
                    if not info:
                        continue
                    item = _processar_instancia(
                        empresa_id=empresa_dir,
                        empresa_nome=None,
                        identifier=identifier,
                        nome_instancia=None,
                        info=info,
                        instancias_bd=instancias_bd,
                        cache=cache,
                        report_date=report_date,
                        use_disk_cache=True,
                    )
                    if not item:
                        continue
                    processados_norm.add((item["empresa"], _normalizar_identificador(item["identifier"])))
                    grupo = por_empresa.setdefault(
                        item["empresa"],
                        {"empresa_nome": item.get("empresa_nome"), "itens": []},
                    )
                    grupo["itens"].append(item)
                except Exception:
                    print(f"Falha ao processar Silver local {csvfile}:")
                    traceback.print_exc()
    elif not DIR_GOLD.exists():
        print("Pastas gold e silver não encontradas. Abortando.")
        return []

    DIR_GOLD_COSTS.mkdir(parents=True, exist_ok=True)
    arquivos_gerados = []
    for emp_id, grupo in sorted(por_empresa.items()):
        itens = grupo["itens"]
        if not itens:
            continue
        emp_nome = grupo.get("empresa_nome")
        out_dir = DIR_GOLD_COSTS / emp_id
        out_dir.mkdir(parents=True, exist_ok=True)

        doc_precificacao = _montar_arquivo_precificacao_empresa(report_date, emp_id, emp_nome, itens)
        prec_path = out_dir / f"precificacao_{report_date.isoformat()}.json"
        prec_path.write_text(json.dumps(doc_precificacao, ensure_ascii=False, indent=2), encoding="utf-8")
        arquivos_gerados.append(f"{emp_id}/{prec_path.name}")

        hist_path = out_dir / "pricing_history.json"
        hist = json.loads(hist_path.read_text(encoding="utf-8")) if hist_path.is_file() else None
        for item in itens:
            hist = _atualizar_historico_empresa(
                hist=hist,
                empresa_id=emp_id,
                empresa_nome=emp_nome,
                identifier=item["identifier"],
                report_date=report_date,
                info=item["info"],
                pricing_res=item["pricing"],
                costs=item["costs"],
                rate_used=item["rate_used"],
            )
        hist_path.write_text(json.dumps(hist, ensure_ascii=False, indent=2), encoding="utf-8")

    return arquivos_gerados


def _resolver_report_date(report_date: date | None = None) -> date:
    if report_date is not None:
        return report_date
    env_data = os.getenv("REPORT_DATE", "").strip()
    if env_data:
        return date.fromisoformat(env_data)
    return agora_brasilia().date() - timedelta(days=1)


def _listar_datas_disponiveis_s3(bucket: str, data_limite: date) -> list[date]:
    """Lista todas as datas YYYY-MM-DD existentes em <empresa>/<id>/historico/<YYYY-MM-DD>.json no S3."""
    s3 = obter_cliente_s3()
    if s3 is None:
        return []
    datas = set()
    paginator = s3.get_paginator("list_objects_v2")
    list_kwargs = {"Bucket": bucket}
    if GOLD_PREFIX:
        list_kwargs["Prefix"] = f"{GOLD_PREFIX}/"
    for page in paginator.paginate(**list_kwargs):
        for obj in page.get("Contents", []):
            key = (obj.get("Key") or "").strip("/")
            extraido = _extrair_partes_historico_s3(key)
            if not extraido:
                continue
            empresa, _identifier, data_str = extraido
            if not _empresa_valida(empresa):
                continue
            try:
                d = date.fromisoformat(data_str)
            except ValueError:
                continue
            if d <= data_limite:
                datas.add(d)
    return sorted(datas)


def _listar_datas_disponiveis_local(data_limite: date) -> list[date]:
    """Lista todas as datas YYYY-MM-DD disponíveis em DIR_GOLD (ou DIR_SILVER) localmente."""
    datas = set()
    if DIR_GOLD.exists():
        for pasta in DIR_GOLD.iterdir():
            if not pasta.is_dir() or not _empresa_valida(pasta.name):
                continue
            for maq_dir in pasta.iterdir():
                hist_dir = maq_dir / "historico"
                if not hist_dir.is_dir():
                    continue
                for arq in hist_dir.glob("*.json"):
                    try:
                        d = date.fromisoformat(arq.stem)
                    except ValueError:
                        continue
                    if d <= data_limite:
                        datas.add(d)
    if not datas and DIR_SILVER.exists():
        for pasta in DIR_SILVER.iterdir():
            if not pasta.is_dir() or not _empresa_valida(pasta.name):
                continue
            for sub in pasta.rglob("*"):
                if sub.is_dir():
                    try:
                        d = date.fromisoformat(sub.name)
                    except ValueError:
                        continue
                    if d <= data_limite:
                        datas.add(d)
    return sorted(datas)


def main(report_date: date | None = None, force_local: bool = False, backfill: bool = False):
    usar_s3_ram = bool(AWS_BUCKET_GOLD) and not force_local
    cache = load_cache(use_disk=not usar_s3_ram)
    instancias_bd = carregar_instancias_bd()
    destino = f"s3://{AWS_BUCKET_GOLD}" if usar_s3_ram else str(DIR_GOLD_COSTS)

    if backfill:
        data_limite = _resolver_report_date(report_date)
        datas = (
            _listar_datas_disponiveis_s3(AWS_BUCKET_GOLD, data_limite)
            if usar_s3_ram
            else _listar_datas_disponiveis_local(data_limite)
        )
        if not datas:
            print(f"[INFO] Nenhuma data histórica encontrada até {data_limite.isoformat()} em {destino}.")
            return []
        total_arquivos = []
        agora_ref = agora_brasilia()
        for d in datas:
            if usar_s3_ram:
                res = _executar_s3_em_memoria(d, instancias_bd, cache, agora=agora_ref)
            else:
                res = _executar_local(d, instancias_bd, cache, agora=agora_ref)
            total_arquivos.extend(res)
        print(f"Backfill concluído ({datas[0].isoformat()} a {datas[-1].isoformat()}): {len(total_arquivos)} arquivo(s) gerado(s) em {destino}")
        return total_arquivos

    report_date = _resolver_report_date(report_date)
    if usar_s3_ram:
        results = _executar_s3_em_memoria(report_date, instancias_bd, cache)
    else:
        results = _executar_local(report_date, instancias_bd, cache)

    print(f"Concluído ({report_date.isoformat()}): {len(results)} arquivo(s) de precificação gerado(s) em {destino}")
    return results


def _parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Precificação diária TrackCommerce (Gold -> Precificação + Histórico).")
    parser.add_argument("--date", dest="report_date", help="Data de referência YYYY-MM-DD (padrão: ontem em Brasília).")
    parser.add_argument("--local", action="store_true", help="Força execução em pastas locais (DIR_GOLD/DIR_SILVER).")
    parser.add_argument("--backfill", action="store_true", help="Processa todas as datas históricas disponíveis no Gold até a data limite.")
    return parser.parse_args(argv)


if __name__ == "__main__":
    args = _parse_args()
    data_ref = date.fromisoformat(args.report_date) if args.report_date else None
    try:
        main(report_date=data_ref, force_local=args.local, backfill=args.backfill)
    except Exception as exc:
        print(f"[ERRO] Falha na execução do pricing.py: {exc}", file=sys.stderr)
        sys.exit(1)
