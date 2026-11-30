#!/usr/bin/env python3
"""
Script diário de precificação (one-shot, pronto para Docker + cron):
- Em nuvem (AWS_BUCKET_GOLD configurado): lista e lê diretamente do Bucket Gold em RAM
  (sem baixar arquivos para o disco), calcula custos de infraestrutura e impacto de
  downtime apenas para servidores de empresas válidas e ativas, e grava no próprio
  Bucket Gold o arquivo diário de precificação por empresa e o histórico consolidado.
- Em execução local (--local ou sem AWS_BUCKET_GOLD): lê de DIR_GOLD (com fallback para
  DIR_SILVER) e grava em DIR_GOLD_COSTS (igual a DIR_GOLD).
"""
from __future__ import annotations

import argparse
import csv
import json
import os
import sys
import traceback
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from statistics import median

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
DEFAULT_VALUE_PER_ESTABLISHED = float(os.getenv("DEFAULT_VALUE_PER_ESTABLISHED", "0.001"))  # USD por connection-minute
DEFAULT_CRITICAL_FACTOR = float(os.getenv("DEFAULT_CRITICAL_FACTOR", "1.0"))
FALLBACK_PER_VCPU_HOUR = float(os.getenv("FALLBACK_PER_VCPU_HOUR", "0.02"))
FALLBACK_PER_GB_RAM_HOUR = float(os.getenv("FALLBACK_PER_GB_RAM_HOUR", "0.005"))
FALLBACK_PER_GB_DISK_MONTH = float(os.getenv("FALLBACK_PER_GB_DISK_MONTH", "0.01"))

AWS_BUCKET_GOLD = os.getenv("AWS_BUCKET_GOLD", "").strip()
AWS_REGION = os.getenv("AWS_REGION") or os.getenv("AWS_DEFAULT_REGION") or "us-east-1"
AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID", "").strip()
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "").strip()
AWS_SESSION_TOKEN = os.getenv("AWS_SESSION_TOKEN", "").strip()

PREFIXOS_SEM_EMPRESA = {"", "sem_empresa", "none", "null", "nan", "undefined"}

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
    if boto3 and instance_type and region_code:
        try:
            client = boto3.client("pricing", region_name="us-east-1")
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
                    filtros_base,
                ]
                for filters in tentativas_filtros:
                    resp = client.get_products(ServiceCode="AmazonEC2", Filters=filters, MaxResults=50)
                    for prod in resp.get("PriceList", []):
                        try:
                            j = json.loads(prod)
                            terms = j.get("terms", {}).get("OnDemand", {})
                            for term in terms.values():
                                for dim in term.get("priceDimensions", {}).values():
                                    price_str = dim.get("pricePerUnit", {}).get("USD")
                                    if price_str and float(price_str) > 0:
                                        price_hourly = float(price_str)
                                        basis = "aws_pricing_api"
                                        raise StopIteration
                        except StopIteration:
                            break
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
    texto = (str(empresa_id).strip() if empresa_id is not None else "")
    return texto.lower() not in PREFIXOS_SEM_EMPRESA


def _conectar_bd():
    """Abre conexão com o MySQL quando configurado e disponível; caso contrário retorna None."""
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
    """Carrega do BD status (ativo), empresa e valor_por_established de todas as instâncias cadastradas."""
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
            """
        )
        mapa = {"por_exato": {}, "por_normalizado": {}}
        for row in cursor.fetchall():
            inst_id, ident, valor_est, ativo, fk_empresa, razao_social, nome_inst = row
            if not ident:
                continue
            rate = None
            if valor_est is not None:
                try:
                    rate = float(valor_est)
                except Exception:
                    rate = None
            registro = {
                "id_instancia": inst_id,
                "identificador": ident,
                "valor_por_established": rate,
                "ativo": bool(ativo),
                "empresa_id": str(fk_empresa) if fk_empresa is not None else None,
                "empresa_nome": razao_social,
                "nome": nome_inst,
            }
            mapa["por_exato"][ident] = registro
            norm = _normalizar_identificador(ident)
            if norm:
                mapa["por_normalizado"][norm] = registro
        return mapa
    finally:
        try:
            conn.close()
        except Exception:
            pass


def _buscar_instancia_no_mapa(mapa: dict, identifier: str) -> dict | None:
    if identifier in mapa["por_exato"]:
        return mapa["por_exato"][identifier]
    return mapa["por_normalizado"].get(_normalizar_identificador(identifier))


def get_rate_from_db(identifier: str, target_date: date):
    """Consulta o banco para obter o valor vigente por 'Established' de instância ativa."""
    conn = _conectar_bd()
    if conn is None:
        return None
    try:
        cursor = conn.cursor()
        cursor.execute(
            "SELECT valor_por_established FROM instancia WHERE identificador = %s AND ativo = 1 LIMIT 1",
            (identifier,),
        )
        row = cursor.fetchone()
        if not row:
            norm = _normalizar_identificador(identifier)
            cursor.execute("SELECT identificador, valor_por_established FROM instancia WHERE ativo = 1")
            for ident, valor_est in cursor.fetchall():
                if ident and _normalizar_identificador(ident) == norm:
                    row = (valor_est,)
                    break
        if row and row[0] is not None:
            try:
                return float(row[0])
            except Exception:
                return None
        return None
    finally:
        try:
            conn.close()
        except Exception:
            pass


def _calcular_metricas_telemetria(timestamps: list[datetime], established: list[float]):
    """Calcula intervalo esperado, minutos de downtime e média de conexões ESTABLISHED."""
    if not timestamps:
        return None
    timestamps.sort()
    deltas = [(timestamps[i + 1] - timestamps[i]).total_seconds() for i in range(len(timestamps) - 1)]
    small = [d for d in deltas if 0 < d < 3600]
    expected = median(small) if small else 300.0
    downtime_seconds = sum(max(0.0, d - expected) for d in deltas if d > expected)
    downtime_minutes = round(downtime_seconds / 60.0, 2)
    avg_established = round(sum(established) / len(established), 3) if established else 0.0
    return {
        "avg_established": avg_established,
        "downtime_minutes": downtime_minutes,
        "expected_interval_seconds": expected,
        "samples": len(timestamps),
    }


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


def analisar_gold_instancia(historico_json: dict, atual_json: dict | None, report_date: date) -> dict | None:
    """
    Extrai métricas diárias de rede/downtime e metadados de hardware/EC2 diretamente
    dos arquivos Gold já formatados (historico/<YYYY-MM-DD>.json + atual.json em RAM).
    """
    if not isinstance(historico_json, dict):
        return None

    registros_rede = (historico_json.get("rede") or {}).get("historico") or []
    timestamps: list[datetime] = []
    established: list[float] = []

    for item in registros_rede:
        if not isinstance(item, dict):
            continue
        ts = item.get("timestamp")
        if not ts:
            continue
        try:
            t = datetime.strptime(str(ts)[:19], "%Y-%m-%d %H:%M:%S")
        except Exception:
            continue
        if t.date() != report_date:
            continue
        timestamps.append(t)
        val_est = _para_float(item.get("rede_established"))
        if val_est is not None:
            established.append(val_est)

    metricas = _calcular_metricas_telemetria(timestamps, established)
    if not metricas:
        return None

    infra_hist = historico_json.get("infra") or {}
    infra_atual = (atual_json or {}).get("infra") or {}
    maquina = historico_json.get("maquina") or (atual_json or {}).get("maquina") or {}
    cpu_atual = ((atual_json or {}).get("cpu") or {}).get("atual") or {}
    ram_atual = ((atual_json or {}).get("ram") or {}).get("atual") or {}
    disco_atual = ((atual_json or {}).get("disco") or {}).get("atual") or {}

    def _infra(campo, fallback=None):
        v = infra_hist.get(campo)
        if v is None or v == "":
            v = infra_atual.get(campo)
        return v if v not in (None, "") else fallback

    return {
        "vcpus": _para_int(_infra("vcpus", cpu_atual.get("nucleos_logicos"))),
        "ram_gb": _para_float(_infra("ram_gb", ram_atual.get("total_gb"))),
        "disk_gb": _para_float(_infra("disk_gb", disco_atual.get("total_gb"))),
        "declared_monthly_cost": _para_float(_infra("declared_monthly_cost")),
        "ec2_instance_type": _infra("ec2_instance_type"),
        "ec2_region": _infra("ec2_region"),
        "ec2_operating_system": _infra("ec2_operating_system", maquina.get("os")),
        "ec2_tenancy": _infra("ec2_tenancy"),
        "ec2_preinstalled_sw": _infra("ec2_preinstalled_sw"),
        "ec2_license_model": _infra("ec2_license_model"),
        **metricas,
    }


def analyze_silver_for_instance(silver_path: Path, report_date: date):
    """Lê CSV Silver local e calcula avg_established, vcpus, ram_gb, disk_gb e downtime_minutes."""
    if not silver_path.exists():
        return None
    timestamps = []
    established = []
    vcpus = None
    ram_gb = None
    disk_gb = None
    declared_monthly_cost = None
    with silver_path.open(encoding="utf-8", newline="") as f:
        rdr = csv.DictReader(f, delimiter=";")
        last_row = None
        for r in rdr:
            ts = r.get("timestamp")
            try:
                t = datetime.strptime(ts, "%Y-%m-%d %H:%M:%S")
            except Exception:
                continue
            if t.date() != report_date:
                continue
            timestamps.append(t)
            last_row = r
            val_est = _para_float(r.get("rede_established"))
            if val_est is not None:
                established.append(val_est)
            if vcpus is None:
                vcpus = _para_int(r.get("vcpus") or r.get("cpu_nucleos_logicos") or r.get("cpu_count_logical"))
            if ram_gb is None:
                ram_gb = _para_float(r.get("ram_total_gb") or r.get("ram_gb"))
            if disk_gb is None:
                disk_gb = _para_float(r.get("disco_total_gb") or r.get("disk_gb"))
            if declared_monthly_cost is None:
                declared_monthly_cost = _para_float(r.get("declared_monthly_cost"))

    metricas = _calcular_metricas_telemetria(timestamps, established)
    if not metricas:
        return None

    result = {
        "vcpus": vcpus,
        "ram_gb": ram_gb,
        "disk_gb": disk_gb,
        "declared_monthly_cost": declared_monthly_cost,
        **metricas,
    }
    if last_row:
        result["ec2_instance_type"] = last_row.get("ec2_instance_type") or last_row.get("instance_type")
        result["ec2_region"] = last_row.get("ec2_region") or last_row.get("region")
        result["ec2_operating_system"] = last_row.get("ec2_operating_system") or last_row.get("os")
        result["ec2_tenancy"] = last_row.get("ec2_tenancy")
        result["ec2_preinstalled_sw"] = last_row.get("ec2_preinstalled_sw")
        result["ec2_license_model"] = last_row.get("ec2_license_model")
        dec = _para_float(last_row.get("declared_monthly_cost"))
        if dec is not None:
            result["declared_monthly_cost"] = dec
    return result


def compute_costs_for_instance(info: dict, pricing_res: dict, rate_used: float | None, critical_factor: float):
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
    cost_per_min = hourly / 60.0 if hourly else None

    infra_cost_during_downtime = round((cost_per_min or 0.0) * info["downtime_minutes"], 6)
    revenue_loss = (
        round(rate_used * info["avg_established"] * info["downtime_minutes"], 6)
        if rate_used and info["avg_established"]
        else 0.0
    )

    if rate_used and rate_used > 0:
        total = round(revenue_loss + infra_cost_during_downtime * 0.1 * critical_factor, 6)
        calculation_basis = "business_impact_with_infra_fraction"
    else:
        total = round(infra_cost_during_downtime * critical_factor, 6)
        calculation_basis = "infra_cost_proportional"

    return {
        "monthly_cost": monthly_cost,
        "hourly_cost": hourly,
        "cost_per_minute": round(cost_per_min, 9) if cost_per_min else None,
        "infra_cost_during_downtime": infra_cost_during_downtime,
        "estimated_revenue_loss": revenue_loss,
        "total_estimated_downtime_cost": total,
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


def _listar_entradas_gold_s3(bucket: str, report_date: date) -> list[dict]:
    """
    Lista em RAM os objetos do Bucket Gold no padrão:
      <empresa>/<identificador>/historico/<YYYY-MM-DD>.json
    Ignora pastas sem empresa ('sem_empresa', etc.).
    """
    s3 = obter_cliente_s3()
    if s3 is None:
        return []

    alvo_sufixo = f"/historico/{report_date.isoformat()}.json"
    entradas = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket):
        for obj in page.get("Contents", []):
            key = (obj.get("Key") or "").strip("/")
            if not key.endswith(alvo_sufixo):
                continue
            partes = key.split("/")
            # Esperado: <empresa>/<identificador>/historico/<YYYY-MM-DD>.json
            if len(partes) != 4 or partes[2] != "historico":
                continue
            empresa, identifier = partes[0], partes[1]
            if not _empresa_valida(empresa):
                continue
            entradas.append(
                {
                    "empresa": empresa,
                    "identifier": identifier,
                    "key_historico": key,
                    "key_atual": f"{empresa}/{identifier}/atual.json",
                    "key_dashboard": f"{empresa}/{identifier}/dashboard.json",
                }
            )
    return entradas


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
    """Atualiza o histórico consolidado por empresa de forma idempotente por data."""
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
    downtime_total = round(sum((i["info"].get("downtime_minutes") or 0.0) for i in itens_empresa), 2)
    infra_downtime_total = round(
        sum((i["costs"].get("infra_cost_during_downtime") or 0.0) for i in itens_empresa), 6
    )
    perda_receita_total = round(sum((i["costs"].get("estimated_revenue_loss") or 0.0) for i in itens_empresa), 6)
    prejuizo_total = round(
        sum((i["costs"].get("total_estimated_downtime_cost") or 0.0) for i in itens_empresa), 6
    )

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
            "downtime_total_minutos": downtime_total,
            "custo_infra_durante_downtime_total": infra_downtime_total,
            "perda_receita_estimada_total": perda_receita_total,
            "prejuizo_total_estimado": prejuizo_total,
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
    """Valida instância no BD (quando disponível), calcula preços e retorna o item da empresa."""
    if not _empresa_valida(empresa_id):
        return None

    if instancias_bd is not None:
        inst_bd = _buscar_instancia_no_mapa(instancias_bd, identifier)
        if not inst_bd or not inst_bd["ativo"]:
            print(f"[INFO] Instância '{identifier}' inativa ou não cadastrada no BD; atualização de preço ignorada.")
            return None
        rate_used = inst_bd["valor_por_established"]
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


def _executar_s3_em_memoria(report_date: date, instancias_bd: dict | None, cache: dict) -> list[str]:
    """Lê Gold diretamente do S3 em RAM (sem baixar arquivos) e grava precificação + histórico por empresa no S3."""
    if not boto3:
        raise RuntimeError("Biblioteca boto3 indisponível para leitura do Bucket Gold.")
    entradas = _listar_entradas_gold_s3(AWS_BUCKET_GOLD, report_date)
    if not entradas:
        print(f"[INFO] Nenhum histórico Gold encontrado em s3://{AWS_BUCKET_GOLD} para {report_date.isoformat()}.")
        return []

    por_empresa: dict[str, dict] = {}
    processados_norm: set[tuple[str, str]] = set()
    for ent in entradas:
        empresa_dir = ent["empresa"]
        identifier = ent["identifier"]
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
            if not infra_hist:
                atual_json = s3_get_json(AWS_BUCKET_GOLD, ent["key_atual"])

            info = analisar_gold_instancia(hist_json, atual_json, report_date)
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
        key_precificacao = f"{emp_id}/precificacao_{report_date.isoformat()}.json"
        if not s3_put_json(AWS_BUCKET_GOLD, key_precificacao, doc_precificacao):
            raise RuntimeError(f"Falha ao gravar s3://{AWS_BUCKET_GOLD}/{key_precificacao}")
        chaves_geradas.append(key_precificacao)

        key_hist = f"{emp_id}/pricing_history.json"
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


def _executar_local(report_date: date, instancias_bd: dict | None, cache: dict) -> list[str]:
    """
    Execução local padrão: prioriza DIR_GOLD (<empresa>/<identificador>/historico/<YYYY-MM-DD>.json)
    com fallback para DIR_SILVER (<empresa>/**/<identificador>_sistema.csv) e grava em
    DIR_GOLD_COSTS (igual a DIR_GOLD).
    """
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
                    info = analisar_gold_instancia(hist_json, atual_json, report_date)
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
                try:
                    info = analyze_silver_for_instance(csvfile, report_date)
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
    return date.today() - timedelta(days=1)


def main(report_date: date | None = None, force_local: bool = False):
    report_date = _resolver_report_date(report_date)
    usar_s3_ram = bool(AWS_BUCKET_GOLD) and not force_local
    cache = load_cache(use_disk=not usar_s3_ram)
    instancias_bd = carregar_instancias_bd()

    if usar_s3_ram:
        results = _executar_s3_em_memoria(report_date, instancias_bd, cache)
        destino = f"s3://{AWS_BUCKET_GOLD}"
    else:
        results = _executar_local(report_date, instancias_bd, cache)
        destino = str(DIR_GOLD_COSTS)

    print(f"Concluído ({report_date.isoformat()}): {len(results)} arquivo(s) de precificação gerado(s) em {destino}")
    return results


def _parse_args(argv=None):
    parser = argparse.ArgumentParser(description="Precificação diária TrackCommerce (Gold -> Precificação + Histórico).")
    parser.add_argument("--date", dest="report_date", help="Data de referência YYYY-MM-DD (padrão: ontem).")
    parser.add_argument("--local", action="store_true", help="Força execução em pastas locais (DIR_GOLD/DIR_SILVER).")
    return parser.parse_args(argv)


if __name__ == "__main__":
    args = _parse_args()
    data_ref = date.fromisoformat(args.report_date) if args.report_date else None
    try:
        main(report_date=data_ref, force_local=args.local)
    except Exception as exc:
        print(f"[ERRO] Falha na execução do pricing.py: {exc}", file=sys.stderr)
        sys.exit(1)
