
import csv
import datetime
import ipaddress
import json
try:
    from zoneinfo import ZoneInfo
except ImportError:
    ZoneInfo = None
import os
import platform
import re
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
import math
import random

# Importação do dotenv para carregamento de configurações do arquivo .env
try:
    from dotenv import load_dotenv
except ImportError as erro:
    print(f"\n{'=' * 100}\nErro ao carregar a biblioteca python-dotenv: {erro}\nInstale com: pip install python-dotenv\n{'=' * 100}")
    sys.exit(1)

try:
    import psutil
except ImportError as erro:
    print(f"\n{'=' * 100}\nErro ao carregar a biblioteca psutil: {erro}\nInstale com: pip install psutil\n{'=' * 100}")
    sys.exit(1)

try:
    import boto3
    from botocore.utils import InstanceMetadataRegionFetcher
except ImportError:
    boto3 = None
    InstanceMetadataRegionFetcher = None


def obter_regiao_instancia():
    """Captura a região da instância via sessão boto3 ou metadados EC2 (IMDS)."""
    if boto3 is None:
        return None
    try:
        regiao = boto3.Session().region_name
        if not regiao and InstanceMetadataRegionFetcher is not None:
            regiao = InstanceMetadataRegionFetcher(timeout=1, num_attempts=1).retrieve_region()
        return regiao or None
    except Exception:
        return None


def agora_brasilia():
    """Retorna data/hora atual sempre no fuso horário de Brasília (America/Sao_Paulo, UTC-3)."""
    if ZoneInfo is not None:
        try:
            return datetime.datetime.now(ZoneInfo("America/Sao_Paulo")).replace(tzinfo=None)
        except Exception:
            pass
    fuso_brt = datetime.timezone(datetime.timedelta(hours=-3))
    return datetime.datetime.now(datetime.timezone.utc).astimezone(fuso_brt).replace(tzinfo=None)


# configuração
# diretório padrão da aplicação


def diretorio_aplicacao():
    """Pasta onde a aplicação está (script .py ou executável empacotado)."""
    if getattr(sys, "frozen", False):
        return os.path.dirname(os.path.abspath(sys.executable))
    return os.path.dirname(os.path.abspath(__file__))


DIR_APP = diretorio_aplicacao()
os.chdir(DIR_APP)

# Carrega as variáveis do arquivo .env localizado no diretório da aplicação
caminho_env = os.path.join(DIR_APP, ".env")
load_dotenv(dotenv_path=caminho_env)


def normalizar_url_api(url):
    """Garante esquema http:// quando a URL da API vier sem protocolo (ex.: apenas IP ou host)."""
    valor = (url or "").strip().rstrip("/")
    if not valor:
        return ""
    if not re.match(r"^[a-zA-Z][a-zA-Z0-9+.-]*://", valor):
        valor = f"http://{valor.lstrip('/')}"
    return valor


TOKEN_INSTALACAO = os.getenv("TOKEN_INSTALACAO", "").strip()
API_BASE_URL = normalizar_url_api(os.getenv("API_BASE_URL", "")) or "http://localhost:3333"

DIR_BRONZE = os.path.join(DIR_APP, "track-commerce", "bronze")
os.makedirs(DIR_BRONZE, exist_ok=True)


# ==========================================================================================
# CONFIGURAÇÕES
# ==========================================================================================

SIMULAR_HISTORICO = os.getenv("SIMULAR_HISTORICO", "True").lower() in ("true", "1", "t", "yes")
SIMULACAO_MESES = int(os.getenv("SIMULACAO_MESES", "24"))
SIMULACAO_PAUSA_MES_S = int(os.getenv("SIMULACAO_PAUSA_MES_S", "20"))

INTERVALO_COLETA = max(1, int(os.getenv("INTERVALO_COLETA", "30")))  # segundos de espera entre ciclos (padrão 30s)
INTERVALO_CPU = 1          # segundos de medição do uso de CPU (bloqueante)
TOP_PROCESSOS = 50         # quantos processos gravar por ciclo (0 = todos)
TOP_PROCESSOS_IO = 10      # vagas extras para processos com maior I/O de disco

# Partições ignoradas no monitoramento
FS_IGNORADOS = {"", "squashfs", "iso9660", "udf", "overlay", "devtmpfs", "tmpfs"}

# Configurações AWS S3 via dotenv (com fallbacks padrão)
_regiao_detectada = obter_regiao_instancia()
regiao_instancia = _regiao_detectada or "Desconhecida"

AWS_ENVIAR = os.getenv("AWS_ENVIAR", "False").lower() in ("true", "1", "t", "yes")
AWS_REGION = os.getenv("AWS_REGION") or _regiao_detectada or "us-east-1"
AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID", "")
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY", "")
AWS_SESSION_TOKEN = os.getenv("AWS_SESSION_TOKEN", "")
INTERVALO_UPLOAD_S = max(30, int(os.getenv("INTERVALO_UPLOAD_S", "180")))
AWS_BUCKET_BRONZE = os.getenv("AWS_BUCKET_BRONZE", "").strip()
DECLARED_MONTHLY_COST = None
_decl = os.getenv("DECLARED_MONTHLY_COST", "").strip()
if _decl:
    try:
        DECLARED_MONTHLY_COST = float(_decl)
    except Exception:
        DECLARED_MONTHLY_COST = None

# Configurações Globalping (1 requisição por janela de 15 minutos)
GLOBALPING_TARGET = os.getenv("GLOBALPING_TARGET", "").strip()
GLOBALPING_REGIAO = os.getenv("GLOBALPING_REGIAO", "BR").strip()
INTERVALO_GLOBALPING_S = int(os.getenv("INTERVALO_GLOBALPING_S", "900"))
GLOBALPING_PACKETS = max(1, min(16, int(os.getenv("GLOBALPING_PACKETS", "4"))))
GLOBALPING_RETRY_S = max(15, int(os.getenv("GLOBALPING_RETRY_S", "60")))



print(f'''
{'=' * 100}

█████ ████   ███   ███  █   █  ███   ███  █   █ █   █ █████ ████   ███  █████ 
  █   █   █ █   █ █     █  █  █     █   █ ██ ██ ██ ██ █     █   █ █     █     
  █   ████  █████ █     ███   █     █   █ █ █ █ █ █ █ ████  ████  █     ████  
  █   █  █  █   █ █     █  █  █     █   █ █   █ █   █ █     █  █  █     █     
  █   █   █ █   █  ███  █   █  ███   ███  █   █ █   █ █████ █   █  ███  █████ 

{'=' * 100}
''')

print(f"Sistema: {platform.system()}")
print(f"Região: {regiao_instancia}")


# UUID - identificador estável da máquina e metadados EC2

_cache_metadados_ec2 = None
_ts_metadados_ec2 = None
INTERVALO_CACHE_IMDS_S = 900


def normalizar_identificador(valor):
    """Normaliza o identificador para nome canônico de pasta/arquivo (minúsculo, sem '-' ou '_')."""
    if not valor:
        return ""
    return str(valor).strip().lower().replace("-", "").replace("_", "")


def obter_metadados_ec2(timeout=1.0, forcar=False):
    """
    Tenta obter metadados EC2 via IMDSv2/v1 (com cache em memória). Retorna dicionário com:
    ec2_instance_id, ec2_instance_type, ec2_availability_zone, ec2_region, ec2_tenancy,
    ec2_public_ip, _ec2_metadata_ok.
    """
    global _cache_metadados_ec2, _ts_metadados_ec2
    agora = time.monotonic()
    if (
        not forcar
        and _cache_metadados_ec2 is not None
        and _ts_metadados_ec2 is not None
        and (agora - _ts_metadados_ec2) < INTERVALO_CACHE_IMDS_S
    ):
        return _cache_metadados_ec2

    base = "http://169.254.169.254/latest"
    headers = {}
    try:
        # IMDSv2 token
        req = urllib.request.Request(
            base + "/api/token",
            method="PUT",
            headers={"X-aws-ec2-metadata-token-ttl-seconds": "60"},
        )
        with urllib.request.urlopen(req, timeout=timeout) as r:
            token = r.read().decode("utf-8")
            if token:
                headers["X-aws-ec2-metadata-token"] = token
    except Exception:
        # token failure -> try IMDSv1 fallback
        headers = {}

    def _md(path):
        try:
            req = urllib.request.Request(base + path, headers=headers or None)
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read().decode("utf-8")
        except Exception:
            return None

    inst_id = _md("/meta-data/instance-id")
    inst_type = _md("/meta-data/instance-type") if inst_id else None
    az = _md("/meta-data/placement/availability-zone") if inst_id else None
    tenancy = (_md("/meta-data/placement/tenancy") or None) if inst_id else None
    public_ip = _md("/meta-data/public-ipv4") if inst_id else None
    doc = _md("/dynamic/instance-identity/document") if inst_id else None
    platform_meta = _md("/meta-data/platform") if inst_id else None
    region = None
    if doc:
        try:
            j = json.loads(doc)
            region = j.get("region")
        except Exception:
            region = None
    if not region and az and len(az) > 1:
        region = az[:-1]

    _cache_metadados_ec2 = {
        "ec2_instance_id": inst_id,
        "ec2_instance_type": inst_type,
        "ec2_availability_zone": az,
        "ec2_region": region,
        "ec2_tenancy": tenancy,
        "platform": platform_meta,
        "ec2_public_ip": public_ip,
        "_ec2_metadata_ok": bool(inst_id or inst_type),
    }
    _ts_metadados_ec2 = agora
    return _cache_metadados_ec2


def get_machineUUID():
    """
    Devolve um identificador estável e único da máquina.
    Em instâncias EC2, prioriza o ec2_instance_id para evitar colisão em VMs clonadas da mesma AMI.
    """
    try:
        md_inicial = obter_metadados_ec2()
        ec2_id = (md_inicial.get("ec2_instance_id") or "").strip()
        if ec2_id:
            return ec2_id

        if sys.platform == "win32":
            try:
                txt = subprocess.check_output("wmic csproduct get uuid", shell=True,
                                              stderr=subprocess.DEVNULL).decode(errors="ignore")
                linhas = [l.strip() for l in txt.splitlines() if l.strip() and l.strip().upper() != "UUID"]
                if linhas:
                    try:
                        return str(uuid.UUID(linhas[0]))
                    except ValueError:
                        return linhas[0]
            except Exception:
                pass
            return str(uuid.getnode())

        if sys.platform.startswith("linux"):
            try:
                with open("/etc/machine-id", "r", encoding="utf-8") as f:
                    machine_id = f.read().strip()
                return str(uuid.UUID(machine_id)) if len(machine_id) == 32 else machine_id
            except (FileNotFoundError, PermissionError):
                return str(uuid.getnode())

        return str(uuid.getnode())
    except Exception as e:
        print(f"Erro ao obter UUID da máquina: {e}")
        return str(uuid.getnode())


def ativar_agente(identificador):
    """Cadastra ou reativa esta máquina antes de iniciar a coleta."""
    if not TOKEN_INSTALACAO:
        print("TOKEN_INSTALACAO não foi informado no arquivo .env.")
        return None

    dados = json.dumps({
        "identificadorServidor": identificador,
        "nomeServidor": platform.node() or f"Servidor {identificador[:12]}",
        "sistemaOperacional": platform.system(),
        "plataforma": platform.platform()
    }).encode("utf-8")
    try:
        requisicao = urllib.request.Request(
            f"{API_BASE_URL}/agente/ativar",
            data=dados,
            headers={
                "Authorization": f"Bearer {TOKEN_INSTALACAO}",
                "Content-Type": "application/json"
            },
            method="POST"
        )
        with urllib.request.urlopen(requisicao, timeout=15) as resposta:
            retorno = json.loads(resposta.read().decode("utf-8"))
            print(retorno.get("mensagem", "Agente ativado com sucesso."))
            return retorno
    except urllib.error.HTTPError as erro:
        mensagem = erro.read().decode("utf-8", errors="replace")
        print(f"Falha ao ativar agente (HTTP {erro.code}): {mensagem}")
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError, ValueError) as erro:
        print(f"Falha ao conectar com a API TrackCommerce ({API_BASE_URL}): {erro}")
    return None


mach_uuid = get_machineUUID()
identificador_canonico = normalizar_identificador(mach_uuid)
print(f"Identificador da Máquina: {mach_uuid} (canônico: {identificador_canonico})")


# Para testar localmente:
# registro_agente = {
#     "id_empresa": 1,
#     "empresa": "Teste Local"
# }


# Para testar não localmente:
registro_agente = ativar_agente(str(mach_uuid))
if registro_agente is None:
    sys.exit(1)


# cabeçalhos do csv

HEADER_SISTEMA = [
    # Identificação
    "identifier", "enterprise_identifier", "enterprise_reason", "vm_nome",
    "timestamp", "hostname", "os", "platform", "region", "boot_time",
    # Hardware normalizado / EC2 metadata
    "vcpus", "ram_gb", "disk_gb",
    "ec2_instance_id", "ec2_instance_type", "ec2_availability_zone", "ec2_region",
    "ec2_tenancy", "ec2_license_model", "ec2_operating_system", "ec2_preinstalled_sw",
    "hardware_payload_source", "declared_monthly_cost",

    # CPU
    "cpu_percent", "cpu_por_nucleo", "cpu_freq_current", "cpu_freq_min", "cpu_freq_max",
    "cpu_count_logical", "cpu_count_physical", "process_count", "thread_count", "cpu_run_queue",

    # CPU Times
    "cpu_user", "cpu_system", "cpu_idle", "cpu_nice", "cpu_iowait",
    "cpu_irq", "cpu_softirq", "cpu_steal",

    # Load Average
    "load_1m", "load_5m", "load_15m",

    # RAM (bytes)
    "ram_total", "ram_available", "ram_used", "ram_free", "ram_percent",
    "ram_active", "ram_inactive", "ram_buffers", "ram_cached", "ram_shared", "ram_slab",

    # Swap (bytes)
    "swap_total", "swap_used", "swap_free", "swap_percent", "swap_sin", "swap_sout",

    # Disco Raiz
    "disk_root_total", "disk_root_used", "disk_root_free", "disk_root_percent",

    # I/O global de disco (contadores acumulados)
    "disk_read_count", "disk_write_count", "disk_read_bytes", "disk_write_bytes",
    "disk_read_time", "disk_write_time",

    # Rede (contadores acumulados)
    "network_bytes_sent", "network_bytes_recv", "network_packets_sent", "network_packets_recv",
    "network_errin", "network_errout",
    "network_dropin", "network_dropout",

    # Novas métricas de tráfego por minuto
    "network_recv_mb_min", "network_sent_mb_min",

    # Conexões ativas agregadas por estado
    "net_conn_total", "net_established", "net_time_wait", "net_close_wait", "net_none", "net_outros",

    # Rota Externa (Globalping - 15m)
    "ec2_public_ip", "globalping_regiao", "globalping_target",
    "globalping_latencia_ms", "globalping_perda_pct", "globalping_perda_pacotes",
]

HEADER_PARTICOES = [
    "identifier", "timestamp", "device", "mountpoint", "fstype",
    "total", "used", "free", "percent",
]

HEADER_PROCESSOS = [
    "identifier", "timestamp", "pid", "ppid", "name", "username", "status",
    "cpu_percent", "memory_percent", "memory_rss_mb", "memory_vms_mb",
    "num_threads", "read_bytes", "write_bytes", "create_time"
]

HEADER_CONEXOES_REDE = [
    "identifier", "timestamp", "pid", "type", "family",
    "local_ip", "local_port", "remote_ip", "remote_port", "status"
]


def obter_caminhos_dia(data_ref=None):
    """
    Retorna a data de referência (YYYY-MM-DD) e os caminhos particionados por dia.
    Evita crescimento infinito dos CSVs e mantém a ordem de envio (auxiliares antes de sistema).
    """
    data_str = data_ref or agora_brasilia().strftime("%Y-%m-%d")
    pasta_dia = os.path.join(DIR_BRONZE, data_str)
    os.makedirs(pasta_dia, exist_ok=True)
    return data_str, {
        "particoes": os.path.join(pasta_dia, f"{identificador_canonico}_particoes.csv"),
        "processos": os.path.join(pasta_dia, f"{identificador_canonico}_processos.csv"),
        "conexoes_rede": os.path.join(pasta_dia, f"{identificador_canonico}_conexoes_rede.csv"),
        "sistema": os.path.join(pasta_dia, f"{identificador_canonico}_sistema.csv"),
    }


def gravar_csv(caminho, cabecalho, linhas):
    """Acrescenta linhas ao CSV e escreve o cabeçalho se o arquivo for novo/vazio."""
    if not linhas:
        return
    arquivo_vazio = not os.path.exists(caminho) or os.path.getsize(caminho) == 0
    with open(caminho, "a", newline="", encoding="utf-8") as csvfile:
        writer = csv.writer(csvfile, delimiter=";")
        if arquivo_vazio:
            writer.writerow(cabecalho)
        writer.writerows(linhas)


# ENVIO OPCIONAL AO S3 (boto3)

_cliente_s3 = None
_s3_desativado = False


def obter_cliente_s3():
    global _cliente_s3, _s3_desativado
    if _cliente_s3 is not None or _s3_desativado:
        return _cliente_s3
    if not AWS_ENVIAR:
        _s3_desativado = True
        return None
    if boto3 is None:
        print("[AVISO] AWS_ENVIAR=True, mas boto3 não está instalado. Envio ao S3 desativado.")
        _s3_desativado = True
        return None
    if not AWS_BUCKET_BRONZE:
        print("[AVISO] AWS_BUCKET_BRONZE ausente. Envio ao S3 desativado.")
        _s3_desativado = True
        return None
    try:
        if AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY:
            _cliente_s3 = boto3.client(
                "s3",
                aws_access_key_id=AWS_ACCESS_KEY_ID,
                aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
                aws_session_token=AWS_SESSION_TOKEN or None,
                region_name=AWS_REGION,
            )
        else:
            # Usa automaticamente a IAM Role da EC2 (LabRole) ou ~/.aws/credentials
            _cliente_s3 = boto3.client("s3", region_name=AWS_REGION)
    except Exception as erro:
        print(f"[AVISO] Não foi possível criar o cliente S3: {erro}")
        _s3_desativado = True
    return _cliente_s3


def enviar_arquivos_s3(data_ref=None):
    """
    Envia os CSVs do dia ao S3 Bronze em <empresa>/<id_canonico>/<YYYY-MM-DD>/<arquivo>.csv.
    Opção A: envia os arquivos auxiliares primeiro e _sistema.csv por último para que o
    gatilho da Lambda (Suffix=_sistema.csv) dispare apenas 1 vez já com todos os dados prontos.
    """
    empresa = str(registro_agente.get("id_empresa") or "")
    if not empresa.isdecimal():
        print("[AVISO] ID de empresa inválido; CSVs mantidos apenas localmente.")
        return
    cliente = obter_cliente_s3()
    if cliente is None:
        return

    data_str, caminhos = obter_caminhos_dia(data_ref)
    ordem_upload = [
        caminhos["particoes"],
        caminhos["processos"],
        caminhos["conexoes_rede"],
        caminhos["sistema"],
    ]
    for caminho in ordem_upload:
        if not os.path.isfile(caminho):
            continue
        chave = f"{empresa}/{identificador_canonico}/{data_str}/{os.path.basename(caminho)}"
        try:
            cliente.upload_file(caminho, AWS_BUCKET_BRONZE, chave)
            print(f"[S3] Enviado: s3://{AWS_BUCKET_BRONZE}/{chave}")
        except Exception as erro:
            print(f"[AVISO] Falha ao enviar {caminho} ao S3: {erro}")


# coletas detalhadas


def coletar_particoes(timestamp):
    linhas, vistos = [], set()
    for p in psutil.disk_partitions(all=False):
        if p.device in vistos or p.fstype.lower() in FS_IGNORADOS or "cdrom" in p.opts:
            continue
        try:
            uso = psutil.disk_usage(p.mountpoint)
        except (PermissionError, OSError):
            continue
        vistos.add(p.device)
        linhas.append([mach_uuid, timestamp, p.device, p.mountpoint, p.fstype,
                       uso.total, uso.used, uso.free, uso.percent])
    return linhas


def coletar_fila_cpu(nucleos_logicos=None):
    """
    Mede threads prontas aguardando CPU sem dependências externas.
    - Linux: lê procs_running de /proc/stat e desconta as em execução (até os núcleos lógicos).
    - Windows: consulta Processor Queue Length via pdh.dll nativo (ctypes).
    - Outros sistemas: retorna None (indisponível).
    """
    if sys.platform.startswith("linux"):
        try:
            with open("/proc/stat", "r", encoding="utf-8") as f:
                for linha in f:
                    if linha.startswith("procs_running "):
                        executaveis = int(linha.split()[1])
                        ativos = max(1, int(nucleos_logicos or 1))
                        return max(0, executaveis - ativos)
        except Exception:
            return None
        return None

    if sys.platform == "win32":
        try:
            import ctypes
            from ctypes import wintypes

            pdh = ctypes.windll.pdh
            query = ctypes.c_void_p()
            counter = ctypes.c_void_p()
            if pdh.PdhOpenQueryW(None, 0, ctypes.byref(query)) != 0:
                return None
            try:
                caminho = r"\System\Processor Queue Length"
                if pdh.PdhAddEnglishCounterW(query, caminho, 0, ctypes.byref(counter)) != 0:
                    return None
                if pdh.PdhCollectQueryData(query) != 0:
                    return None

                class PDH_FMT_COUNTERVALUE(ctypes.Structure):
                    _fields_ = [("CStatus", wintypes.DWORD), ("longValue", ctypes.c_long)]

                valor = PDH_FMT_COUNTERVALUE()
                # PDH_FMT_LONG = 0x00000100
                if pdh.PdhGetFormattedCounterValue(counter, 0x00000100, None, ctypes.byref(valor)) != 0:
                    return None
                return max(0, int(valor.longValue))
            finally:
                pdh.PdhCloseQuery(query)
        except Exception:
            return None

    return None


def coletar_processos(timestamp):
    atributos = ["pid", "ppid", "name", "username", "status", "cpu_percent",
                 "memory_percent", "memory_info", "num_threads", "io_counters", "create_time"]
    linhas = []
    for proc in psutil.process_iter(attrs=atributos, ad_value=None):
        try:
            info = proc.info
            mem = info.get("memory_info")
            io = info.get("io_counters")
            rss_mb = round(mem.rss / (1024 ** 2), 2) if mem and getattr(mem, "rss", None) else None
            vms_mb = round(mem.vms / (1024 ** 2), 2) if mem and getattr(mem, "vms", None) else None
            cpu = info.get("cpu_percent")
            ram = info.get("memory_percent")
            ct = info.get("create_time")
            inicio_proc = (
                datetime.datetime.fromtimestamp(ct).strftime("%Y-%m-%d %H:%M:%S")
                if ct is not None else None
            )

            linhas.append([
                mach_uuid, timestamp, info.get("pid"), info.get("ppid"), info.get("name"),
                info.get("username"), info.get("status"),
                round(cpu, 2) if cpu is not None else None,
                round(ram, 2) if ram is not None else None,
                rss_mb, vms_mb, info.get("num_threads"),
                getattr(io, "read_bytes", None) if io else None,
                getattr(io, "write_bytes", None) if io else None,
                inicio_proc
            ])
        except (psutil.NoSuchProcess, psutil.AccessDenied, psutil.ZombieProcess, OSError):
            continue

    linhas.sort(key=lambda l: -((l[7] or 0) + (l[8] or 0)))
    if not TOP_PROCESSOS:
        return linhas

    # Recorte principal por CPU% + RAM%
    selecionadas = linhas[:TOP_PROCESSOS]

    # Reserva vagas extras para os maiores consumidores de I/O de disco (read_bytes + write_bytes),
    # evitando perder processos pesados em disco que usam pouca CPU/RAM (ex.: backup, logs)
    ids_selecionados = {id(l) for l in selecionadas}
    candidatos_io = [l for l in linhas[TOP_PROCESSOS:] if id(l) not in ids_selecionados]
    candidatos_io.sort(key=lambda l: -((l[12] or 0) + (l[13] or 0)))
    return selecionadas + candidatos_io[:TOP_PROCESSOS_IO]


def coletar_conexoes_detalhadas(timestamp):
    """Gera linhas com detalhes de cada conexão ativa na máquina."""
    linhas = []
    try:
        conexoes = psutil.net_connections(kind="inet")
        for conn in conexoes:
            local_ip = conn.laddr.ip if conn.laddr else None
            local_port = conn.laddr.port if conn.laddr else None
            remote_ip = conn.raddr.ip if conn.raddr else None
            remote_port = conn.raddr.port if conn.raddr else None

            fam = "IPv4" if conn.family == socket.AF_INET else ("IPv6" if conn.family == getattr(socket, "AF_INET6", -1) else str(conn.family))
            tp = "TCP" if conn.type == socket.SOCK_STREAM else ("UDP" if conn.type == socket.SOCK_DGRAM else str(conn.type))

            linhas.append([
                mach_uuid, timestamp, conn.pid, tp, fam,
                local_ip, local_port, remote_ip, remote_port, conn.status
            ])
    except (psutil.AccessDenied, OSError, NotImplementedError):
        pass
    return linhas


def contar_conexoes_resumo():
    vazio = {"total": None, "established": None, "time_wait": None,
             "close_wait": None, "none": None, "outros": None}
    try:
        conexoes = psutil.net_connections(kind="tcp")
    except (psutil.AccessDenied, OSError, NotImplementedError):
        return vazio
    estados = {}
    for c in conexoes:
        estados[c.status] = estados.get(c.status, 0) + 1
    principais = {k: estados.get(v, 0) for k, v in
                  (("established", "ESTABLISHED"), ("time_wait", "TIME_WAIT"),
                   ("close_wait", "CLOSE_WAIT"), ("none", "NONE"))}
    total = len(conexoes)
    return {"total": total, **principais, "outros": total - sum(principais.values())}


ultima_amostra_rede = None

_ultimo_globalping_sucesso_ts = None
_ultima_tentativa_globalping_ts = None
_ultimo_globalping_dado = None
_cache_ipv4_externo = None
_ts_ipv4_externo = None
INTERVALO_CACHE_IP_EXTERNO_S = 900
INTERVALO_RETRY_IP_EXTERNO_S = 60
SERVICOS_IPV4_EXTERNOS = (
    "https://api.ipify.org",
    "https://checkip.amazonaws.com",
)


def obter_ipv4_publico_externo(timeout=3.0, forcar=False):
    """
    Descobre o IPv4 público da própria máquina fora da AWS (Linux, Windows ou macOS)
    consultando serviços IPv4-only com cache em memória (15 min) e retry curto (60s) em falha.
    """
    global _cache_ipv4_externo, _ts_ipv4_externo
    agora = time.monotonic()
    if not forcar and _ts_ipv4_externo is not None:
        ttl = INTERVALO_CACHE_IP_EXTERNO_S if _cache_ipv4_externo else INTERVALO_RETRY_IP_EXTERNO_S
        if (agora - _ts_ipv4_externo) < ttl:
            return _cache_ipv4_externo

    ip_encontrado = None
    for url in SERVICOS_IPV4_EXTERNOS:
        try:
            req = urllib.request.Request(
                url,
                headers={"User-Agent": "TrackCommerce-Captura/1.0"},
                method="GET",
            )
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                candidato = resp.read().decode("utf-8", errors="ignore").strip()
            ip_valido = ipaddress.IPv4Address(candidato)
            if not (ip_valido.is_private or ip_valido.is_loopback or ip_valido.is_link_local):
                ip_encontrado = str(ip_valido)
                break
        except Exception:
            continue

    _cache_ipv4_externo = ip_encontrado
    _ts_ipv4_externo = agora
    return ip_encontrado


def resolver_alvo_globalping(md):
    """
    Define em tempo de execução o alvo que o Globalping irá pingar, nesta ordem:
    1) GLOBALPING_TARGET (override manual opcional via .env)
    2) ec2_public_ip (metadados IMDS da própria instância EC2)
    3) IPv4 público externo (api.ipify.org -> checkip.amazonaws.com) para Linux/Windows fora da AWS
    """
    if GLOBALPING_TARGET:
        return GLOBALPING_TARGET
    ip_ec2 = md.get("ec2_public_ip") if isinstance(md, dict) else None
    if ip_ec2:
        return ip_ec2
    return obter_ipv4_publico_externo()


def consultar_globalping_unico(target_host, regiao="BR"):
    """Faz 1 única medição de ping na API Globalping e retorna um resultado consolidado."""
    if not target_host:
        return None
    try:
        payload = json.dumps({
            "type": "ping",
            "target": target_host,
            "measurementOptions": {"packets": GLOBALPING_PACKETS},
            "locations": [{"country": regiao, "limit": 1}],
        }).encode("utf-8")
        req_create = urllib.request.Request(
            "https://api.globalping.io/v1/measurements",
            data=payload,
            headers={"Content-Type": "application/json", "User-Agent": "TrackCommerce-Captura/1.0"},
            method="POST",
        )
        with urllib.request.urlopen(req_create, timeout=10) as resp:
            criado = json.loads(resp.read().decode("utf-8"))
        measurement_id = criado.get("id")
        if not measurement_id:
            print(f"[AVISO Globalping] API não retornou ID da medição para {target_host}.")
            return None

        status_final = "in-progress"
        for _ in range(25):
            time.sleep(0.8)
            req_poll = urllib.request.Request(
                f"https://api.globalping.io/v1/measurements/{measurement_id}",
                headers={"User-Agent": "TrackCommerce-Captura/1.0"},
                method="GET",
            )
            with urllib.request.urlopen(req_poll, timeout=10) as resp_poll:
                medicao = json.loads(resp_poll.read().decode("utf-8"))
            status_final = medicao.get("status")
            if status_final == "finished" and medicao.get("results"):
                stats_list = [r.get("result", {}).get("stats") for r in medicao["results"] if r.get("result", {}).get("stats")]
                if not stats_list:
                    print(f"[AVISO Globalping] Medição {measurement_id} ({target_host}) finalizou sem estatísticas.")
                    return None
                latencias_validas = [float(s["avg"]) for s in stats_list if s.get("avg") is not None]
                latencia = round(sum(latencias_validas) / len(latencias_validas), 2) if latencias_validas else None
                perda_pct = round(sum(float(s.get("loss") or 0) for s in stats_list) / len(stats_list), 2)
                perda_pacotes = int(sum(int(s.get("drop") or 0) for s in stats_list))
                latencia_txt = f"{latencia}ms" if latencia is not None else "N/A"
                print(f"[Globalping] {target_host} ({regiao}): latência={latencia_txt}, perda={perda_pacotes} pcts ({perda_pct}%)")
                return {
                    "regiao": regiao,
                    "target": target_host,
                    "latencia_ms": latencia,
                    "perda_pct": perda_pct,
                    "perda_pacotes": perda_pacotes,
                }
        print(f"[AVISO Globalping] Medição {measurement_id} para {target_host} não finalizou a tempo (status={status_final}).")
    except Exception as erro:
        print(f"[AVISO Globalping] Falha ao consultar rota externa ({target_host}): {erro}")
    return None


PING_LOCAL_TARGETS = ("1.1.1.1", "8.8.8.8")


def _interpretar_saida_ping_local(saida, pacotes_enviados):
    """Extrai (latencia_ms, perda_pct, perda_pacotes) da saída do ping em Linux, macOS ou Windows (PT/EN)."""
    if not saida:
        return None, 100.0, pacotes_enviados

    # 1) Pacotes recebidos / perdidos
    recebidos = None
    m_unix = re.search(r"(\d+)\s+packets?\s+transmitted,\s+(\d+)\s+(?:packets?\s+)?received", saida, re.IGNORECASE)
    if not m_unix:
        m_unix = re.search(r"(\d+)\s+pacotes?\s+transmitidos,\s+(\d+)\s+recebidos", saida, re.IGNORECASE)
    if m_unix:
        pacotes_enviados = max(1, int(m_unix.group(1)))
        recebidos = int(m_unix.group(2))
    else:
        m_win = re.search(
            r"(?:Sent|Enviados)\s*=\s*(\d+),\s*(?:Received|Recebidos)\s*=\s*(\d+),\s*(?:Lost|Perdidos)\s*=\s*(\d+)",
            saida,
            re.IGNORECASE,
        )
        if m_win:
            pacotes_enviados = max(1, int(m_win.group(1)))
            recebidos = int(m_win.group(2))

    # 2) Tempos individuais por resposta (funciona em qualquer idioma Linux/macOS/Windows)
    tempos_individuais = []
    for m in re.finditer(r"(?:time|tempo)\s*([=<])\s*(\d+(?:[.,]\d+)?)\s*ms", saida, re.IGNORECASE):
        op, num_txt = m.group(1), m.group(2).replace(",", ".")
        try:
            val = float(num_txt)
            if op == "<" and val == 1.0:
                val = 0.5
            tempos_individuais.append(val)
        except ValueError:
            pass

    if recebidos is None:
        recebidos = min(pacotes_enviados, len(tempos_individuais))

    perda_pacotes = max(0, pacotes_enviados - recebidos)
    perda_pct = round((perda_pacotes / max(1, pacotes_enviados)) * 100.0, 2)

    # 3) Latência média (resumo Linux/macOS, resumo Windows ou média dos tempos individuais)
    latencia = None
    m_rtt = re.search(
        r"(?:rtt|round-trip)\s+min/avg/max/(?:mdev|stddev)\s*=\s*[\d.,]+/([\d.,]+)/",
        saida,
        re.IGNORECASE,
    )
    if m_rtt:
        latencia = round(float(m_rtt.group(1).replace(",", ".")), 2)
    else:
        m_win_avg = re.search(r"(?:Average|M[eé]dia)\s*=\s*(\d+(?:[.,]\d+)?)\s*ms", saida, re.IGNORECASE)
        if m_win_avg:
            latencia = round(float(m_win_avg.group(1).replace(",", ".")), 2)
        elif tempos_individuais:
            latencia = round(sum(tempos_individuais) / len(tempos_individuais), 2)

    return latencia, perda_pct, perda_pacotes


def consultar_ping_local_saida(regiao="BR", pacotes=None):
    """
    Fallback para máquinas comuns (Linux/Windows/macOS fora da AWS atrás de NAT/CGNAT):
    mede latência e perda de pacotes de saída (máquina -> internet) usando ping nativo do SO.
    """
    qtd = max(1, min(16, int(pacotes or GLOBALPING_PACKETS)))
    sistema = platform.system().lower()
    alvos_env = os.getenv("PING_LOCAL_TARGET", "").strip()
    alvos = (alvos_env,) if alvos_env else PING_LOCAL_TARGETS
    ultimo_resultado = None

    for host in alvos:
        if sistema.startswith("win"):
            cmd = ["ping", "-n", str(qtd), "-w", "2000", host]
        elif sistema == "darwin":
            cmd = ["ping", "-c", str(qtd), "-W", "2000", host]
        else:
            cmd = ["ping", "-c", str(qtd), "-W", "2", host]

        try:
            proc = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                encoding="utf-8",
                errors="ignore",
                timeout=max(10, qtd * 3 + 4),
            )
            saida = (proc.stdout or "") + "\n" + (proc.stderr or "")
            latencia, perda_pct, perda_pacotes = _interpretar_saida_ping_local(saida, qtd)
            resultado = {
                "regiao": regiao,
                "target": host,
                "latencia_ms": latencia,
                "perda_pct": perda_pct,
                "perda_pacotes": perda_pacotes,
            }
            ultimo_resultado = resultado
            if latencia is not None:
                print(f"[Ping Local] {host} (saída): latência={latencia}ms, perda={perda_pacotes} pcts ({perda_pct}%)")
                return resultado
        except Exception as erro:
            print(f"[AVISO Ping Local] Falha ao executar ping de saída ({host}): {erro}")

    if ultimo_resultado is not None:
        print(
            f"[Ping Local] {ultimo_resultado['target']} (saída): latência=N/A, "
            f"perda={ultimo_resultado['perda_pacotes']} pcts ({ultimo_resultado['perda_pct']}%)"
        )
    return ultimo_resultado


def obter_globalping_15m(target_host, regiao="BR", permitir_fallback_local=False):
    """Garante no máximo 1 consulta bem-sucedida por janela de 15 minutos, com retry curto em falha e fallback local fora de EC2."""
    global _ultimo_globalping_sucesso_ts, _ultima_tentativa_globalping_ts, _ultimo_globalping_dado
    if not target_host and not permitir_fallback_local:
        return None
    agora = time.monotonic()
    precisa_atualizar = (
        _ultimo_globalping_sucesso_ts is None
        or (agora - _ultimo_globalping_sucesso_ts) >= INTERVALO_GLOBALPING_S
    )
    pode_tentar = (
        _ultima_tentativa_globalping_ts is None
        or (agora - _ultima_tentativa_globalping_ts) >= GLOBALPING_RETRY_S
    )
    if precisa_atualizar and pode_tentar:
        _ultima_tentativa_globalping_ts = agora
        resultado = consultar_globalping_unico(target_host, regiao) if target_host else None
        if permitir_fallback_local and (resultado is None or resultado.get("latencia_ms") is None):
            print("[Globalping] Sem resposta externa (NAT/CGNAT); executando ping local de saída...")
            resultado_local = consultar_ping_local_saida(regiao)
            if resultado_local is not None:
                resultado = resultado_local
        if resultado is not None:
            _ultimo_globalping_sucesso_ts = agora
            _ultimo_globalping_dado = resultado
    return _ultimo_globalping_dado


def coletar_ciclo():
    global ultima_amostra_rede

    timestamp = agora_brasilia().strftime("%Y-%m-%d %H:%M:%S")

    # CPU
    por_nucleo = psutil.cpu_percent(interval=INTERVALO_CPU, percpu=True)
    cpu_percent = round(sum(por_nucleo) / len(por_nucleo), 1) if por_nucleo else None
    freq = psutil.cpu_freq()
    tempos = psutil.cpu_times()

    # Memória e Swap
    memoria = psutil.virtual_memory()
    swap = psutil.swap_memory()

    # Disco Raiz
    try:
        root_disk = psutil.disk_usage(os.path.abspath(os.sep))
        d_root_total, d_root_used, d_root_free, d_root_pct = (
            root_disk.total, root_disk.used, root_disk.free, root_disk.percent
        )
    except Exception:
        d_root_total = d_root_used = d_root_free = d_root_pct = None

    disk_io = psutil.disk_io_counters()
    rede = psutil.net_io_counters()

    # NOVO: Cálculo do tráfego de rede em MB/min
    agora_rede = time.monotonic()

    network_recv_mb_min = None
    network_sent_mb_min = None

    if rede is not None:
        if ultima_amostra_rede is not None:
            anterior_t, anterior_recv, anterior_sent = ultima_amostra_rede

            segundos = agora_rede - anterior_t

            delta_recv = rede.bytes_recv - anterior_recv
            delta_sent = rede.bytes_sent - anterior_sent

            if segundos > 0 and delta_recv >= 0 and delta_sent >= 0:
                network_recv_mb_min = round(
                    delta_recv / (1024 ** 2) * 60 / segundos, 3
                )

                network_sent_mb_min = round(
                    delta_sent / (1024 ** 2) * 60 / segundos, 3
                )

        ultima_amostra_rede = (
            agora_rede,
            rede.bytes_recv,
            rede.bytes_sent
        )

    # Load Average
    try:
        load_1m, load_5m, load_15m = psutil.getloadavg()
    except (AttributeError, OSError):
        load_1m = load_5m = load_15m = None

    # Contagem total de Threads
    try:
        total_threads = sum(
            p.info["num_threads"]
            for p in psutil.process_iter(attrs=["num_threads"])
            if p.info.get("num_threads")
        )
    except Exception:
        total_threads = None

    conexoes_resumo = contar_conexoes_resumo()
    conexoes_detalhadas = coletar_conexoes_detalhadas(timestamp)
    processos = coletar_processos(timestamp)
    particoes = coletar_particoes(timestamp)
    # hardware normalizado e detecção EC2
    try:
        vcpus = int(psutil.cpu_count(logical=True) or 1)
    except Exception:
        vcpus = None
    cpu_run_queue = coletar_fila_cpu(vcpus)
    try:
        ram_gb = round(memoria.total / (1024 ** 3), 2) if memoria and getattr(memoria, "total", None) else None
    except Exception:
        ram_gb = None
    try:
        disk_gb = round(d_root_total / (1024 ** 3), 2) if d_root_total is not None else None
    except Exception:
        disk_gb = None
    md = obter_metadados_ec2()
    ec2_ok = md.get("_ec2_metadata_ok", False)
    target_globalping = resolver_alvo_globalping(md)
    permitir_fallback_local = (not ec2_ok) and (not GLOBALPING_TARGET)
    gp = obter_globalping_15m(
        target_globalping,
        GLOBALPING_REGIAO,
        permitir_fallback_local=permitir_fallback_local,
    ) or {}

    dados = {
        "identifier": mach_uuid,
        "enterprise_identifier": registro_agente.get("id_empresa"),
        "enterprise_reason": registro_agente.get("empresa"),
        "vm_nome": platform.node(),
        "timestamp": timestamp,
        "hostname": platform.node(),
        "os": platform.system(),
        "platform": platform.platform(),
        "region": regiao_instancia,
        "boot_time": psutil.boot_time(),
        # normalized hardware & EC2 metadata (may be None)
        "vcpus": vcpus,
        "ram_gb": ram_gb,
        "disk_gb": disk_gb,
        "ec2_instance_id": md.get("ec2_instance_id"),
        "ec2_instance_type": md.get("ec2_instance_type"),
        "ec2_availability_zone": md.get("ec2_availability_zone"),
        "ec2_region": md.get("ec2_region"),
        "ec2_tenancy": md.get("ec2_tenancy"),
        "ec2_license_model": None,
        # operacional system and preinstalled software hints for Pricing API
        "ec2_operating_system": (
            "Windows" if platform.system().lower().startswith("win") else
            ("Linux" if platform.system().lower().startswith("linux") else platform.system())
        ),
        "ec2_preinstalled_sw": None,
        "hardware_payload_source": "imds" if ec2_ok else "local_psutil",
        # optional declared monthly cost provided via environment variable (float) or None
        "declared_monthly_cost": DECLARED_MONTHLY_COST,

        # CPU
        "cpu_percent": cpu_percent,
        "cpu_por_nucleo": "|".join(str(v) for v in por_nucleo),
        "cpu_freq_current": getattr(freq, "current", None),
        "cpu_freq_min": getattr(freq, "min", None),
        "cpu_freq_max": getattr(freq, "max", None),
        "cpu_count_logical": psutil.cpu_count(logical=True),
        "cpu_count_physical": psutil.cpu_count(logical=False),
        "process_count": len(psutil.pids()),
        "thread_count": total_threads,
        "cpu_run_queue": cpu_run_queue,

        # CPU Times
        "cpu_user": getattr(tempos, "user", None),
        "cpu_system": getattr(tempos, "system", None),
        "cpu_idle": getattr(tempos, "idle", None),
        "cpu_nice": getattr(tempos, "nice", None),
        "cpu_iowait": getattr(tempos, "iowait", None),
        "cpu_irq": getattr(tempos, "irq", None),
        "cpu_softirq": getattr(tempos, "softirq", None),
        "cpu_steal": getattr(tempos, "steal", None),

        # Load Average
        "load_1m": load_1m,
        "load_5m": load_5m,
        "load_15m": load_15m,

        # RAM
        "ram_total": memoria.total,
        "ram_available": memoria.available,
        "ram_used": memoria.used,
        "ram_free": memoria.free,
        "ram_percent": memoria.percent,
        "ram_active": getattr(memoria, "active", None),
        "ram_inactive": getattr(memoria, "inactive", None),
        "ram_buffers": getattr(memoria, "buffers", None),
        "ram_cached": getattr(memoria, "cached", None),
        "ram_shared": getattr(memoria, "shared", None),
        "ram_slab": getattr(memoria, "slab", None),

        # Swap
        "swap_total": swap.total,
        "swap_used": swap.used,
        "swap_free": swap.free,
        "swap_percent": swap.percent,
        "swap_sin": swap.sin,
        "swap_sout": swap.sout,

        # Disco Raiz
        "disk_root_total": d_root_total,
        "disk_root_used": d_root_used,
        "disk_root_free": d_root_free,
        "disk_root_percent": d_root_pct,

        # I/O de Disco
        "disk_read_count": getattr(disk_io, "read_count", None),
        "disk_write_count": getattr(disk_io, "write_count", None),
        "disk_read_bytes": getattr(disk_io, "read_bytes", None),
        "disk_write_bytes": getattr(disk_io, "write_bytes", None),
        "disk_read_time": getattr(disk_io, "read_time", None),
        "disk_write_time": getattr(disk_io, "write_time", None),

        # Rede
        "network_bytes_sent": rede.bytes_sent,
        "network_bytes_recv": rede.bytes_recv,
        "network_packets_sent": rede.packets_sent,
        "network_packets_recv": rede.packets_recv,
        "network_errin": rede.errin,
        "network_errout": rede.errout,
        "network_dropin": rede.dropin,
        "network_dropout": rede.dropout,

        # NOVO: Tráfego em MB/min
        "network_recv_mb_min": network_recv_mb_min,
        "network_sent_mb_min": network_sent_mb_min,

        # Conexões ativas agregadas por estado
        "net_conn_total": conexoes_resumo["total"],
        "net_established": conexoes_resumo["established"],
        "net_time_wait": conexoes_resumo["time_wait"],
        "net_close_wait": conexoes_resumo["close_wait"],
        "net_none": conexoes_resumo["none"],
        "net_outros": conexoes_resumo["outros"],

        # Rota Externa (Globalping - 15m)
        "ec2_public_ip": md.get("ec2_public_ip"),
        "globalping_regiao": gp.get("regiao") if gp else (GLOBALPING_REGIAO if target_globalping else None),
        "globalping_target": gp.get("target") if gp else target_globalping,
        "globalping_latencia_ms": gp.get("latencia_ms"),
        "globalping_perda_pct": gp.get("perda_pct"),
        "globalping_perda_pacotes": gp.get("perda_pacotes"),
    }

    data_str, caminhos = obter_caminhos_dia(timestamp[:10])
    gravar_csv(caminhos["particoes"], HEADER_PARTICOES, particoes)
    gravar_csv(caminhos["processos"], HEADER_PROCESSOS, processos)
    gravar_csv(caminhos["conexoes_rede"], HEADER_CONEXOES_REDE, conexoes_detalhadas)
    gravar_csv(caminhos["sistema"], HEADER_SISTEMA, [[dados.get(c) for c in HEADER_SISTEMA]])

    print(f"[{timestamp}] CPU={cpu_percent}% | RAM={memoria.percent:.1f}% | "
          f"Disco Raiz={d_root_pct}% | Conexões={len(conexoes_detalhadas)} | Processos={len(processos)}")
    return data_str


# ==========================================================================================
# SIMULAÇÃO HISTÓRICA (ÚLTIMOS 24 MESES - CAPTURA DE 3 EM 3 MIN)
# ==========================================================================================

# Pesos sazonais típicos de e-commerce no Brasil (mês -> multiplicador de carga/alertas)
PESO_MENSAL_ECOMMERCE = {
    1: 0.72,   # Janeiro (pós-festas)
    2: 0.78,   # Fevereiro
    3: 0.96,   # Março (Dia do Consumidor)
    4: 0.92,   # Abril (Páscoa)
    5: 1.28,   # Maio (Dia das Mães)
    6: 1.18,   # Junho (Dia dos Namorados)
    7: 0.85,   # Julho
    8: 1.08,   # Agosto (Dia dos Pais)
    9: 0.90,   # Setembro
    10: 1.15,  # Outubro (Dia das Crianças)
    11: 1.70,  # Novembro (11.11 + Black Friday + Cyber Monday)
    12: 1.55,  # Dezembro (12.12 + Natal)
}

FERIADOS_E_PICOS_FIXOS = {
    (1, 1),    # Ano Novo
    (3, 15),   # Dia do Consumidor
    (4, 21),   # Tiradentes
    (5, 1),    # Dia do Trabalho
    (6, 12),   # Dia dos Namorados
    (9, 7),    # Independência
    (10, 12),  # Dia das Crianças
    (11, 2),   # Finados
    (11, 11),  # 11.11
    (11, 15),  # Proclamação da República
    (11, 20),  # Consciência Negra
    (12, 12),  # 12.12
    (12, 25),  # Natal
}


def _eh_feriado_ou_pico_ecommerce(dia):
    """Identifica feriados nacionais e grandes datas comerciais móveis (Mães, Pais, Black Friday)."""
    if (dia.month, dia.day) in FERIADOS_E_PICOS_FIXOS:
        return True
    # Dia das Mães: 2º domingo de maio
    if dia.month == 5 and dia.weekday() == 6 and 8 <= dia.day <= 14:
        return True
    # Dia dos Pais: 2º domingo de agosto
    if dia.month == 8 and dia.weekday() == 6 and 8 <= dia.day <= 14:
        return True
    # Black Friday: 4ª sexta-feira de novembro (e fim de semana/Cyber Monday próximos)
    if dia.month == 11 and 22 <= dia.day <= 30 and dia.weekday() in (4, 5, 6, 0):
        return True
    return False


def _sortear_janela_alerta(preferir_noite=True, duracao_min=None):
    """
    Sorteia uma janela (inicio_min, fim_min) em minutos do dia.
    Quando preferir_noite=True, ~75% das janelas caem próximas de 20h-22h (1170..1350).
    """
    dur = duracao_min or random.choice([18, 24, 30, 45, 60])
    if preferir_noite and random.random() < 0.75:
        ini = random.randint(1170, 1320)  # 19:30 até 22:00
    else:
        ini = random.randint(660, 1170)   # 11:00 até 19:30
    ini = (ini // 3) * 3
    fim = min(1440, ini + dur)
    return (ini, fim)


def _minuto_em_janelas(minuto_dia, janelas):
    return any(ini <= minuto_dia < fim for ini, fim in janelas)


def GerarAlerta(dia, fator_mes=1.0):
    """
    Planeja os eventos do dia conforme sazonalidade mensal, fim de semana e feriados.
    Retorna dicionário com janelas de alerta por componente e janelas de downtime (>= 6 min).
    """
    eh_fds = dia.weekday() >= 5
    eh_feriado = _eh_feriado_ou_pico_ecommerce(dia)

    mult_dia = fator_mes
    if eh_fds:
        mult_dia *= 1.45   # mais alertas nos finais de semana
    if eh_feriado:
        mult_dia *= 1.75   # picos em feriados / datas comerciais

    # Probabilidades diárias calibradas por componente
    prob_cpu = min(0.85, 0.14 * mult_dia * (1.35 if eh_feriado else 1.0))
    prob_ram = min(0.80, 0.10 * mult_dia * (1.80 if eh_feriado else 1.0))
    prob_rede = min(0.75, 0.12 * mult_dia)
    prob_downtime = min(0.45, 0.045 * mult_dia)

    janelas_cpu = []
    janelas_ram = []
    janelas_rede = []
    janelas_downtime = []

    if random.random() < prob_cpu:
        janelas_cpu.append(_sortear_janela_alerta(preferir_noite=True))
        # Em feriados ou fins de semana pesados, pode haver uma 2ª janela no dia
        if (eh_feriado or eh_fds) and random.random() < 0.35:
            janelas_cpu.append(_sortear_janela_alerta(preferir_noite=False))

    if random.random() < prob_ram:
        janelas_ram.append(_sortear_janela_alerta(preferir_noite=True, duracao_min=random.choice([30, 45, 60, 90])))

    if random.random() < prob_rede:
        janelas_rede.append(_sortear_janela_alerta(preferir_noite=True, duracao_min=random.choice([18, 24, 36])))

    if random.random() < prob_downtime:
        # Downtime mínimo de 6 min (múltiplos de 3 min)
        dur_down = random.choice([6, 9, 12, 15, 18, 24])
        # ~80% dos downtimes acontecem logo após um pico de REDE (para o relatório detectar a correlação)
        if random.random() < 0.80:
            if janelas_rede:
                dt_ini = janelas_rede[0][1]
            else:
                rede_ini, rede_fim = _sortear_janela_alerta(preferir_noite=True, duracao_min=random.choice([15, 21, 30]))
                janelas_rede.append((rede_ini, rede_fim))
                dt_ini = rede_fim
            dt_ini = min(1440 - dur_down, (dt_ini // 3) * 3)
        else:
            dt_ini = (random.randint(1140, 1360) // 3) * 3  # mais comum à noite
            dt_ini = min(1440 - dur_down, dt_ini)

        janelas_downtime.append((dt_ini, dt_ini + dur_down))

    return {
        "eh_fds": eh_fds,
        "eh_feriado": eh_feriado,
        "cpu": janelas_cpu,
        "ram": janelas_ram,
        "rede": janelas_rede,
        "downtime": janelas_downtime,
    }


def _fator_horario_ecommerce(hora_decimal):
    """
    Curva realista de e-commerce:
    - Madrugada (00h-06h): tráfego bem baixo (~0.08 a 0.18)
    - Manhã/Tarde (09h-18h): tráfego moderado (~0.45 a 0.65)
    - Noite (20h-22h): pico diário (~0.90 a 1.00)
    """
    if 0.0 <= hora_decimal < 6.0:
        return 0.10 + 0.06 * math.sin((hora_decimal / 6.0) * math.pi)
    if 19.5 <= hora_decimal <= 22.5:
        pico = math.exp(-((hora_decimal - 21.0) ** 2) / 1.8)
        return min(1.0, 0.72 + 0.28 * pico)
    # Transição suave no restante do dia
    base = 0.42 + 0.25 * math.sin((hora_decimal - 6.0) * math.pi / 14.0)
    return max(0.15, min(0.75, base))


def GerarAlertaCPU(em_alerta, hora_decimal, vcpus, eh_feriado=False, eh_fds=False):
    """Gera métricas de CPU com pico natural à noite (20h-22h) e elevação em feriados."""
    fator = _fator_horario_ecommerce(hora_decimal)
    bonus_feriado = 12.0 if eh_feriado else (5.0 if eh_fds else 0.0)

    if em_alerta:
        cpu_pct = round(min(99.5, max(80.0, 82.0 + fator * 13.0 + (3.0 if eh_feriado else 0.0) + random.uniform(-2.5, 3.0))), 1)
        load_1m = round(vcpus * random.uniform(0.95, 1.50), 2)
    else:
        cpu_pct = round(min(74.0, max(6.0, 12.0 + fator * 38.0 + bonus_feriado + random.uniform(-3.5, 3.5))), 1)
        load_1m = round(vcpus * random.uniform(0.12, 0.58), 2)

    por_nucleo = [round(min(100.0, max(1.0, cpu_pct + random.uniform(-6.0, 6.0))), 1) for _ in range(vcpus)]
    return {
        "cpu_percent": cpu_pct,
        "cpu_por_nucleo": "|".join(str(v) for v in por_nucleo),
        "load_1m": load_1m,
        "load_5m": round(load_1m * random.uniform(0.9, 1.05), 2),
        "load_15m": round(load_1m * random.uniform(0.85, 1.0), 2),
    }


def GerarAlertaRAM(em_alerta, hora_decimal, ram_total, swap_total, eh_feriado=False):
    """Gera métricas de RAM e Swap com uso mais alto em feriados e picos de e-commerce."""
    fator = _fator_horario_ecommerce(hora_decimal)
    bonus_ram_feriado = 16.0 if eh_feriado else 0.0
    bonus_swap_feriado = 18.0 if eh_feriado else 0.0

    if em_alerta:
        ram_pct = round(min(97.5, max(78.0, 81.0 + fator * 12.0 + (4.0 if eh_feriado else 0.0) + random.uniform(-2.0, 2.5))), 1)
        swap_pct = round(min(88.0, max(22.0, 32.0 + fator * 32.0 + bonus_swap_feriado * 0.6 + random.uniform(-4.0, 4.0))), 1)
        delta_sin = int(random.uniform(1.5, 4.0) * (1024 ** 2) * 180)
        delta_sout = int(random.uniform(3.0, 7.5) * (1024 ** 2) * 180)
    else:
        ram_pct = round(min(74.0 if not eh_feriado else 83.0, max(25.0, 34.0 + fator * 20.0 + bonus_ram_feriado + random.uniform(-2.5, 2.5))), 1)
        swap_pct = round(min(45.0, max(1.0, 3.0 + fator * 8.0 + bonus_swap_feriado + random.uniform(-1.5, 2.5))), 1)
        delta_sin = int(random.uniform(0.0, 0.35 if eh_feriado else 0.15) * (1024 ** 2) * 180)
        delta_sout = int(random.uniform(0.0, 0.55 if eh_feriado else 0.25) * (1024 ** 2) * 180)

    ram_used = int(ram_total * (ram_pct / 100.0))
    ram_avail = max(0, ram_total - ram_used)
    swap_used = int(swap_total * (swap_pct / 100.0))
    swap_free = max(0, swap_total - swap_used)

    return {
        "ram_total": ram_total,
        "ram_available": ram_avail,
        "ram_used": ram_used,
        "ram_free": ram_avail,
        "ram_percent": ram_pct,
        "swap_total": swap_total,
        "swap_used": swap_used,
        "swap_free": swap_free,
        "swap_percent": swap_pct,
        "delta_sin": delta_sin,
        "delta_sout": delta_sout,
    }


def GerarAlertaDisco(disk_base_pct, hora_decimal, disk_total):
    """
    Gera métricas de Disco acompanhando uma tendência progressiva de crescimento (disk_base_pct),
    permitindo projeções realistas de alerta de disco no relatório.
    """
    fator = _fator_horario_ecommerce(hora_decimal)
    disk_pct = round(min(97.5, max(25.0, disk_base_pct + random.uniform(-0.15, 0.20))), 2)
    em_alerta = disk_pct >= 85.0

    if em_alerta:
        delta_read_b = int(random.uniform(35, 110) * (1024 ** 2) * 180)
        delta_write_b = int(random.uniform(45, 140) * (1024 ** 2) * 180)
        delta_ops = random.randint(14000, 42000)
        delta_time_ms = random.randint(35000, 110000)
    else:
        delta_read_b = int(random.uniform(2, 12) * (1024 ** 2) * 180 * (0.6 + fator))
        delta_write_b = int(random.uniform(3, 15) * (1024 ** 2) * 180 * (0.6 + fator))
        delta_ops = random.randint(1000, 5500)
        delta_time_ms = random.randint(600, 4200)

    disk_used = int(disk_total * (disk_pct / 100.0))
    disk_free = max(0, disk_total - disk_used)

    return {
        "disk_root_total": disk_total,
        "disk_root_used": disk_used,
        "disk_root_free": disk_free,
        "disk_root_percent": disk_pct,
        "delta_read_count": delta_ops,
        "delta_write_count": delta_ops,
        "delta_read_bytes": delta_read_b,
        "delta_write_bytes": delta_write_b,
        "delta_read_time": delta_time_ms,
        "delta_write_time": delta_time_ms,
    }


def GerarAlertaRede(em_alerta, hora_decimal, eh_feriado=False):
    """
    Gera métricas de Rede:
    - Madrugada (00h-06h): queda acentuada em net_established e tráfego.
    - Noite (20h-22h) e alertas: alto tráfego, conexões e perda de pacotes.
    """
    fator = _fator_horario_ecommerce(hora_decimal)
    eh_madrugada = 0.0 <= hora_decimal < 6.0

    if em_alerta:
        recv_mb_min = round(190.0 + fator * 150.0 + random.uniform(-15.0, 35.0), 3)
        sent_mb_min = round(150.0 + fator * 120.0 + random.uniform(-15.0, 25.0), 3)
        delta_drop = random.randint(45, 240)
        delta_err = random.randint(10, 65)
        latencia_ms = round(random.uniform(125.0, 340.0), 2)
        perda_pct = round(random.uniform(3.5, 13.0), 2)
        established = random.randint(420, 980)
    elif eh_madrugada:
        recv_mb_min = round(random.uniform(3.0, 12.0), 3)
        sent_mb_min = round(random.uniform(2.0, 9.0), 3)
        delta_drop = 0
        delta_err = 0
        latencia_ms = round(random.uniform(10.0, 24.0), 2)
        perda_pct = 0.0
        established = random.randint(8, 28)   # queda clara de ESTABLISHED na madrugada
    else:
        bonus = 1.25 if eh_feriado else 1.0
        recv_mb_min = round((18.0 + fator * 45.0) * bonus + random.uniform(-4.0, 8.0), 3)
        sent_mb_min = round((12.0 + fator * 32.0) * bonus + random.uniform(-3.0, 6.0), 3)
        delta_drop = random.randint(0, 2)
        delta_err = 0
        latencia_ms = round(random.uniform(14.0, 42.0), 2)
        perda_pct = 0.0
        established = int((65 + fator * 210) * bonus + random.randint(-15, 20))

    return {
        "network_recv_mb_min": recv_mb_min,
        "network_sent_mb_min": sent_mb_min,
        "delta_bytes_recv": int(recv_mb_min * (1024 ** 2) * 3),  # 3 minutos
        "delta_bytes_sent": int(sent_mb_min * (1024 ** 2) * 3),
        "delta_packets_recv": random.randint(2000, 9000) if eh_madrugada else random.randint(10000, 45000),
        "delta_packets_sent": random.randint(1500, 7500) if eh_madrugada else random.randint(8000, 38000),
        "delta_drop": delta_drop,
        "delta_err": delta_err,
        "net_established": max(1, established),
        "net_time_wait": random.randint(3, 18) if eh_madrugada else random.randint(15, 95),
        "net_close_wait": random.randint(0, 3) if eh_madrugada else random.randint(0, 15),
        "globalping_latencia_ms": latencia_ms,
        "globalping_perda_pct": perda_pct,
    }


def _meses_anteriores(qtd_meses):
    """Retorna lista de tuplas (ano, mes) dos últimos N meses em ordem cronológica."""
    hoje = agora_brasilia().date()
    ano, mes = hoje.year, hoje.month
    lista = []
    for _ in range(qtd_meses):
        lista.append((ano, mes))
        mes -= 1
        if mes == 0:
            mes = 12
            ano -= 1
    return list(reversed(lista))


def executar_simulacao_24_meses():
    """
    Simula os últimos 24 meses (captura de 3 em 3 min), 1 mês a cada 20 segundos,
    com sazonalidade mensal de e-commerce, picos à noite/fins de semana/feriados,
    tendência gradual de disco e downtimes (>= 6 min) sem geração de alertas.
    """
    print(f"\n{'=' * 100}\nINICIANDO SIMULAÇÃO HISTÓRICA ({SIMULACAO_MESES} MESES | 1 MÊS A CADA {SIMULACAO_PAUSA_MES_S}s)\n{'=' * 100}")

    vcpus = int(psutil.cpu_count(logical=True) or 4)
    vcpus_fis = int(psutil.cpu_count(logical=False) or max(1, vcpus // 2))
    ram_total = psutil.virtual_memory().total
    swap_total = psutil.swap_memory().total or (4 * (1024 ** 3))
    try:
        disk_total = psutil.disk_usage(os.path.abspath(os.sep)).total
    except Exception:
        disk_total = 100 * (1024 ** 3)

    md = obter_metadados_ec2()
    ec2_ok = md.get("_ec2_metadata_ok", False)
    ec2_region_sim = (
        md.get("ec2_region")
        or os.getenv("SIMULACAO_EC2_REGION", "").strip()
        or AWS_REGION
        or "us-east-1"
    )
    ec2_type_sim = (
        md.get("ec2_instance_type")
        or os.getenv("SIMULACAO_EC2_INSTANCE_TYPE", "").strip()
        or "t3.small"
    )
    ec2_az_sim = md.get("ec2_availability_zone") or f"{ec2_region_sim}a"
    ec2_tenancy_sim = (
        md.get("ec2_tenancy")
        or os.getenv("SIMULACAO_EC2_TENANCY", "").strip()
        or "Shared"
    )
    ec2_license_sim = os.getenv("SIMULACAO_EC2_LICENSE_MODEL", "").strip() or "No License required"
    ec2_sw_sim = os.getenv("SIMULACAO_EC2_PREINSTALLED_SW", "").strip() or "NA"
    ec2_os_sim = "Windows" if platform.system().lower().startswith("win") else "Linux"
    region_sim = regiao_instancia if regiao_instancia != "Desconhecida" else ec2_region_sim
    boot_ts = psutil.boot_time()
    hoje = agora_brasilia().date()

    # Contadores acumulados para manter coerência nos deltas da ETL
    acum = {
        "swap_sin": 0, "swap_sout": 0,
        "d_rc": 0, "d_wc": 0, "d_rb": 0, "d_wb": 0, "d_rt": 0, "d_wt": 0,
        "n_bs": 0, "n_br": 0, "n_ps": 0, "n_pr": 0, "n_err": 0, "n_drop": 0,
    }

    # Disco cresce gradualmente ao longo dos dias (com rotação de logs antes do último mês)
    disco_base_pct = 42.0

    meses = _meses_anteriores(SIMULACAO_MESES)

    for idx_mes, (ano, mes) in enumerate(meses, start=1):
        primeiro_dia = datetime.date(ano, mes, 1)
        prox_mes = datetime.date(ano + 1, 1, 1) if mes == 12 else datetime.date(ano, mes + 1, 1)
        ultimo_dia = min(prox_mes - datetime.timedelta(days=1), hoje - datetime.timedelta(days=1))

        if primeiro_dia > ultimo_dia:
            continue

        # Variação sazonal + ruído próprio de cada mês para evitar meses idênticos
        fator_mes = PESO_MENSAL_ECOMMERCE.get(mes, 1.0) * random.uniform(0.85, 1.20)
        qtd_downtimes_mes = 0
        qtd_janelas_alerta_mes = 0

        print(f"\n[SIMULAÇÃO {idx_mes}/{len(meses)}] Gerando mês {ano}-{mes:02d} (peso={fator_mes:.2f} | {primeiro_dia} até {ultimo_dia})...")
        dia_atual = primeiro_dia

        while dia_atual <= ultimo_dia:
            plano = GerarAlerta(dia_atual, fator_mes=fator_mes)
            eh_fds = plano["eh_fds"]
            eh_feriado = plano["eh_feriado"]
            janelas_downtime = plano["downtime"]

            qtd_downtimes_mes += len(janelas_downtime)
            qtd_janelas_alerta_mes += len(plano["cpu"]) + len(plano["ram"]) + len(plano["rede"])

            # Crescimento diário realista de disco (acelera em meses de alto volume)
            disco_base_pct += random.uniform(0.10, 0.28) * fator_mes
            # Antes do último mês, simula limpeza/expansão de logs ao passar de 84%
            # Assim o mês mais recente sempre entra em rampa de subida para a projeção no relatório
            if disco_base_pct > 84.0 and idx_mes < len(meses):
                disco_base_pct = random.uniform(56.0, 64.0)

            linhas_sistema = []
            for minuto_dia in range(0, 1440, 3):  # de 3 em 3 minutos
                # REGRA DE DOWNTIME (>= 6 min sem captura e sem geração de alertas)
                if _minuto_em_janelas(minuto_dia, janelas_downtime):
                    continue

                hora = minuto_dia // 60
                minuto = minuto_dia % 60
                hora_dec = minuto_dia / 60.0
                ts = f"{dia_atual.strftime('%Y-%m-%d')} {hora:02d}:{minuto:02d}:00"

                alerta_cpu_agora = _minuto_em_janelas(minuto_dia, plano["cpu"])
                alerta_ram_agora = _minuto_em_janelas(minuto_dia, plano["ram"])
                alerta_rede_agora = _minuto_em_janelas(minuto_dia, plano["rede"])

                c = GerarAlertaCPU(alerta_cpu_agora, hora_dec, vcpus, eh_feriado=eh_feriado, eh_fds=eh_fds)
                r = GerarAlertaRAM(alerta_ram_agora, hora_dec, ram_total, swap_total, eh_feriado=eh_feriado)
                d = GerarAlertaDisco(disco_base_pct, hora_dec, disk_total)
                n = GerarAlertaRede(alerta_rede_agora, hora_dec, eh_feriado=eh_feriado)

                acum["swap_sin"] += r["delta_sin"]
                acum["swap_sout"] += r["delta_sout"]
                acum["d_rc"] += d["delta_read_count"]
                acum["d_wc"] += d["delta_write_count"]
                acum["d_rb"] += d["delta_read_bytes"]
                acum["d_wb"] += d["delta_write_bytes"]
                acum["d_rt"] += d["delta_read_time"]
                acum["d_wt"] += d["delta_write_time"]
                acum["n_bs"] += n["delta_bytes_sent"]
                acum["n_br"] += n["delta_bytes_recv"]
                acum["n_ps"] += n["delta_packets_sent"]
                acum["n_pr"] += n["delta_packets_recv"]
                acum["n_err"] += n["delta_err"]
                acum["n_drop"] += n["delta_drop"]

                dados = {
                    "identifier": mach_uuid,
                    "enterprise_identifier": registro_agente.get("id_empresa"),
                    "enterprise_reason": registro_agente.get("empresa"),
                    "vm_nome": platform.node(),
                    "timestamp": ts,
                    "hostname": platform.node(),
                    "os": platform.system(),
                    "platform": platform.platform(),
                    "region": region_sim,
                    "boot_time": boot_ts,
                    "vcpus": vcpus,
                    "ram_gb": round(ram_total / (1024 ** 3), 2),
                    "disk_gb": round(disk_total / (1024 ** 3), 2),
                    "ec2_instance_id": md.get("ec2_instance_id") or mach_uuid,
                    "ec2_instance_type": ec2_type_sim,
                    "ec2_availability_zone": ec2_az_sim,
                    "ec2_region": ec2_region_sim,
                    "ec2_tenancy": ec2_tenancy_sim,
                    "ec2_license_model": ec2_license_sim,
                    "ec2_operating_system": ec2_os_sim,
                    "ec2_preinstalled_sw": ec2_sw_sim,
                    "hardware_payload_source": "imds" if ec2_ok else "simulacao_fallback",
                    "declared_monthly_cost": DECLARED_MONTHLY_COST,

                    # CPU
                    "cpu_percent": c["cpu_percent"],
                    "cpu_por_nucleo": c["cpu_por_nucleo"],
                    "cpu_count_logical": vcpus,
                    "cpu_count_physical": vcpus_fis,
                    "process_count": random.randint(90, 180),
                    "thread_count": random.randint(600, 1400),
                    "load_1m": c["load_1m"],
                    "load_5m": c["load_5m"],
                    "load_15m": c["load_15m"],

                    # RAM & Swap
                    "ram_total": r["ram_total"],
                    "ram_available": r["ram_available"],
                    "ram_used": r["ram_used"],
                    "ram_free": r["ram_free"],
                    "ram_percent": r["ram_percent"],
                    "swap_total": r["swap_total"],
                    "swap_used": r["swap_used"],
                    "swap_free": r["swap_free"],
                    "swap_percent": r["swap_percent"],
                    "swap_sin": acum["swap_sin"],
                    "swap_sout": acum["swap_sout"],

                    # Disco
                    "disk_root_total": d["disk_root_total"],
                    "disk_root_used": d["disk_root_used"],
                    "disk_root_free": d["disk_root_free"],
                    "disk_root_percent": d["disk_root_percent"],
                    "disk_read_count": acum["d_rc"],
                    "disk_write_count": acum["d_wc"],
                    "disk_read_bytes": acum["d_rb"],
                    "disk_write_bytes": acum["d_wb"],
                    "disk_read_time": acum["d_rt"],
                    "disk_write_time": acum["d_wt"],

                    # Rede
                    "network_bytes_sent": acum["n_bs"],
                    "network_bytes_recv": acum["n_br"],
                    "network_packets_sent": acum["n_ps"],
                    "network_packets_recv": acum["n_pr"],
                    "network_errin": acum["n_err"],
                    "network_errout": 0,
                    "network_dropin": acum["n_drop"],
                    "network_dropout": 0,
                    "network_recv_mb_min": n["network_recv_mb_min"],
                    "network_sent_mb_min": n["network_sent_mb_min"],
                    "net_conn_total": n["net_established"] + n["net_time_wait"] + n["net_close_wait"],
                    "net_established": n["net_established"],
                    "net_time_wait": n["net_time_wait"],
                    "net_close_wait": n["net_close_wait"],
                    "net_none": 0,
                    "net_outros": 0,

                    # Globalping
                    "ec2_public_ip": md.get("ec2_public_ip"),
                    "globalping_regiao": GLOBALPING_REGIAO,
                    "globalping_target": GLOBALPING_TARGET or md.get("ec2_public_ip"),
                    "globalping_latencia_ms": n["globalping_latencia_ms"],
                    "globalping_perda_pct": n["globalping_perda_pct"],
                    "globalping_perda_pacotes": int(n["globalping_perda_pct"]),
                }
                linhas_sistema.append([dados.get(col) for col in HEADER_SISTEMA])

            data_str, caminhos = obter_caminhos_dia(dia_atual.strftime("%Y-%m-%d"))
            gravar_csv(caminhos["sistema"], HEADER_SISTEMA, linhas_sistema)
            if AWS_ENVIAR:
                enviar_arquivos_s3(data_str)

            dia_atual += datetime.timedelta(days=1)

        print(
            f"[SIMULAÇÃO {idx_mes}/{len(meses)}] Mês {ano}-{mes:02d} concluído "
            f"(janelas alerta={qtd_janelas_alerta_mes} | downtimes={qtd_downtimes_mes} | disco final={disco_base_pct:.1f}%)."
        )
        if idx_mes < len(meses):
            print(f"Aguardando {SIMULACAO_PAUSA_MES_S}s para o próximo mês...")
            time.sleep(SIMULACAO_PAUSA_MES_S)

    print(f"\n{'=' * 100}\nSIMULAÇÃO CONCLUÍDA! Iniciando captura padrão em tempo real...\n{'=' * 100}\n")


# início captura

print(f'''
Iniciando Captura

Diretório bronze:
{DIR_BRONZE}

Intervalo: {INTERVALO_COLETA}s (+ {INTERVALO_CPU}s medição CPU)
Envio ao S3: {"ATIVADO (a cada " + str(INTERVALO_UPLOAD_S) + "s)" if AWS_ENVIAR else "desativado"}

{'=' * 100}
''')

dia_atual_coleta = agora_brasilia().strftime("%Y-%m-%d")

try:
    if SIMULAR_HISTORICO:
        executar_simulacao_24_meses()

    for _ in psutil.process_iter(["cpu_percent"]):
        pass

    ultimo_upload = time.monotonic()

    while True:
        try:
            novo_dia = coletar_ciclo()
            # Na virada do dia, envia o fechamento do dia anterior antes de seguir no novo dia
            if AWS_ENVIAR and novo_dia and novo_dia != dia_atual_coleta:
                enviar_arquivos_s3(dia_atual_coleta)
                ultimo_upload = time.monotonic()
            if novo_dia:
                dia_atual_coleta = novo_dia
        except Exception as erro:
            print(f"[AVISO] Falha no ciclo de coleta: {erro}")

        if AWS_ENVIAR and time.monotonic() - ultimo_upload >= INTERVALO_UPLOAD_S:
            enviar_arquivos_s3(dia_atual_coleta)
            ultimo_upload = time.monotonic()

        time.sleep(INTERVALO_COLETA)

except KeyboardInterrupt:
    if AWS_ENVIAR:
        enviar_arquivos_s3(dia_atual_coleta)
    print(f"\nInterrompendo a captura...\n\n{'=' * 100}\n")

except Exception as e:
    print(f"\nErro inesperado na captura: [ CÓDIGO ERRO = {e.args} ]\n\n{'=' * 100}\n")