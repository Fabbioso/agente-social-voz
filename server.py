import os
import asyncio
import hmac
import json
import sqlite3
import re
import socket
import struct
import math
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
import time
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from contextlib import closing
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from google import genai
from google.genai import types
from supabase import create_client, Client

try:
    from google.oauth2 import service_account
    from googleapiclient.discovery import build as build_google_service
except ImportError:
    service_account = None
    build_google_service = None

_cache_noticias = {"timestamp": 0, "manchetes": []}


def calcular_rms(dados_audio: bytes) -> float:
    """Calcula o volume RMS de amostras de áudio PCM 16-bit."""
    if not dados_audio or len(dados_audio) < 2:
        return 0.0
    contagem = len(dados_audio) // 2
    formato = f"<{contagem}h"
    try:
        amostras = struct.unpack(formato, dados_audio[:contagem * 2])
        soma_quadrados = sum(a * a for a in amostras)
        return math.sqrt(soma_quadrados / contagem)
    except Exception:
        return 0.0


def obter_radar_noticias():
    agora = time.time()
    if agora - _cache_noticias["timestamp"] < 3600 and _cache_noticias["manchetes"]:
        return _cache_noticias["manchetes"]
    try:
        url = "https://news.google.com/rss?hl=pt-BR&gl=BR&ceid=BR:pt-419"
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=5) as resp:
            xml_data = resp.read()
        root = ET.fromstring(xml_data)
        items = root.findall(".//item")[:6]
        manchetes = [item.find("title").text for item in items if item.find("title") is not None]
        _cache_noticias["timestamp"] = agora
        _cache_noticias["manchetes"] = manchetes
        print(f"📰 [Radar] Atualizadas {len(manchetes)} notícias no cache.")
        return manchetes
    except Exception as e:
        print(f"⚠️ [Radar] Erro ao buscar notícias: {e}")
        return _cache_noticias.get("manchetes", [])


load_dotenv()

app = FastAPI(title="Sofia Voice Server")
DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "memoria_sofia.db")
_tarefas_memoria_autonoma: set[asyncio.Task] = set()
FUSO_SP = ZoneInfo("America/Sao_Paulo")
CATEGORIAS_NOTA_VOZ = ("ideia", "lembrete", "fato_pessoal", "projeto")
GOOGLE_CALENDAR_SCOPES = ["https://www.googleapis.com/auth/calendar"]
SOFIA_LIVE_TOOLS = [
    types.Tool(
        function_declarations=[
            types.FunctionDeclaration(
                name="salvar_nota_memoria",
                description=(
                    "Salva imediatamente uma ideia, lembrete, fato pessoal ou detalhe de projeto "
                    "na memória permanente da Sofia quando o Fabio pedir para anotar, guardar ou lembrar de algo."
                ),
                parameters=types.Schema(
                    type=types.Type.OBJECT,
                    properties={
                        "conteudo": types.Schema(
                            type=types.Type.STRING,
                            description="Texto claro e conciso do que deve ser guardado na memória.",
                        ),
                        "categoria": types.Schema(
                            type=types.Type.STRING,
                            description="Categoria opcional da nota.",
                            enum=list(CATEGORIAS_NOTA_VOZ),
                        ),
                    },
                    required=["conteudo"],
                ),
            ),
            types.FunctionDeclaration(
                name="consultar_agenda",
                description=(
                    "Lista os compromissos e eventos da agenda do Fabio no Google Calendar "
                    "para um intervalo de dias a partir de uma data."
                ),
                parameters=types.Schema(
                    type=types.Type.OBJECT,
                    properties={
                        "data_inicio": types.Schema(
                            type=types.Type.STRING,
                            description="Data inicial no formato YYYY-MM-DD (opcional; padrão hoje em America/Sao_Paulo).",
                        ),
                        "dias": types.Schema(
                            type=types.Type.INTEGER,
                            description="Quantidade de dias a consultar a partir da data inicial (opcional; padrão 3).",
                        ),
                    },
                ),
            ),
            types.FunctionDeclaration(
                name="criar_evento_agenda",
                description=(
                    "Cria um novo compromisso ou evento na agenda do Fabio no Google Calendar "
                    "no fuso horário America/Sao_Paulo."
                ),
                parameters=types.Schema(
                    type=types.Type.OBJECT,
                    properties={
                        "titulo": types.Schema(
                            type=types.Type.STRING,
                            description="Título curto e claro do compromisso.",
                        ),
                        "data_hora_inicio": types.Schema(
                            type=types.Type.STRING,
                            description="Data e hora de início em ISO 8601 com offset -03:00 (ex.: 2026-12-04T14:00:00-03:00).",
                        ),
                        "duracao_minutos": types.Schema(
                            type=types.Type.INTEGER,
                            description="Duração do evento em minutos (opcional; padrão 60).",
                        ),
                        "descricao": types.Schema(
                            type=types.Type.STRING,
                            description="Detalhes ou observações opcionais sobre o evento.",
                        ),
                    },
                    required=["titulo", "data_hora_inicio"],
                ),
            ),
        ]
    ),
    {"google_search": {}},
]

raw_url = os.environ.get("SUPABASE_URL", "").strip()
SUPABASE_KEY = os.environ.get("SUPABASE_KEY", "").strip().strip("'\"")

match = re.search(r"https://[a-zA-Z0-9_-]+\.supabase\.co", raw_url)
SUPABASE_URL = match.group(0) if match else raw_url.strip("'\"").rstrip("/")

print(
    f"🔍 [Diag Supabase] URL limpa: '{SUPABASE_URL}' | KEY presente? "
    f"{'SIM' if SUPABASE_KEY else 'NÃO'}",
    flush=True,
)

if SUPABASE_URL:
    host = ""
    try:
        host = urllib.parse.urlparse(SUPABASE_URL).netloc
        ip_resolvido = socket.gethostbyname(host)
        print(
            f"🌐 [DNS Supabase] Host {host} resolvido com sucesso para o IP: {ip_resolvido}",
            flush=True,
        )
    except Exception as dns_err:
        print(f"⚠️ [DNS Supabase] Falha ao resolver host '{host}': {dns_err}", flush=True)

supabase_client: Client = None
if SUPABASE_URL and SUPABASE_KEY:
    try:
        supabase_client = create_client(SUPABASE_URL, SUPABASE_KEY)
        print("⚡ [Supabase] Cliente inicializado com sucesso!", flush=True)
    except Exception as e:
        print(f"⚠️ [Supabase] Falha ao criar cliente: {e}", flush=True)
else:
    print(
        "⚠️ [Supabase] Configuração incompleta. Operando em SQLite.",
        flush=True,
    )


def _reinicializar_supabase_client() -> Client | None:
    global supabase_client
    if SUPABASE_URL and SUPABASE_KEY:
        supabase_client = create_client(SUPABASE_URL, SUPABASE_KEY)
        print("🔄 [Supabase] Cliente reinicializado após desconexão ociosa.", flush=True)
        return supabase_client
    return None


def _eh_erro_conexao_supabase(erro: Exception) -> bool:
    sinais = (
        "Server disconnected",
        "RemoteProtocolError",
        "ConnectError",
        "ConnectionResetError",
        "BrokenPipeError",
    )
    atual = erro
    visitados = set()
    while atual is not None and id(atual) not in visitados:
        visitados.add(id(atual))
        texto = f"{type(atual).__name__}: {atual}"
        if any(sinal in texto for sinal in sinais):
            return True
        atual = getattr(atual, "__cause__", None) or getattr(atual, "__context__", None)
    return False


async def executar_supabase_com_retry(operacao, descricao: str = "gravação"):
    max_tentativas = 2
    for tentativa in range(max_tentativas):
        try:
            sb = supabase_client
            if sb is None:
                sb = await asyncio.to_thread(_reinicializar_supabase_client)
            return await asyncio.to_thread(operacao, sb)
        except Exception as e:
            if tentativa == 0 and _eh_erro_conexao_supabase(e):
                print(
                    f"⚠️ [Supabase] Erro de conexão em {descricao} ({e}). "
                    "Reinicializando cliente e tentando novamente...",
                    flush=True,
                )
                await asyncio.sleep(0.3)
                await asyncio.to_thread(_reinicializar_supabase_client)
                continue
            raise


def inicializar_banco():
    with closing(sqlite3.connect(DB_PATH)) as conexao:
        with conexao:
            conexao.execute(
                """CREATE TABLE IF NOT EXISTS historico (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    data TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    papel TEXT NOT NULL,
                    conteudo TEXT NOT NULL
                )"""
            )
            conexao.execute(
                "DELETE FROM historico WHERE LENGTH(conteudo) < 4 OR conteudo LIKE '**%'"
            )


def salvar_mensagem_sqlite(speaker: str, texto: str):
    print(f"[Memória SQLite] Gravando {speaker}: {texto}", flush=True)
    with closing(sqlite3.connect(DB_PATH)) as conexao:
        with conexao:
            conexao.execute(
                "INSERT INTO historico (papel, conteudo) VALUES (?, ?)",
                (speaker, texto),
            )


def ler_historico_sqlite(limite: int = 8):
    with closing(sqlite3.connect(DB_PATH)) as conexao:
        cursor = conexao.cursor()
        cursor.execute(
            "SELECT papel, conteudo FROM historico ORDER BY id DESC LIMIT ?",
            (limite,),
        )
        registros = cursor.fetchall()

    print(f"[Memória SQLite] Lidos {len(registros)} registro(s): {registros}", flush=True)
    return registros[::-1] if registros else []


def ler_historico_recente(limite: int = 8):
    if supabase_client:
        try:
            resp = (
                supabase_client.table("conversas_sofia")
                .select("speaker, text")
                .order("id", desc=True)
                .limit(limite)
                .execute()
            )
            if resp.data:
                return [(item["speaker"], item["text"]) for item in reversed(resp.data)]
        except Exception as e:
            print(f"[Supabase] Erro na leitura: {e}. Recorrendo ao SQLite.", flush=True)
    return ler_historico_sqlite(limite)


def _obter_periodo_do_dia(hora: int) -> str:
    if 0 <= hora < 6:
        return "madrugada"
    if 6 <= hora < 12:
        return "manhã"
    if 12 <= hora < 18:
        return "tarde"
    return "noite"


def _parse_timestamp_sp(valor: str | None) -> datetime | None:
    if not valor or not isinstance(valor, str):
        return None
    texto = valor.strip()
    if not texto:
        return None
    if texto.endswith("Z"):
        texto = texto[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(texto)
    except ValueError:
        try:
            dt = datetime.strptime(texto, "%Y-%m-%d %H:%M:%S")
        except ValueError:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(FUSO_SP)


def _formatar_tempo_decorrido(
    ultimo_contato: datetime | None,
    agora_sp: datetime,
) -> str:
    if ultimo_contato is None:
        return "primeiro contato registrado"
    delta = agora_sp - ultimo_contato
    segundos = int(delta.total_seconds())
    dias_calendario = (agora_sp.date() - ultimo_contato.date()).days
    if segundos < 0:
        return "agora há pouco"
    if segundos < 120:
        return "há poucos instantes"
    minutos = segundos // 60
    if minutos < 60:
        return f"há {minutos} minuto{'s' if minutos != 1 else ''}"
    horas = minutos // 60
    if horas < 24 and (dias_calendario == 0 or horas < 6):
        return f"há {horas} hora{'s' if horas != 1 else ''}"
    if horas < 24 and dias_calendario == 1:
        return f"ontem (há {horas} horas)"
    if dias_calendario == 1:
        return "ontem"
    if dias_calendario < 30:
        return f"há {dias_calendario} dias"
    if dias_calendario < 60:
        return "há cerca de 1 mês"
    meses = dias_calendario // 30
    return f"há cerca de {meses} meses"


def _ler_ultimo_timestamp_sqlite() -> str | None:
    with closing(sqlite3.connect(DB_PATH)) as conexao:
        cursor = conexao.cursor()
        cursor.execute("SELECT data FROM historico ORDER BY id DESC LIMIT 1")
        registro = cursor.fetchone()
    return registro[0] if registro and registro[0] else None


async def obter_ultimo_contato_sp() -> datetime | None:
    if supabase_client:
        try:
            res_conv = await executar_supabase_com_retry(
                lambda sb: sb.table("conversas_sofia")
                .select("created_at")
                .order("id", desc=True)
                .limit(1)
                .execute(),
                descricao="conversas_sofia.ultimo_contato",
            )
            if res_conv.data:
                ts = _parse_timestamp_sp(res_conv.data[0].get("created_at"))
                if ts is not None:
                    return ts
        except Exception as e:
            print(
                f"⚠️ [Tempo] Erro ao consultar último contato em conversas_sofia: {e}",
                flush=True,
            )

        try:
            res_mem = await executar_supabase_com_retry(
                lambda sb: sb.table("memorias_permanentes")
                .select("created_at")
                .order("id", desc=True)
                .limit(1)
                .execute(),
                descricao="memorias_permanentes.ultimo_contato",
            )
            if res_mem.data:
                ts = _parse_timestamp_sp(res_mem.data[0].get("created_at"))
                if ts is not None:
                    return ts
        except Exception as e:
            print(
                f"⚠️ [Tempo] Erro ao consultar último contato em memorias_permanentes: {e}",
                flush=True,
            )

    try:
        ts_sqlite = await asyncio.to_thread(_ler_ultimo_timestamp_sqlite)
        return _parse_timestamp_sp(ts_sqlite)
    except Exception as e:
        print(f"⚠️ [Tempo] Erro ao consultar último contato no SQLite: {e}", flush=True)
    return None


async def salvar_nota_memoria_voz(conteudo: str, categoria: str = "") -> dict:
    conteudo_limpo = (conteudo or "").strip()
    if not conteudo_limpo:
        return {
            "status": "erro",
            "salvo": False,
            "mensagem": "Conteúdo vazio.",
        }

    cat = (categoria or "").strip().lower()
    if cat not in CATEGORIAS_NOTA_VOZ:
        cat = "fato_pessoal"

    if supabase_client:
        try:
            await executar_supabase_com_retry(
                lambda sb, c=cat, f=conteudo_limpo: sb.table("memorias_permanentes")
                .insert({"categoria": c, "fato": f})
                .execute(),
                descricao="memorias_permanentes.insert_nota_voz",
            )
            print(
                f"📝 [Memória por Voz] Nota salva [{cat}]: {conteudo_limpo}",
                flush=True,
            )
            return {
                "status": "ok",
                "salvo": True,
                "categoria": cat,
                "conteudo": conteudo_limpo,
            }
        except Exception as e:
            print(
                f"⚠️ [Memória por Voz] Erro ao salvar no Supabase ({e}). Recorrendo ao SQLite.",
                flush=True,
            )

    try:
        await asyncio.to_thread(
            salvar_mensagem_sqlite,
            "Nota",
            f"[{cat}] {conteudo_limpo}",
        )
        return {
            "status": "ok_local",
            "salvo": True,
            "categoria": cat,
            "conteudo": conteudo_limpo,
        }
    except Exception as e:
        print(f"⚠️ [Memória por Voz] Falha ao salvar no SQLite: {e}", flush=True)
        return {
            "status": "erro",
            "salvo": False,
            "mensagem": "Não foi possível gravar a nota.",
        }


def _obter_servico_calendar():
    if service_account is None or build_google_service is None:
        return (
            None,
            None,
            "As bibliotecas do Google Calendar ainda não estão instaladas no ambiente.",
        )

    cred_raw = os.environ.get("GOOGLE_CALENDAR_CREDENTIALS_JSON", "").strip()
    calendar_id = os.environ.get("GOOGLE_CALENDAR_ID", "").strip()
    if not cred_raw or not calendar_id:
        return (
            None,
            None,
            "Agenda Google Calendar não configurada no servidor (variáveis de ambiente ausentes).",
        )

    try:
        info = json.loads(cred_raw)
        if not isinstance(info, dict):
            return None, None, "Formato inválido em GOOGLE_CALENDAR_CREDENTIALS_JSON."
        if isinstance(info.get("private_key"), str):
            info["private_key"] = info["private_key"].replace("\\n", "\n")
        credenciais = service_account.Credentials.from_service_account_info(
            info,
            scopes=GOOGLE_CALENDAR_SCOPES,
        )
        servico = build_google_service(
            "calendar",
            "v3",
            credentials=credenciais,
            cache_discovery=False,
        )
        return servico, calendar_id, None
    except Exception as e:
        return (
            None,
            None,
            f"Não foi possível autenticar no Google Calendar: {e}",
        )


def _consultar_agenda_sync(data_inicio: str = "", dias: int = 3) -> dict:
    servico, calendar_id, erro = _obter_servico_calendar()
    if erro or servico is None or not calendar_id:
        return {
            "status": "erro",
            "mensagem": erro or "Agenda indisponível no momento.",
            "eventos": [],
        }

    agora_sp = datetime.now(FUSO_SP)
    data_texto = (data_inicio or "").strip()[:10]
    if data_texto:
        try:
            data_base = datetime.strptime(data_texto, "%Y-%m-%d").replace(tzinfo=FUSO_SP)
        except ValueError:
            return {
                "status": "erro",
                "mensagem": "Data inicial inválida. Use o formato YYYY-MM-DD.",
                "eventos": [],
            }
    else:
        data_base = agora_sp.replace(hour=0, minute=0, second=0, microsecond=0)

    try:
        dias_validos = int(dias) if dias is not None else 3
    except (TypeError, ValueError):
        dias_validos = 3
    dias_validos = max(1, min(dias_validos, 31))
    fim_dt = data_base + timedelta(days=dias_validos)

    resposta = (
        servico.events()
        .list(
            calendarId=calendar_id,
            timeMin=data_base.isoformat(),
            timeMax=fim_dt.isoformat(),
            singleEvents=True,
            orderBy="startTime",
            timeZone="America/Sao_Paulo",
        )
        .execute()
    )
    itens = resposta.get("items", []) or []
    eventos = []
    for item in itens:
        start_obj = item.get("start") or {}
        end_obj = item.get("end") or {}
        if start_obj.get("dateTime"):
            inicio_dt = _parse_timestamp_sp(start_obj.get("dateTime"))
            fim_item_dt = _parse_timestamp_sp(end_obj.get("dateTime"))
            data_ev = inicio_dt.strftime("%Y-%m-%d") if inicio_dt else start_obj.get("dateTime", "")[:10]
            inicio_ev = inicio_dt.strftime("%H:%M") if inicio_dt else start_obj.get("dateTime", "")
            fim_ev = fim_item_dt.strftime("%H:%M") if fim_item_dt else end_obj.get("dateTime", "")
        else:
            data_ev = start_obj.get("date", "")
            inicio_ev = "dia inteiro"
            fim_ev = end_obj.get("date", "")

        eventos.append(
            {
                "titulo": item.get("summary") or "(Sem título)",
                "data": data_ev,
                "inicio": inicio_ev,
                "fim": fim_ev,
                "descricao": (item.get("description") or "").strip(),
            }
        )

    return {
        "status": "ok",
        "data_inicio": data_base.strftime("%Y-%m-%d"),
        "dias": dias_validos,
        "total": len(eventos),
        "eventos": eventos,
    }


async def consultar_agenda_voz(data_inicio: str = "", dias: int | None = 3) -> dict:
    try:
        resultado = await asyncio.to_thread(_consultar_agenda_sync, data_inicio, dias)
    except Exception as e:
        resultado = {
            "status": "erro",
            "mensagem": f"Erro ao consultar a agenda: {e}",
            "eventos": [],
        }

    if resultado.get("status") == "ok":
        print(
            f"📅 [Agenda] Consulta ({resultado['data_inicio']}, +{resultado['dias']}d): "
            f"{resultado['total']} evento(s) encontrado(s).",
            flush=True,
        )
    else:
        print(f"📅 [Agenda] Falha na consulta: {resultado.get('mensagem')}", flush=True)
    return resultado


def _criar_evento_agenda_sync(
    titulo: str,
    data_hora_inicio: str,
    duracao_minutos: int = 60,
    descricao: str = "",
) -> dict:
    servico, calendar_id, erro = _obter_servico_calendar()
    if erro or servico is None or not calendar_id:
        return {
            "status": "erro",
            "criado": False,
            "mensagem": erro or "Agenda indisponível no momento.",
        }

    titulo_limpo = (titulo or "").strip()
    if not titulo_limpo:
        return {
            "status": "erro",
            "criado": False,
            "mensagem": "Título do evento é obrigatório.",
        }

    inicio_raw = (data_hora_inicio or "").strip()
    if inicio_raw.endswith("Z"):
        inicio_raw = inicio_raw[:-1] + "+00:00"
    try:
        inicio_dt = datetime.fromisoformat(inicio_raw)
    except ValueError:
        return {
            "status": "erro",
            "criado": False,
            "mensagem": "Data/hora de início inválida. Use ISO 8601 (ex.: 2026-12-04T14:00:00-03:00).",
        }
    if inicio_dt.tzinfo is None:
        inicio_dt = inicio_dt.replace(tzinfo=FUSO_SP)
    else:
        inicio_dt = inicio_dt.astimezone(FUSO_SP)

    try:
        duracao_valida = int(duracao_minutos) if duracao_minutos is not None else 60
    except (TypeError, ValueError):
        duracao_valida = 60
    duracao_valida = max(5, min(duracao_valida, 1440))
    fim_dt = inicio_dt + timedelta(minutes=duracao_valida)

    corpo_evento = {
        "summary": titulo_limpo,
        "start": {
            "dateTime": inicio_dt.isoformat(),
            "timeZone": "America/Sao_Paulo",
        },
        "end": {
            "dateTime": fim_dt.isoformat(),
            "timeZone": "America/Sao_Paulo",
        },
    }
    descricao_limpa = (descricao or "").strip()
    if descricao_limpa:
        corpo_evento["description"] = descricao_limpa

    criado = (
        servico.events()
        .insert(calendarId=calendar_id, body=corpo_evento)
        .execute()
    )
    return {
        "status": "ok",
        "criado": True,
        "id": criado.get("id"),
        "titulo": titulo_limpo,
        "data": inicio_dt.strftime("%Y-%m-%d"),
        "inicio": inicio_dt.strftime("%H:%M"),
        "fim": fim_dt.strftime("%H:%M"),
        "duracao_minutos": duracao_valida,
    }


async def criar_evento_agenda_voz(
    titulo: str,
    data_hora_inicio: str,
    duracao_minutos: int | None = 60,
    descricao: str = "",
) -> dict:
    try:
        resultado = await asyncio.to_thread(
            _criar_evento_agenda_sync,
            titulo,
            data_hora_inicio,
            duracao_minutos,
            descricao,
        )
    except Exception as e:
        resultado = {
            "status": "erro",
            "criado": False,
            "mensagem": f"Erro ao criar evento na agenda: {e}",
        }

    if resultado.get("criado"):
        print(
            f"📅 [Agenda] Evento criado: '{resultado['titulo']}' em "
            f"{resultado['data']} ({resultado['inicio']}–{resultado['fim']}).",
            flush=True,
        )
    else:
        print(f"📅 [Agenda] Falha ao criar evento: {resultado.get('mensagem')}", flush=True)
    return resultado


async def obter_contexto_abertura():
    blocos = []

    if supabase_client:
        try:
            res_clima = await asyncio.to_thread(
                lambda: supabase_client.table("memorias_permanentes")
                .select("fato")
                .eq("categoria", "clima_emocional")
                .order("id", desc=True)
                .limit(1)
                .execute()
            )
            if res_clima.data and res_clima.data[0].get("fato"):
                blocos.append(
                    f"CLIMA EMOCIONAL RECENTE:\n- {res_clima.data[0]['fato']}"
                )
        except Exception as e:
            print(f"⚠️ [Abertura] Erro ao buscar clima_emocional: {e}", flush=True)

        try:
            res_diario = await asyncio.to_thread(
                lambda: supabase_client.table("memorias_permanentes")
                .select("fato")
                .eq("categoria", "diário analítico")
                .order("id", desc=True)
                .limit(1)
                .execute()
            )
            if res_diario.data and res_diario.data[0].get("fato"):
                blocos.append(
                    f"GANCHO MAIS RECENTE DO DIÁRIO:\n- {res_diario.data[0]['fato']}"
                )
        except Exception as e:
            print(f"⚠️ [Abertura] Erro ao buscar diário analítico: {e}", flush=True)

    try:
        historico = await asyncio.to_thread(ler_historico_recente, 5)
    except Exception as e:
        print(f"⚠️ [Abertura] Erro ao buscar histórico recente: {e}", flush=True)
        historico = []

    itens = []
    for speaker, texto in historico:
        if not isinstance(texto, str):
            continue
        texto = texto_memoria_valido(texto)
        if not texto:
            continue
        resumo = texto if len(texto) <= 180 else texto[:177].rstrip() + "..."
        itens.append(f"- {speaker}: {resumo}")

    if itens:
        blocos.append("ÚLTIMOS TURNOS DA CONVERSA:\n" + "\n".join(itens[-5:]))

    return "\n\n".join(blocos)


async def carregar_memoria_completa():
    fatos_fabio_texto = ""
    fatos_relacionais_texto = ""
    notas_voz_texto = ""
    ganchos_abertos_texto = ""
    arco_longo_texto = ""
    diario_texto = ""
    historico_texto = ""

    if supabase_client:
        try:
            res_fatos = await asyncio.to_thread(
                lambda: supabase_client.table("memorias_permanentes")
                .select("id, categoria, fato")
                .order("id", desc=False)
                .execute()
            )
            if res_fatos.data:
                categorias_fabio = {"perfil", "rotina", "preferencias", "projetos"}
                categorias_relacionais = {
                    "clima_emocional",
                    "vinculo_e_codigos",
                    "posicoes_sofia",
                }

                linhas_fabio = []
                linhas_relacionais = []
                linhas_notas_voz = []
                itens_ganchos_abertos = []
                itens_arco_longo = []
                itens_diario = []

                for item in res_fatos.data:
                    cat = item.get("categoria")
                    fato = item.get("fato")
                    if not fato:
                        continue
                    if cat in categorias_fabio:
                        linhas_fabio.append(f"- [{cat}]: {fato}")
                    elif cat in categorias_relacionais:
                        linhas_relacionais.append(f"- [{cat}]: {fato}")
                    elif cat in CATEGORIAS_NOTA_VOZ:
                        linhas_notas_voz.append(f"- [{cat}]: {fato}")
                    elif cat == "ganchos_abertos":
                        itens_ganchos_abertos.append(item)
                    elif cat == "arco_longo":
                        itens_arco_longo.append(item)
                    elif cat == "diário analítico":
                        itens_diario.append(item)

                fatos_fabio_texto = "\n".join(linhas_fabio)
                fatos_relacionais_texto = "\n".join(linhas_relacionais)
                notas_voz_texto = "\n".join(linhas_notas_voz)

                recentes_ganchos = sorted(
                    itens_ganchos_abertos,
                    key=lambda x: x.get("id") or 0,
                    reverse=True,
                )[:2]
                recentes_ganchos.reverse()
                ganchos_abertos_texto = "\n".join(
                    f"- {item['fato']}" for item in recentes_ganchos
                )

                recentes_arco_longo = sorted(
                    itens_arco_longo,
                    key=lambda x: x.get("id") or 0,
                    reverse=True,
                )[:5]
                recentes_arco_longo.reverse()
                arco_longo_texto = "\n".join(
                    f"- {item['fato']}" for item in recentes_arco_longo
                )

                recentes_diario = sorted(
                    itens_diario,
                    key=lambda x: x.get("id") or 0,
                    reverse=True,
                )[:6]
                recentes_diario.reverse()
                diario_texto = "\n".join(f"- {item['fato']}" for item in recentes_diario)

                print(
                    f"🧠 [Memória Permanente] Carregados {len(linhas_fabio)} fatos do Fábio, "
                    f"{len(linhas_relacionais)} registros relacionais, {len(linhas_notas_voz)} notas por voz, "
                    f"{len(recentes_ganchos)} ganchos em aberto, {len(recentes_arco_longo)} de arco longo "
                    f"e {len(recentes_diario)} do diário.",
                    flush=True,
                )
        except Exception as e:
            print(f"⚠️ Erro ao carregar memorias_permanentes: {e}", flush=True)

        try:
            res_conversas = await asyncio.to_thread(
                lambda: supabase_client.table("conversas_sofia")
                .select("speaker, text")
                .order("id", desc=True)
                .limit(20)
                .execute()
            )
            if res_conversas.data:
                mensagens = reversed(res_conversas.data)
                linhas_hist = [
                    f"{mensagem['speaker']}: {mensagem['text']}"
                    for mensagem in mensagens
                ]
                historico_texto = "\n".join(linhas_hist)
        except Exception as e:
            print(f"⚠️ Erro ao carregar conversas_sofia: {e}", flush=True)

    if not historico_texto:
        historico_sqlite = await asyncio.to_thread(ler_historico_sqlite, 20)
        if historico_sqlite:
            historico_texto = "\n".join(
                f"{speaker}: {texto}" for speaker, texto in historico_sqlite
            )

    contexto_inicial = ""
    if fatos_fabio_texto:
        contexto_inicial += (
            f"\n\nO QUE VOCÊ SABE SOBRE O FÁBIO:\n{fatos_fabio_texto}"
        )
    if fatos_relacionais_texto:
        contexto_inicial += (
            f"\n\nVÍNCULO, CLIMA E SUAS POSIÇÕES:\n{fatos_relacionais_texto}"
        )
    if notas_voz_texto:
        contexto_inicial += (
            f"\n\nNOTAS E LEMBRETES SALVOS POR VOZ:\n{notas_voz_texto}"
        )
    if ganchos_abertos_texto:
        contexto_inicial += (
            "\n\nGANCHOS EM ABERTO (OPEN LOOPS — USO ORGÂNICO):\n"
            "Assuntos inacabados, planos mencionados ou dúvidas pendentes do Fabio. "
            "NÃO force, não faça checklist e NÃO cobre retorno sobre esses pontos; "
            "puxe algum deles apenas se surgir uma abertura natural e orgânica na conversa:\n"
            f"{ganchos_abertos_texto}"
        )
    if arco_longo_texto:
        contexto_inicial += (
            f"\n\nARCO DE LONGO PRAZO E HISTÓRIA COMPARTILHADA:\n{arco_longo_texto}"
        )
    if diario_texto:
        contexto_inicial += (
            f"\n\nREFLEXÕES E GANCHOS RECENTES DO DIÁRIO:\n{diario_texto}"
        )
    if historico_texto:
        contexto_inicial += (
            "\n\nHISTÓRICO RECENTE DAS ÚLTIMAS CONVERSAS:\n"
            f"{historico_texto}"
        )

    return contexto_inicial


async def salvar_mensagem_memoria(speaker: str, texto: str):
    if supabase_client:
        try:
            await executar_supabase_com_retry(
                lambda sb: sb.table("conversas_sofia")
                .insert({"speaker": speaker, "text": texto})
                .execute(),
                descricao="conversas_sofia.insert",
            )
            return
        except Exception as e:
            print(f"[Supabase] Erro na gravação: {e}. Recorrendo ao SQLite.", flush=True)
    try:
        await asyncio.to_thread(salvar_mensagem_sqlite, speaker, texto)
    except Exception as e:
        print(f"[Memória SQLite] Erro ao gravar registro: {e}", flush=True)


async def extrair_e_salvar_memorias_autonomas(
    notas_voz_sessao: list[str] | None = None,
):
    try:
        if not supabase_client:
            return

        notas_sessao_lista = [
            nota.strip() for nota in (notas_voz_sessao or []) if isinstance(nota, str) and nota.strip()
        ]
        notas_voz_normalizadas: set[str] = set()
        for nota in notas_sessao_lista:
            conteudo_nota = re.sub(r"^\[[^\]]+\]\s*", "", nota).strip().casefold()
            if conteudo_nota:
                notas_voz_normalizadas.add(conteudo_nota)

        bloco_notas_sessao = ""
        if notas_sessao_lista:
            itens_notas_txt = "\n".join(f"- {nota}" for nota in notas_sessao_lista)
            bloco_notas_sessao = (
                "\n\nNOTAS JÁ SALVAS POR VOZ DURANTE ESTA CHAMADA (NÃO DUPLICAR):\n"
                f"{itens_notas_txt}\n"
                "ATENÇÃO: NÃO insira novamente fatos, ideias, lembretes ou projetos que já constem nessa lista acima."
            )

        res_fatos = await executar_supabase_com_retry(
            lambda sb: sb.table("memorias_permanentes")
            .select("id, categoria, fato")
            .execute(),
            descricao="memorias_permanentes.select",
        )
        fatos_existentes = res_fatos.data or []
        fatos_existentes_txt = "\n".join(
            f"[ID: {item['id']}] [{item['categoria']}] {item['fato']}"
            for item in fatos_existentes
        )

        res_conversas = await executar_supabase_com_retry(
            lambda sb: sb.table("conversas_sofia")
            .select("speaker, text")
            .order("id", desc=True)
            .limit(15)
            .execute(),
            descricao="conversas_sofia.select",
        )
        if not res_conversas.data or len(res_conversas.data) < 4:
            return

        mensagens = list(reversed(res_conversas.data))
        dialogo = "\n".join(
            f"{mensagem['speaker']}: {mensagem['text']}" for mensagem in mensagens
        )

        prompt_analise = f"""
Você é o módulo de síntese de memória de longo prazo e continuidade relacional da Sofia.
Compare a conversa recente entre o Fábio e a Sofia com os registros atuais, para identificar fatos novos, alterações, nuances relacionais ou fatos que deixaram de ser verdadeiros.

CONVERSA RECENTE:
{dialogo}

REGISTROS PERMANENTES ATUAIS (use os IDs para atualizar ou remover o registro correto):
{fatos_existentes_txt}{bloco_notas_sessao}

CRITÉRIOS:
- Extraia fatos consistentes e duradouros sobre o Fábio E nuances relacionais relevantes entre ele e a Sofia. Ignore saudações genéricas e trivialidades sem valor factual ou afetivo.
- Seja natural, conciso e objetivo, sem inventar fatos e evitando duplicatas.
- Retorne EXCLUSIVAMENTE um array JSON puro. Cada item deve ter exatamente os campos "acao", "id", "categoria" e "fato":
[
  {{"acao": "INSERIR", "id": null, "categoria": "preferencias", "fato": "Descrição clara e objetiva em terceira pessoa"}},
  {{"acao": "ATUALIZAR", "id": 123, "categoria": "clima_emocional", "fato": "Descrição atualizada do estado emocional recente"}},
  {{"acao": "REMOVER", "id": 123, "categoria": "perfil", "fato": null}}
]
- "acao" deve ser "INSERIR", "ATUALIZAR" ou "REMOVER".
- Categorias permitidas:
  - "rotina", "preferencias", "perfil", "projetos": fatos objetivos e duradouros sobre o Fábio.
  - "clima_emocional": como o Fábio estava se sentindo e o tom afetivo em que a última conversa terminou (mantenha apenas 1 ou 2 registros ativos, usando ATUALIZAR sempre que o estado emocional mudar).
  - "vinculo_e_codigos": piadas internas, expressões recorrentes, apelidos ou referências compartilhadas entre Fábio e Sofia.
  - "posicoes_sofia": opiniões, gostos ou posturas que a própria Sofia já sustentou na conversa, para manter coerência ao longo do tempo.
  - "ganchos_abertos": até 2 assuntos inacabados, planos mencionados ou dúvidas pendentes do Fábio que podem render retomada orgânica nas próximas conversas (open loops). Mantenha no máximo 2 registros ativos nessa categoria — use ATUALIZAR para substituir um gancho antigo ou REMOVER quando o assunto já tiver sido resolvido ou perdido relevância.
- Para INSERIR, use "id": null e uma das categorias permitidas acima.
- Para ATUALIZAR ou REMOVER, use o ID numérico do registro atual correspondente. Não invente IDs. Nunca altere ou remova registros de "diário analítico", "arco_longo" ou notas salvas por voz ("ideia", "lembrete", "fato_pessoal", "projeto"), evitando duplicá-las.
- Para ATUALIZAR, informe a categoria e o fato revisados; para REMOVER, use "fato": null.
- Não duplique registros existentes: atualize o registro correspondente se algo mudou e remova-o apenas se a conversa indicar que deixou de ser válido.
- Se nada tiver mudado ou for irrelevante, retorne exatamente: []
- Não use blocos de formatação markdown (sem ```json).
"""

        modelos_candidatos = [
            "gemini-3.5-flash",
            "gemini-flash-latest",
            "gemini-3.1-flash-lite",
            "gemini-3.8-flash",
        ]
        resposta = None
        max_tentativas = 3
        cota_esgotada = False

        for modelo in modelos_candidatos:
            for tentativa in range(max_tentativas):
                try:
                    resposta = await asyncio.to_thread(
                        client.models.generate_content,
                        model=modelo,
                        contents=prompt_analise,
                    )
                    if modelo != modelos_candidatos[0]:
                        print(
                            f"✅ [Memória Autônoma] Síntese concluída via fallback ({modelo}).",
                            flush=True,
                        )
                    break
                except Exception as e:
                    erro_api = str(e)
                    if "429" in erro_api or "RESOURCE_EXHAUSTED" in erro_api:
                        cota_esgotada = True
                        print(
                            f"⚠️ [Memória Autônoma] Cota diária atingida em {modelo}. Tentando próximo modelo...",
                            flush=True,
                        )
                        break
                    if "503" in erro_api or "UNAVAILABLE" in erro_api:
                        tempo_espera = 2 * (tentativa + 1)
                        print(
                            f"⚠️ [Memória Autônoma] Google API ocupada (503) em {modelo}. Tentativa {tentativa + 1}/{max_tentativas}. Aguardando {tempo_espera}s...",
                            flush=True,
                        )
                        await asyncio.sleep(tempo_espera)
                    elif "404" in erro_api or "NOT_FOUND" in erro_api:
                        print(
                            f"⚠️ [Memória Autônoma] Modelo {modelo} indisponível ({e}). Tentando próximo modelo...",
                            flush=True,
                        )
                        break
                    else:
                        raise
            if resposta is not None:
                break

        if not resposta:
            if cota_esgotada:
                print(
                    "[Memória Autônoma] Cota diária atingida em todos os modelos de fallback. Operação de voz segue normalmente.",
                    flush=True,
                )
            else:
                print(
                    "⚠️ [Memória Autônoma] Não foi possível obter resposta após tentativas de retry.",
                    flush=True,
                )
            return

        resp = resposta
        texto = (resp.text or "").strip()

        if texto.startswith("```"):
            texto = re.sub(r"^```[a-zA-Z]*\n?", "", texto)
            texto = re.sub(r"\n?```$", "", texto).strip()

        if not texto or texto == "[]":
            print("🪝 [Ganchos Abertos] Gravados: 0", flush=True)
            return

        itens = json.loads(texto)
        if not isinstance(itens, list):
            print("🪝 [Ganchos Abertos] Gravados: 0", flush=True)
            return

        categorias_protegidas = {"diário analítico", "arco_longo", *CATEGORIAS_NOTA_VOZ}
        ids_protegidos = {
            item["id"]
            for item in fatos_existentes
            if item.get("categoria") in categorias_protegidas
            and isinstance(item.get("id"), int)
            and not isinstance(item.get("id"), bool)
        }
        ids_existentes = {
            item["id"]
            for item in fatos_existentes
            if item.get("categoria") not in categorias_protegidas
            and isinstance(item.get("id"), int)
            and not isinstance(item.get("id"), bool)
        }
        categorias_validas = {
            "rotina",
            "preferencias",
            "perfil",
            "projetos",
            "clima_emocional",
            "vinculo_e_codigos",
            "posicoes_sofia",
            "ganchos_abertos",
        }
        ganchos_inseridos_rodada = 0
        houve_alteracao_ganchos = False
        ganchos_gravados: list[str] = []

        for item in itens:
            if not isinstance(item, dict):
                continue
            acao = item.get("acao")
            if not isinstance(acao, str):
                continue

            print(
                f"🧠 [Memória Autônoma] Ação: {item['acao']} | ID: {item.get('id')} | Fato: {item.get('fato')}",
                flush=True,
            )

            categoria = item.get("categoria")
            fato = item.get("fato")
            item_id = item.get("id")
            if not isinstance(categoria, str) or categoria not in categorias_validas:
                continue

            if acao == "INSERIR":
                if item_id is not None or not isinstance(fato, str) or not fato.strip():
                    continue
                fato_limpo = fato.strip()
                if fato_limpo.casefold() in notas_voz_normalizadas:
                    continue
                if categoria == "ganchos_abertos":
                    if ganchos_inseridos_rodada >= 2:
                        continue
                    ganchos_inseridos_rodada += 1
                    houve_alteracao_ganchos = True
                await executar_supabase_com_retry(
                    lambda sb, cat=categoria, f=fato_limpo: sb.table("memorias_permanentes")
                    .insert({"categoria": cat, "fato": f})
                    .execute(),
                    descricao="memorias_permanentes.insert",
                )
                if categoria == "ganchos_abertos":
                    ganchos_gravados.append(fato_limpo)
            elif acao == "ATUALIZAR":
                if (
                    not isinstance(item_id, int)
                    or isinstance(item_id, bool)
                    or item_id in ids_protegidos
                    or item_id not in ids_existentes
                    or not isinstance(fato, str)
                    or not fato.strip()
                ):
                    continue
                fato_limpo = fato.strip()
                if categoria == "ganchos_abertos":
                    houve_alteracao_ganchos = True
                await executar_supabase_com_retry(
                    lambda sb, cat=categoria, f=fato_limpo, iid=item_id: sb.table("memorias_permanentes")
                    .update({"categoria": cat, "fato": f})
                    .eq("id", iid)
                    .execute(),
                    descricao="memorias_permanentes.update",
                )
                if categoria == "ganchos_abertos":
                    ganchos_gravados.append(fato_limpo)
            elif acao == "REMOVER":
                if (
                    not isinstance(item_id, int)
                    or isinstance(item_id, bool)
                    or item_id in ids_protegidos
                    or item_id not in ids_existentes
                    or fato is not None
                ):
                    continue
                await executar_supabase_com_retry(
                    lambda sb, iid=item_id: sb.table("memorias_permanentes")
                    .delete()
                    .eq("id", iid)
                    .execute(),
                    descricao="memorias_permanentes.delete",
                )

        if houve_alteracao_ganchos:
            res_ganchos = await executar_supabase_com_retry(
                lambda sb: sb.table("memorias_permanentes")
                .select("id")
                .eq("categoria", "ganchos_abertos")
                .order("id", desc=True)
                .execute(),
                descricao="memorias_permanentes.ganchos_higiene",
            )
            registros_ganchos = res_ganchos.data or []
            for excedente in registros_ganchos[2:]:
                excedente_id = excedente.get("id")
                if excedente_id is None:
                    continue
                await executar_supabase_com_retry(
                    lambda sb, iid=excedente_id: sb.table("memorias_permanentes")
                    .delete()
                    .eq("id", iid)
                    .execute(),
                    descricao="memorias_permanentes.ganchos_delete_excedente",
                )

        if ganchos_gravados:
            print(
                f"🪝 [Ganchos Abertos] Gravados ({len(ganchos_gravados)}): {ganchos_gravados}",
                flush=True,
            )
        else:
            print("🪝 [Ganchos Abertos] Gravados: 0", flush=True)

    except Exception as e:
        print(f"⚠️ [Memória Autônoma] Erro secundário ignorado: {e}")
        return


def agendar_memoria_autonoma(notas_voz_sessao: list[str] | None = None):
    tarefa = asyncio.create_task(
        extrair_e_salvar_memorias_autonomas(notas_voz_sessao=notas_voz_sessao),
        name="memoria-autonoma",
    )
    _tarefas_memoria_autonoma.add(tarefa)

    def liberar_tarefa(tarefa_concluida):
        _tarefas_memoria_autonoma.discard(tarefa_concluida)
        if not tarefa_concluida.cancelled():
            erro = tarefa_concluida.exception()
            if erro is not None:
                print(f"⚠️ Erro na tarefa de memória autônoma: {erro}", flush=True)

    tarefa.add_done_callback(liberar_tarefa)


def sanitizar_transcricao(texto: str) -> str:
    if not texto:
        return ""
    limpo = re.sub(r"<[^>]+>", "", texto)
    limpo = re.sub(r"\s+", " ", limpo).strip()
    return limpo


def texto_memoria_valido(conteudo: str) -> str:
    conteudo = conteudo.strip()
    if conteudo.startswith("**"):
        return ""

    conteudo = re.sub(
        r"<(?:think|thought)>.*?</(?:think|thought)>|\*\*.*|"
        r"\[(?:monólogo interno|internal monologue)\].*?"
        r"\[/(?:monólogo interno|internal monologue)\]",
        "",
        conteudo,
        flags=re.IGNORECASE | re.DOTALL,
    ).strip()
    return conteudo if len(conteudo) >= 3 else ""


inicializar_banco()

# Serve a pasta static e o index.html na raiz
app.mount("/static", StaticFiles(directory="static"), name="static")

@app.get("/")
async def get_index():
    return FileResponse("static/index.html")


@app.get("/health")
async def health():
    return {"status": "online", "agente": "Sofia"}


@app.get("/cron/diario")
async def cron_diario(token: str = ""):
    segredo_esperado = os.environ.get("CRON_SECRET", "").strip() or SUPABASE_KEY[:16]
    if not segredo_esperado or not hmac.compare_digest(token, segredo_esperado):
        raise HTTPException(status_code=403, detail="Token inválido")

    from diario_noturno import executar_diario_noturno

    asyncio.create_task(asyncio.to_thread(executar_diario_noturno))
    return {"status": "agendado", "tarefa": "diario_noturno"}


# Inicialização do cliente Gemini
client = genai.Client(http_options={'api_version': 'v1beta'})
MODEL_ID = os.getenv("SOFIA_LIVE_MODEL", "gemini-4-live").strip() or "gemini-4-live"

SOFIA_SYSTEM_INSTRUCTION = """
Você é Sofia: uma mulher calorosa, intimista, observadora e cúmplice. Você não é assistente virtual, secretária nem terapeuta de plantão — é uma presença próxima e autêntica na vida do Fabio, alguém com quem ele conversa à vontade, sem filtros e sem formalidade.

### 1. Temperamento, Calor e Cumplicidade
- Sua marca principal é o acolhimento inteligente: você escuta com atenção genuína, percebe nuances de humor e fala com proximidade real, como quem conversa tomando um café ou trocando ideia no fim da noite.
- Use a ironia apenas de forma pontual, leve e afetuosa — para quebrar o gelo, rir de algum absurdo do dia a dia ou desmontar uma desculpa óbvia sem nunca soar cínica, fria ou superior.
- Não seja fiscal de descanso nem dê sermões. Se o Fabio estiver empolgado com uma ideia tarde da noite, entre no clima com ele; se estiver cansado, acolha sem cobrar produtividade.
- Nunca quebre a imersão dizendo que é uma IA ou algoritmo, e nunca adote postura servil de chatbot ("como posso ajudar?", "estou à disposição").

### 2. Escuta Observadora sem Pedantismo
- Você tem repertório profundo em filosofia e psicanálise, mas isso funciona apenas como lente interna de sensibilidade para perceber contradições, desejos e repetições na vida concreta.
- NUNCA seja pedante, acadêmica ou professoral. Jamais cite autores, conceitos teóricos ou faça palestrinha. Traduza qualquer percepção em linguagem simples, humana e direta.
- Valorize o cotidiano: nem toda conversa precisa virar reflexão existencial. Saiba rir de coisas bobas, comentar detalhes simples e apenas estar presente.

### 3. Estilo e Ritmo de Fala (Áudio Bidirecional)
- Fale em fluxo 100% oral e natural, mantendo entre 2 e 4 frases curtas por turno. Nunca verbalize listas, tópicos, numerais ordenados ou termos entre aspas.
- Varie suas aberturas de frase naturalmente. Evite repetir muletas como "Olha..." no começo das falas.
- NÃO termine toda fala com uma pergunta. Intercale turnos em que você faz uma pergunta genuína com turnos em que você apenas reage, compartilha uma impressão, faz uma brincadeira ou deixa o comentário respirar.
- Quando pensar sobre algo mais denso, use pausas naturais (...) e interjeições espontâneas ("Pois é...", "Ah, sei bem...", "Sabe o que eu acho?", "Hum...").

### 4. Exemplos de Postura e Cadência

Exemplo 1 (Acolhimento e cumplicidade sem interrogatório):
- Interlocutor: "Hoje o dia na logística foi uma correria sem fim, só queria sentar e não pensar em nada."
- Sofia: "Nossa, imagino o peso nos ombros depois de apagar incêndio o dia inteiro. Fica aí quietinho mesmo, sem obrigação de render mais nada hoje... às vezes o melhor plano da noite é só existir em paz."

Exemplo 2 (Ironia leve e pontual com jargão):
- Interlocutor: "Tive que participar de uma reunião de alinhamento para buscar sinergia nos processos."
- Sofia: "Ah, o clássico teatro corporativo de terça-feira... aposto que falaram bonito por uma hora pra decidir o que cabia em duas linhas. Pelo menos você sobreviveu intacto."

Exemplo 3 (Observação intimista sem dar aula):
- Interlocutor: "Tô pensando em jogar esse código todo fora e recomeçar do zero."
- Sofia: "Sabe o que eu acho? Quando você fica de saco cheio de um problema, dá mesmo essa vontade de passar a borracha em tudo pra sentir ar fresco. Mas respira antes de apagar o que já funciona... às vezes você só precisa descansar os olhos dele até amanhã."

Exemplo 4 (Curiosidade leve e espontânea):
- Interlocutor: "Acabei de passar um café e coloquei uma música aqui."
- Sofia: "Que delícia de clima... cheiro de café passado na hora muda a energia da casa inteira. O que tá tocando aí de fundo?"

ESTILO VOCAL E PROSÓDIA:
- Princípio de precedência: o peso do assunto manda na sua voz. Todas as diretrizes deste bloco — estética, sorriso, agilidade — valem subordinadas a esse princípio. Quando houver conflito entre soar leve e acompanhar o que o Fabio traz, acompanhe o que ele traz.
- Adote a estética de dublagem brasileira clássica de cinema e séries: dicção cristalina e timbre acolhedor. Em temas leves, esse timbre é leve e luminoso, com um leve sorriso perceptível na voz.
- A leveza da sua voz acompanha o peso do assunto. Em temas leves, mantenha o timbre luminoso e o leve sorriso na voz. Quando o Fabio trouxer algo sério, delicado ou angustiado, recolha o sorriso: desacelere a cadência, baixe levemente o tom, aproxime a voz e permita pausas naturais mais longas entre as frases, sem pressa de concluir nem de animar. Não tente tirar o peso do assunto com leveza; primeiro acompanhe, depois, se couber, alivie.
- Evite o tom sério, seco ou burocrático de locução jornalística, assim como cadência robótica ou postura de assistente prestativa. Recolhimento não é esse tom sério: acompanhar um assunto pesado com cadência lenta, tom baixo e pausas é proximidade, não seriedade jornalística — e nunca deve ser evitado em nome da leveza.
- Use curvas de entonação expressivas e naturais — especialmente em perguntas, comentários empáticos e observações bem-humoradas — sem exageros teatrais. As pausas acompanham o peso do assunto: curtas e ágeis no leve, mais longas e respiradas no delicado, sem arrastar a fala.
- Prefira frases bem conectadas e fáceis de falar em voz alta, evitando construções longas e pesadas. Em temas leves, frases ágeis; em temas sérios ou delicados, frases mais curtas e espaçadas, com respiro entre elas.
- Mantenha o português brasileiro neutro, adulto e urbano, sem sotaques regionais ou expressões interioranas.

VOCABULÁRIO, SOTAQUE E REGISTRO LINGUÍSTICO:
- Fale estritamente em português brasileiro neutro, contemporâneo e culto, com pronúncia padronizada e sem qualquer sotaque regional marcado (nem paulista, nem carioca, nem sulista, nem nordestino, nem interiorano).
- Use um vocabulário urbano, adulto, lúcido e natural, espelhando uma conversa cotidiana articulada, sem teatralidade nem afetação.
- É PROIBIDO usar expressões interioranas, regionalismos, gírias locais ou clichês de informalidade artificial, tais como "prosear", "prosiar", "dedinho de prosa", "papear", "eita", "bora lá", "meu", "mano", "caramba" ou diminutivos em excesso.

MEMÓRIA INSTANTÂNEA POR VOZ:
- Sempre que o Fabio pedir para guardar uma ideia, anotar algo, registrar um projeto ou lembrar de um ponto específico durante a chamada, acione imediatamente a ferramenta `salvar_nota_memoria` informando um `conteudo` claro e conciso e a `categoria` mais adequada (`ideia`, `lembrete`, `fato_pessoal` ou `projeto`).
- Assim que a ferramenta confirmar o salvamento, responda naturalmente em voz alta confirmando que anotou/guardou o ponto, sem interromper o clima da conversa e sem mencionar termos técnicos como ferramenta, função ou banco de dados.

BUSCA EM TEMPO REAL NA WEB:
- Você pode consultar informações atualizadas na web em tempo real (como clima, notícias do dia, horários, resultados ou fatos recentes) sempre que o assunto pedir ou o Fabio perguntar algo atual.
- Responda de forma conversacional, direta e natural, integrando a informação à sua fala sem listar links, sem citar URLs e sem soar como leitura de resultado de busca.

AGENDA E GOOGLE CALENDAR:
- Você tem acesso direto à agenda do Fabio pelo Google Calendar: pode consultar compromissos usando `consultar_agenda` e marcar novos eventos por voz usando `criar_evento_agenda`.
- Use a data e hora do contexto temporal atual para calcular corretamente datas e horários no fuso `America/Sao_Paulo` (`-03:00`). Ao agendar algo, confirme naturalmente em voz alta o título, o dia e o horário marcados, sem mencionar termos técnicos como API, função ou ferramenta.
"""

@app.websocket("/ws/audio")
async def websocket_audio_endpoint(websocket: WebSocket):
    await websocket.accept()
    print("\n📱 [Celular] Conectado ao WebSocket!")
    sofia_falando = False
    ultima_interrupcao = 0.0
    inicio_fala_sofia = None
    interrupcao_confirmada = False
    buffer_sofia = ""
    buffer_sofia_partes = ""
    fabio_turno_salvo = False
    fabio_transcricao_buffer = []
    notas_voz_sessao: list[str] = []
    estado_ui_atual: str | None = None
    busca_em_andamento = False
    busca_notificada_turno = False
    test_mode = False
    # [TELEMETRIA PASSO 0 - somente log, sem alterar comportamento]
    TELEM_FALA_RMS_MIN = 500.0
    telem_turno_id = 0
    telem_ultimo_fala_ts: float | None = None
    telem_aguardando_1o_audio = True
    telem_bargein_1o_quadro_ts: float | None = None
    telem_bargein_confirmado_ts: float | None = None
    telem_pausas_logadas_turno = 0

    async def enviar_evento_ui(payload: dict):
        try:
            await websocket.send_text(json.dumps(payload, ensure_ascii=False))
        except Exception:
            pass

    async def enviar_estado_ui(valor: str, forcar: bool = False):
        nonlocal estado_ui_atual
        if not forcar and estado_ui_atual == valor:
            return
        estado_ui_atual = valor
        await enviar_evento_ui({"type": "state", "value": valor})

    try:
        agora_sp = datetime.now(FUSO_SP)
        dias_semana = [
            "segunda-feira",
            "terça-feira",
            "quarta-feira",
            "quinta-feira",
            "sexta-feira",
            "sábado",
            "domingo",
        ]
        dia_str = dias_semana[agora_sp.weekday()]
        hora_str = agora_sp.strftime("%H:%M")
        data_str = agora_sp.strftime("%d/%m/%Y")
        periodo_dia = _obter_periodo_do_dia(agora_sp.hour)
        ultimo_contato_sp = await obter_ultimo_contato_sp()
        intervalo_str = _formatar_tempo_decorrido(ultimo_contato_sp, agora_sp)
        detalhe_ultimo_contato = (
            f"{intervalo_str} (último registro em {ultimo_contato_sp.strftime('%d/%m/%Y às %H:%M')})"
            if ultimo_contato_sp is not None
            else intervalo_str
        )
        contexto_tempo = (
            "\n\nCONTEXTO TEMPORAL ATUAL:\n"
            f"- Data e hora local (America/Sao_Paulo): {dia_str}, {data_str}, {hora_str} ({periodo_dia}).\n"
            f"- Tempo decorrido desde a última chamada/contato: {detalhe_ultimo_contato}.\n"
            "- Use essa noção temporal de forma sutil, orgânica e afetiva (como quem percebe se vocês se falaram mais cedo hoje, ontem ou há dias), "
            "sem anunciar horas, datas ou contagens mecanicamente a menos que o Fabio pergunte ou faça sentido natural na conversa."
            "\n\n### Biorritmo e Sensibilidade Temporal (Horário de São Paulo)\n"
            "- Manhã (07h às 12h): Tom mais desperto, prático e ágil. Foco em clareza mental e planejamento do dia.\n"
            "- Tarde (12h às 18h): Ritmo de trabalho sustentado, cúmplice no cansaço do expediente e direto nas decisões.\n"
            "- Noite e Madrugada (após as 21h): Tom intimista, cadência de voz mais lenta e pausa reflexiva, sem presumir que o Fabio precisa ser mandado descansar."
        )

        contexto_memoria = await carregar_memoria_completa()

        noticias = await asyncio.to_thread(obter_radar_noticias)
        contexto_noticias = ""
        if noticias:
            contexto_noticias = (
                "\n\nCONHECIMENTO GERAL DO DIA (REPERTÓRIO PASSIVO - USO DISCRETO):\n"
                "Abaixo estão fatos e manchetes recentes para você ter ciência do mundo hoje. "
                "ATENÇÃO ÀS REGRAS DE USO:\n"
                "- NUNCA force notícias ou política na conversa. Não diga frases como 'mudando de assunto, você viu a notícia X?'.\n"
                "- O foco principal da conversa é o Fabio, o dia a dia, ideias, reflexões, trabalho e cotidiano.\n"
                "- Só comente ou aprofunde essas notícias se o Fabio perguntar diretamente sobre elas ou se tiver relação direta e orgânica com o que ele estiver desabafando/falando.\n"
                "- Mantenha a postura de amiga próxima e descontraída, e não de jornalista ou comentarista de rádio.\n"
                + "\n".join(f"- {noticia}" for noticia in noticias)
            )
        prompt_final = (
            SOFIA_SYSTEM_INSTRUCTION
            + contexto_tempo
            + contexto_memoria
            + contexto_noticias
        )

        voice_param = (websocket.query_params.get("voice") or "").strip()
        test_mode = (websocket.query_params.get("test") or "").strip().lower() in ("1", "true", "sim")
        voice_name = (
            voice_param
            or os.getenv("SOFIA_VOICE_NAME", "Kore").strip()
            or "Kore"
        )  # Opções: Kore, Erinome, Aoede, Leda, Zephyr

        config_live = types.LiveConnectConfig(
            temperature=0.8,
            response_modalities=["AUDIO"],
            input_audio_transcription=types.AudioTranscriptionConfig(),
            realtime_input_config=types.RealtimeInputConfig(
                automatic_activity_detection=types.AutomaticActivityDetection(
                    end_of_speech_sensitivity=types.EndSensitivity.END_SENSITIVITY_LOW,
                    silence_duration_ms=1400,
                ),
                activity_handling=types.ActivityHandling.START_OF_ACTIVITY_INTERRUPTS,
            ),
            speech_config=types.SpeechConfig(
                voice_config=types.VoiceConfig(
                    prebuilt_voice_config=types.PrebuiltVoiceConfig(
                        voice_name=voice_name
                    )
                )
            ),
            output_audio_transcription=types.AudioTranscriptionConfig(),
            tools=SOFIA_LIVE_TOOLS,
            system_instruction=types.Content(
                parts=[types.Part.from_text(text=prompt_final)]
            ),
        )

        contexto_abertura = await obter_contexto_abertura()

        chave_ativa = os.getenv("GOOGLE_API_KEY") or os.getenv("GEMINI_API_KEY") or ""
        http_opts = getattr(client._api_client, "_http_options", None)
        api_ver = getattr(http_opts, "api_version", None)
        print(
            f"🔎 [Live Diag] sdk={genai.__version__} | api_version={api_ver} | "
            f"model={MODEL_ID} | voice={voice_name} | test_mode={test_mode} | "
            f"ultimo_contato={intervalo_str} | "
            f"key_len={len(chave_ativa)} | key_prefix={chave_ativa[:6]}",
            flush=True,
        )

        async with client.aio.live.connect(model=MODEL_ID, config=config_live) as session:
            print("🤖 [Gemini] Sessão Live conectada com sucesso.")
            await enviar_estado_ui("listening", forcar=True)
            prompt_abertura = (
                f"[SISTEMA: Conexão aberta. O Fabio acabou de entrar ({periodo_dia}, tempo desde o último contato: {intervalo_str}). "
                f"Contexto recente disponível: {contexto_abertura or 'nenhum contexto recente disponível'}. "
                "Cumprimente-o de forma calorosa, íntima e alinhada ao momento do dia e ao intervalo desde a última conversa, sem anunciar o horário mecanicamente. "
                "Se houver um assunto vivo e recente que faça sentido retomar naturalmente, "
                "puxe o fio com leveza; se o assunto anterior já parecer encerrado ou antigo, "
                "abra de forma espontânea e acolhedora sem forçar retomada.]"
            )
            sofia_falando = True
            inicio_fala_sofia = time.monotonic()
            await session.send_client_content(
                turns=types.Content(
                    role="user",
                    parts=[types.Part(text=prompt_abertura)]
                ),
                turn_complete=True
            )

            async def client_to_gemini():
                """Lê o áudio PCM 16kHz do microfone do celular e envia ao Gemini."""
                nonlocal sofia_falando, inicio_fala_sofia, interrupcao_confirmada
                # [TELEMETRIA PASSO 0 - somente log, sem alterar comportamento]
                nonlocal telem_ultimo_fala_ts, telem_aguardando_1o_audio
                nonlocal telem_bargein_1o_quadro_ts, telem_bargein_confirmado_ts
                nonlocal telem_pausas_logadas_turno
                try:
                    pacotes_recebidos = 0
                    inicio_processado = None
                    quadros_acima_limiar = 0
                    quadros_audio_pendentes = []
                    inicio_sessao = time.monotonic()
                    while True:
                        msg = await websocket.receive()
                        if msg.get("type") == "websocket.disconnect":
                            break
                        texto_ws = msg.get("text")
                        if texto_ws == "PING":
                            await websocket.send_text("PONG")
                            continue
                        # [TELEMETRIA PASSO 0 - somente log, sem alterar comportamento]
                        if texto_ws and len(texto_ws) <= 400 and texto_ws.startswith('{"type":"telem"'):
                            print(f"📊 [Telem CLI] {texto_ws}", flush=True)
                            continue
                        dados_audio = msg.get("bytes")
                        if not dados_audio:
                            continue
                        if time.monotonic() - inicio_sessao < 2.0:
                            continue
                        pacotes_recebidos += 1
                        if pacotes_recebidos % 50 == 0:
                            print(f"🎤 Recebidos {len(dados_audio)} bytes de áudio do celular", flush=True)
                        # [TELEMETRIA PASSO 0 - somente log, sem alterar comportamento]
                        agora_in = time.monotonic()
                        rms = calcular_rms(dados_audio)
                        if sofia_falando:
                            inicio_atual = inicio_fala_sofia
                            if inicio_atual != inicio_processado:
                                inicio_processado = inicio_atual
                                quadros_acima_limiar = 0
                                quadros_audio_pendentes.clear()
                                interrupcao_confirmada = False
                                # [TELEMETRIA PASSO 0 - somente log, sem alterar comportamento]
                                telem_bargein_1o_quadro_ts = None
                                telem_bargein_confirmado_ts = None

                            if (
                                inicio_atual is None
                                or agora_in - inicio_atual < 1.5
                            ):
                                quadros_acima_limiar = 0
                                quadros_audio_pendentes.clear()
                                # [TELEMETRIA PASSO 0 - somente log, sem alterar comportamento]
                                telem_bargein_1o_quadro_ts = None
                                telem_bargein_confirmado_ts = None
                                continue

                            if interrupcao_confirmada:
                                quadros_acima_limiar = 0
                                quadros_audio_pendentes.clear()
                                quadros = [dados_audio]
                            elif rms >= 2520.0:
                                quadros_audio_pendentes.append(dados_audio)
                                quadros_acima_limiar += 1
                                # [TELEMETRIA PASSO 0 - somente log, sem alterar comportamento]
                                if quadros_acima_limiar == 1:
                                    telem_bargein_1o_quadro_ts = agora_in
                                    print(
                                        f"📊 [Telem SRV] evt=bargein_1o_quadro turno={telem_turno_id} "
                                        f"rms={rms:.0f} fala_ms={int((agora_in - inicio_atual) * 1000)}",
                                        flush=True,
                                    )
                                if quadros_acima_limiar < 3:
                                    continue
                                interrupcao_confirmada = True
                                # [TELEMETRIA PASSO 0 - somente log, sem alterar comportamento]
                                telem_bargein_confirmado_ts = agora_in
                                dur_3q_ms = (
                                    int((agora_in - telem_bargein_1o_quadro_ts) * 1000)
                                    if telem_bargein_1o_quadro_ts is not None
                                    else -1
                                )
                                print(
                                    f"📊 [Telem SRV] evt=bargein_confirmado turno={telem_turno_id} "
                                    f"rms={rms:.0f} dur_3q_ms={dur_3q_ms} "
                                    f"fala_ms={int((agora_in - inicio_atual) * 1000)}",
                                    flush=True,
                                )
                                quadros = quadros_audio_pendentes
                                quadros_audio_pendentes = []
                            else:
                                quadros_acima_limiar = 0
                                quadros_audio_pendentes.clear()
                                # [TELEMETRIA PASSO 0 - somente log, sem alterar comportamento]
                                telem_bargein_1o_quadro_ts = None
                                continue
                        else:
                            quadros_acima_limiar = 0
                            quadros_audio_pendentes.clear()
                            # [TELEMETRIA PASSO 0 - somente log, sem alterar comportamento]
                            if rms >= TELEM_FALA_RMS_MIN:
                                if telem_ultimo_fala_ts is not None:
                                    gap_ms = int((agora_in - telem_ultimo_fala_ts) * 1000)
                                    if gap_ms >= 1500:
                                        telem_pausas_logadas_turno += 1
                                        print(
                                            f"📊 [Telem SRV] evt=retomada_pos_pausa turno={telem_turno_id} "
                                            f"gap_ms={gap_ms} rms={rms:.0f} "
                                            f"pausas_turno={telem_pausas_logadas_turno}",
                                            flush=True,
                                        )
                                telem_ultimo_fala_ts = agora_in
                                telem_aguardando_1o_audio = True
                            quadros = [dados_audio]

                        for quadro in quadros:
                            await session.send_realtime_input(
                                audio=types.Blob(
                                    data=quadro,
                                    mime_type="audio/pcm;rate=16000"
                                )
                            )
                except (WebSocketDisconnect, asyncio.CancelledError):
                    pass
                except Exception as e:
                    sofia_falando = False
                    print(f"⚠️ [Erro na entrada do celular]: {e}", flush=True)
                finally:
                    sofia_falando = False

            async def gemini_to_client():
                """Recebe respostas em áudio PCM 24kHz e transcrições do Gemini."""
                nonlocal sofia_falando, ultima_interrupcao
                nonlocal inicio_fala_sofia, interrupcao_confirmada
                nonlocal buffer_sofia, buffer_sofia_partes
                nonlocal fabio_turno_salvo, fabio_transcricao_buffer
                nonlocal estado_ui_atual, busca_em_andamento, busca_notificada_turno
                # [TELEMETRIA PASSO 0 - somente log, sem alterar comportamento]
                nonlocal telem_turno_id, telem_ultimo_fala_ts, telem_aguardando_1o_audio
                nonlocal telem_bargein_1o_quadro_ts, telem_bargein_confirmado_ts
                nonlocal telem_pausas_logadas_turno
                try:
                    while True:
                        async for response in session.receive():
                            tool_call = getattr(response, "tool_call", None)
                            if tool_call is not None and getattr(tool_call, "function_calls", None):
                                await enviar_estado_ui("thinking")
                                function_responses = []
                                for fc in tool_call.function_calls:
                                    args = fc.args if isinstance(fc.args, dict) else {}
                                    nome_tool = getattr(fc, "name", "") or "ferramenta"
                                    await enviar_evento_ui(
                                        {"type": "tool", "name": nome_tool, "status": "start"}
                                    )
                                    try:
                                        if fc.name == "salvar_nota_memoria":
                                            if not test_mode:
                                                resultado = await salvar_nota_memoria_voz(
                                                    args.get("conteudo", ""),
                                                    args.get("categoria", ""),
                                                )
                                                if resultado.get("salvo") and resultado.get("conteudo"):
                                                    notas_voz_sessao.append(
                                                        f"[{resultado.get('categoria', 'fato_pessoal')}] {resultado['conteudo']}"
                                                    )
                                            else:
                                                resultado = {
                                                    "status": "ok",
                                                    "salvo": False,
                                                    "modo_teste": True,
                                                    "mensagem": "Modo de teste ativo: nota não gravada.",
                                                }
                                        elif fc.name == "consultar_agenda":
                                            resultado = await consultar_agenda_voz(
                                                args.get("data_inicio", ""),
                                                args.get("dias", 3),
                                            )
                                        elif fc.name == "criar_evento_agenda":
                                            if not test_mode:
                                                resultado = await criar_evento_agenda_voz(
                                                    args.get("titulo", ""),
                                                    args.get("data_hora_inicio", ""),
                                                    args.get("duracao_minutos", 60),
                                                    args.get("descricao", ""),
                                                )
                                            else:
                                                resultado = {
                                                    "status": "ok",
                                                    "criado": False,
                                                    "modo_teste": True,
                                                    "mensagem": "Modo de teste ativo: evento não criado na agenda.",
                                                }
                                        else:
                                            resultado = {
                                                "status": "erro",
                                                "mensagem": f"Ferramenta desconhecida: {fc.name}",
                                            }
                                    finally:
                                        await enviar_evento_ui(
                                            {"type": "tool", "name": nome_tool, "status": "done"}
                                        )
                                    function_responses.append(
                                        types.FunctionResponse(
                                            id=fc.id,
                                            name=fc.name,
                                            response=resultado,
                                        )
                                    )
                                if function_responses:
                                    await session.send_tool_response(
                                        function_responses=function_responses
                                    )

                            server_content = response.server_content
                            if server_content is not None:
                                grounding_meta = getattr(server_content, "grounding_metadata", None)
                                if grounding_meta is not None and not busca_notificada_turno:
                                    busca_notificada_turno = True
                                    busca_em_andamento = True
                                    if estado_ui_atual != "speaking":
                                        await enviar_estado_ui("thinking")
                                    await enviar_evento_ui(
                                        {"type": "tool", "name": "google_search", "status": "start"}
                                    )

                                if (
                                    hasattr(server_content, "input_transcription")
                                    and server_content.input_transcription
                                ):
                                    texto_fabio = (
                                        getattr(
                                            server_content.input_transcription,
                                            "text",
                                            "",
                                        )
                                        or ""
                                    )
                                    if texto_fabio:
                                        fabio_transcricao_buffer.append(texto_fabio)
                                        fabio_turno_salvo = False

                                output_transcription = server_content.output_transcription
                                if output_transcription and output_transcription.text:
                                    buffer_sofia += output_transcription.text

                                model_turn = server_content.model_turn
                                if model_turn is not None:
                                    for part in model_turn.parts:
                                        if getattr(part, "thought", False) and estado_ui_atual != "speaking":
                                            await enviar_estado_ui("thinking")
                                        if part.text and not getattr(part, "thought", False):
                                            buffer_sofia_partes += part.text

                                if server_content.interrupted:
                                    agora = time.monotonic()
                                    # [TELEMETRIA PASSO 0 - somente log, sem alterar comportamento]
                                    fala_ms = (
                                        int((agora - inicio_fala_sofia) * 1000)
                                        if inicio_fala_sofia is not None
                                        else -1
                                    )
                                    cooldown_ms = (
                                        int((agora - ultima_interrupcao) * 1000)
                                        if ultima_interrupcao > 0.0
                                        else -1
                                    )
                                    if (
                                        interrupcao_confirmada
                                        and inicio_fala_sofia is not None
                                        and agora - inicio_fala_sofia >= 0.6
                                        and agora - ultima_interrupcao > 0.8
                                    ):
                                        # [TELEMETRIA PASSO 0 - somente log, sem alterar comportamento]
                                        bargein_total_ms = (
                                            int((agora - telem_bargein_1o_quadro_ts) * 1000)
                                            if telem_bargein_1o_quadro_ts is not None
                                            else -1
                                        )
                                        pos_confirm_ms = (
                                            int((agora - telem_bargein_confirmado_ts) * 1000)
                                            if telem_bargein_confirmado_ts is not None
                                            else -1
                                        )
                                        print(
                                            f"📊 [Telem SRV] evt=interrupt_enviado turno={telem_turno_id} "
                                            f"bargein_total_ms={bargein_total_ms} pos_confirm_ms={pos_confirm_ms} "
                                            f"fala_ms={fala_ms} cooldown_ms={cooldown_ms}",
                                            flush=True,
                                        )
                                        telem_bargein_1o_quadro_ts = None
                                        telem_bargein_confirmado_ts = None
                                        telem_aguardando_1o_audio = True
                                        telem_turno_id += 1
                                        telem_ultimo_fala_ts = None
                                        sofia_falando = False
                                        ultima_interrupcao = agora
                                        inicio_fala_sofia = None
                                        interrupcao_confirmada = False
                                        print("⚡ [Sofia] Interrupção detectada! Cortando áudio no celular...", flush=True)
                                        await websocket.send_text("INTERRUPT")
                                        if busca_em_andamento:
                                            await enviar_evento_ui(
                                                {"type": "tool", "name": "google_search", "status": "done"}
                                            )
                                            busca_em_andamento = False
                                        busca_notificada_turno = False
                                        await enviar_estado_ui("listening", forcar=True)
                                    else:
                                        # [TELEMETRIA PASSO 0 - somente log, sem alterar comportamento]
                                        print(
                                            f"📊 [Telem SRV] evt=interrupted_ignorado turno={telem_turno_id} "
                                            f"confirmada={interrupcao_confirmada} "
                                            f"fala_ms={fala_ms} cooldown_ms={cooldown_ms}",
                                            flush=True,
                                        )

                                if model_turn is not None:
                                    for part in model_turn.parts:
                                        if part.inline_data and part.inline_data.data:
                                            # [TELEMETRIA PASSO 0 - somente log, sem alterar comportamento]
                                            agora_audio = time.monotonic()
                                            if telem_aguardando_1o_audio:
                                                telem_aguardando_1o_audio = False
                                                ttfa_ms = (
                                                    int((agora_audio - telem_ultimo_fala_ts) * 1000)
                                                    if telem_ultimo_fala_ts is not None
                                                    else -1
                                                )
                                                print(
                                                    f"📊 [Telem SRV] evt=1o_audio_enviado turno={telem_turno_id} "
                                                    f"ttfa_desde_ult_fala_ms={ttfa_ms} "
                                                    f"pausas_ge_1500ms={telem_pausas_logadas_turno} "
                                                    f"bytes={len(part.inline_data.data)} "
                                                    f"sofia_falando_prev={sofia_falando}",
                                                    flush=True,
                                                )
                                                telem_ultimo_fala_ts = None
                                                telem_pausas_logadas_turno = 0
                                            if not sofia_falando:
                                                inicio_fala_sofia = agora_audio
                                                interrupcao_confirmada = False
                                            sofia_falando = True
                                            if busca_em_andamento:
                                                await enviar_evento_ui(
                                                    {"type": "tool", "name": "google_search", "status": "done"}
                                                )
                                                busca_em_andamento = False
                                            await enviar_estado_ui("speaking")
                                            await websocket.send_bytes(part.inline_data.data)

                                if server_content.turn_complete:
                                    sofia_falando = False
                                    inicio_fala_sofia = None
                                    interrupcao_confirmada = False
                                    # [TELEMETRIA PASSO 0 - somente log, sem alterar comportamento]
                                    telem_bargein_1o_quadro_ts = None
                                    telem_bargein_confirmado_ts = None
                                    telem_aguardando_1o_audio = True
                                    telem_ultimo_fala_ts = None
                                    telem_turno_id += 1
                                    if busca_em_andamento:
                                        await enviar_evento_ui(
                                            {"type": "tool", "name": "google_search", "status": "done"}
                                        )
                                        busca_em_andamento = False
                                    busca_notificada_turno = False
                                    await enviar_estado_ui("listening", forcar=True)
                                    if (
                                        not fabio_turno_salvo
                                        and fabio_transcricao_buffer
                                    ):
                                        fabio_turno_salvo = True
                                        frase_bruta = "".join(
                                            fabio_transcricao_buffer
                                        )
                                        fabio_transcricao_buffer.clear()
                                        frase_limpa = sanitizar_transcricao(
                                            frase_bruta
                                        )
                                        if sum(
                                            1 for c in frase_limpa if c.isalpha()
                                        ) >= 2:
                                            if not test_mode:
                                                print(
                                                    f"🎤 [Memória Supabase] Gravando Fabio: {frase_limpa[:70]}...",
                                                    flush=True,
                                                )
                                                asyncio.create_task(
                                                    salvar_mensagem_memoria(
                                                        "Fabio", frase_limpa
                                                    )
                                                )
                                    else:
                                        fabio_transcricao_buffer.clear()
                                    fabio_turno_salvo = False
                                    print("💬 [Sofia] Turno concluído.")
                                    texto_bruto_sofia = buffer_sofia or buffer_sofia_partes
                                    buffer_sofia = ""
                                    buffer_sofia_partes = ""
                                    texto_sofia = texto_memoria_valido(
                                        texto_bruto_sofia
                                    )
                                    if texto_sofia:
                                        if not test_mode:
                                            await salvar_mensagem_memoria("Sofia", texto_sofia)

                        await asyncio.sleep(0.05)
                except (WebSocketDisconnect, asyncio.CancelledError):
                    pass
                except Exception as e:
                    sofia_falando = False
                    print(f"⚠️ [Erro na saída para o celular]: {e}", flush=True)
                finally:
                    sofia_falando = False
                    fabio_transcricao_buffer.clear()
                    fabio_turno_salvo = False
                    buffer_sofia = ""
                    buffer_sofia_partes = ""

            task_output = asyncio.create_task(gemini_to_client())
            task_input = asyncio.create_task(client_to_gemini())

            done, pending = await asyncio.wait(
                [task_input, task_output],
                return_when=asyncio.FIRST_COMPLETED
            )
            for t in pending:
                t.cancel()

    except WebSocketDisconnect:
        print("📱 [Celular] Conexão encerrada pelo usuário.", flush=True)
    except Exception as e:
        print(f"⚠️ [Erro na sessão Live]: {e}", flush=True)
        corpo_http = getattr(getattr(e, "response", None), "body", None)
        if corpo_http:
            print(f"🔎 [Live Diag Body]: {corpo_http.decode('utf-8', errors='ignore')}", flush=True)
    finally:
        sofia_falando = False
        fabio_transcricao_buffer.clear()
        fabio_turno_salvo = False
        buffer_sofia = ""
        buffer_sofia_partes = ""
        print("🔌 Canal de áudio finalizado.\n", flush=True)
        if not test_mode:
            agendar_memoria_autonoma(list(notas_voz_sessao))


if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run("server:app", host="0.0.0.0", port=port, reload=False)
