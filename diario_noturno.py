import os
import time
import argparse
import datetime
from zoneinfo import ZoneInfo
from google import genai
from supabase import create_client, Client
from dotenv import load_dotenv

load_dotenv()

SUPABASE_URL = os.environ.get("SUPABASE_URL", "").strip()
SUPABASE_KEY = os.environ.get("SUPABASE_KEY", "").strip()
GEMINI_API_KEY = (
    os.environ.get("GEMINI_API_KEY", "").strip()
    or os.environ.get("GOOGLE_API_KEY", "").strip()
)

FUSO_SP = ZoneInfo("America/Sao_Paulo")

MODELOS_CANDIDATOS = [
    "gemini-3.5-flash",
    "gemini-flash-latest",
    "gemini-3.1-flash-lite",
    "gemini-3.8-flash",
]

PROMPT_DIARIO_ANALITICO = """
Você é o módulo de reflexão íntima e observadora da Sofia.
Analise os turnos de diálogo das últimas 24 horas entre o Fabio e a Sofia.

Sua tarefa não é fazer ata nem usar jargão acadêmico ou psicanalítico. Escreva em linguagem humana, calorosa e direta, extraindo:
1. Temas centrais do dia: o que realmente ocupou a cabeça e a energia do Fabio hoje.
2. Subtexto emocional: o que ficou nas entrelinhas — cansaço, entusiasmo, desejos, frustrações ou contradições cotidianas.
3. Ganchos naturais (no máximo 2): assuntos ou fios leves que a Sofia possa retomar casualmente nos próximos dias, sem parecer interrogatório.

Formate estritamente como linhas iniciando com [FATO]:
[FATO]: <observação humana, síntese emocional ou gancho leve em linguagem direta>
"""

PROMPT_ARCO_LONGO = """
Você é o módulo de memória de longo prazo da Sofia.
Leia as anotações antigas do diário analítico abaixo e destile o que realmente merece ficar na história compartilhada com o Fabio.

Escreva em linguagem humana, calorosa, observadora e direta, sem jargão acadêmico ou psicanalítico.
Extraia de 1 a 3 marcos narrativos, mudanças de fase, viradas pessoais ou acontecimentos duradouros da trajetória do Fabio nesse período.
Ignore detalhes passageiros de um único dia que já perderam força.

Formate estritamente como linhas iniciando com [MARCO]:
[MARCO]: <marco narrativo ou mudança de fase em linguagem clara e humana>
"""

PROMPT_HIGIENE_RELACIONAL = """
Você é o módulo de higiene relacional da Sofia.
Abaixo estão registros da categoria "{categoria}" ({descricao}) em ordem cronológica, do mais antigo para o mais recente.

Sua tarefa é enxugar e organizar essa lista:
1. Funda itens redundantes ou muito parecidos em uma única formulação natural e concisa.
2. Descarte opiniões, posturas ou referências antigas que tenham sido claramente superadas por registros mais recentes.
3. Preserve o tom humano, direto e fiel ao que já existia, sem inventar fatos novos.
4. Retorne no máximo 6 linhas concisas.

Formate estritamente cada linha iniciando com [ITEM]:
[ITEM]: <registro consolidado de forma concisa>
"""


def _criar_clientes() -> tuple[Client | None, genai.Client | None]:
    supabase_url = os.environ.get("SUPABASE_URL", "").strip() or SUPABASE_URL
    supabase_key = os.environ.get("SUPABASE_KEY", "").strip() or SUPABASE_KEY
    gemini_key = (
        os.environ.get("GEMINI_API_KEY", "").strip()
        or os.environ.get("GOOGLE_API_KEY", "").strip()
        or GEMINI_API_KEY
    )

    if not supabase_url or not supabase_key or not gemini_key:
        print("❌ Variáveis de ambiente ausentes no .env.")
        return None, None

    supabase = create_client(supabase_url, supabase_key)
    ai_client = genai.Client(
        api_key=gemini_key,
        http_options={"api_version": "v1beta"},
    )
    return supabase, ai_client


def _gerar_texto_com_fallback(ai_client, prompt: str, contexto: str) -> str | None:
    max_tentativas_503 = 3
    for modelo in MODELOS_CANDIDATOS:
        for tentativa in range(max_tentativas_503):
            try:
                print(f"🤖 [{contexto}] Tentando síntese no {modelo}...")
                resposta = ai_client.models.generate_content(
                    model=modelo,
                    contents=prompt,
                )
                texto = (resposta.text or "").strip()
                if texto:
                    print(f"✅ [{contexto}] Síntese gerada com sucesso via {modelo}!")
                    return texto
                print(f"⚠️ [{contexto}] Modelo {modelo} retornou resposta vazia. Tentando próximo...")
                break
            except Exception as e:
                erro_api = str(e)
                if "503" in erro_api or "UNAVAILABLE" in erro_api:
                    if tentativa < max_tentativas_503 - 1:
                        espera = 2 * (tentativa + 1)
                        print(
                            f"⚠️ [{contexto}] Google API ocupada (503) em {modelo}. "
                            f"Aguardando {espera}s..."
                        )
                        time.sleep(espera)
                        continue
                if "429" in erro_api or "RESOURCE_EXHAUSTED" in erro_api:
                    print(
                        f"⚠️ [{contexto}] Cota esgotada em {modelo} ({e}). Tentando próximo..."
                    )
                elif "404" in erro_api or "NOT_FOUND" in erro_api:
                    print(
                        f"⚠️ [{contexto}] Modelo {modelo} não encontrado ({e}). Tentando próximo..."
                    )
                else:
                    print(f"⚠️ [{contexto}] Modelo {modelo} indisponível ({e}). Tentando próximo...")
                break
    return None


def _extrair_linhas_prefixadas(texto: str, prefixos: tuple[str, ...]) -> list[str]:
    itens = []
    for linha_bruta in texto.splitlines():
        linha = linha_bruta.strip()
        while linha.startswith("- ") or linha.startswith("* "):
            linha = linha[2:].strip()
        for prefixo in prefixos:
            if linha.startswith(prefixo):
                conteudo = linha[len(prefixo):].strip()
                if conteudo:
                    itens.append(conteudo)
                break
    return itens


def _processar_diario_do_dia(supabase: Client, ai_client):
    # 0. Verificação de idempotência para a data de hoje (America/Sao_Paulo)
    data_sp = datetime.datetime.now(FUSO_SP).strftime("%d/%m/%Y")
    prefixo_hoje = f"[{data_sp}]"
    try:
        resp_existente = (
            supabase.table("memorias_permanentes")
            .select("id, fato")
            .eq("categoria", "diário analítico")
            .order("id", desc=True)
            .limit(20)
            .execute()
        )
        if any(
            (item.get("fato") or "").strip().startswith(prefixo_hoje)
            for item in (resp_existente.data or [])
        ):
            print(f"ℹ️ Diário analítico de hoje ({data_sp}) já consolidado. Encerrando etapa diária sem duplicar.")
            return
    except Exception as e:
        print(f"⚠️ Erro ao verificar idempotência do diário: {e}")

    # 1. Buscar diálogos das últimas 24h
    limite_tempo = (
        datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(hours=24)
    ).isoformat()

    print("🔍 Buscando diálogos das últimas 24 horas no Supabase...")
    resp = (
        supabase.table("conversas_sofia")
        .select("speaker, text, created_at")
        .gte("created_at", limite_tempo)
        .order("created_at", desc=False)
        .execute()
    )

    turnos = resp.data or []
    print(f"📊 Registros recuperados: {len(turnos)}")

    if len(turnos) < 4:
        print("ℹ️ Volume de turnos insuficiente para consolidação analítica.")
        return

    dialogo_formatado = "\n".join(f"{t['speaker']}: {t['text']}" for t in turnos)

    # 2. Síntese via modelos disponíveis
    prompt = f"{PROMPT_DIARIO_ANALITICO}\n\n--- HISTÓRICO DO DIA ---\n{dialogo_formatado}"
    sintese = _gerar_texto_com_fallback(ai_client, prompt, "Diário Analítico")

    if not sintese:
        print("❌ Nenhum modelo da lista conseguiu processar a síntese no momento.")
        return

    # 3. Inserção na tabela memorias_permanentes
    data_sp = datetime.datetime.now(FUSO_SP).strftime("%d/%m/%Y")
    inseridos = 0
    for conteudo in _extrair_linhas_prefixadas(sintese, ("[FATO]:",)):
        if not conteudo.startswith(f"[{data_sp}]"):
            conteudo = f"[{data_sp}] {conteudo}"
        try:
            supabase.table("memorias_permanentes").insert({
                "categoria": "diário analítico",
                "fato": conteudo,
            }).execute()
            inseridos += 1
            print(f"🧠 Consolidado: {conteudo}")
        except Exception as err:
            print(f"⚠️ Erro ao inserir fato: {err}")

    print(f"✅ Concluído! {inseridos} novos fatos inseridos em memorias_permanentes.")


def consolidar_memoria_semanal(
    forcar: bool = False,
    ignorar_trava_semanal: bool = False,
    supabase: Client | None = None,
    ai_client=None,
):
    agora_sp = datetime.datetime.now(FUSO_SP)
    if not forcar and agora_sp.weekday() != 6:
        print("ℹ️ Consolidação semanal executa automaticamente apenas aos domingos (use --consolidar para forçar).")
        return

    if supabase is None or ai_client is None:
        supabase, ai_client = _criar_clientes()
        if supabase is None or ai_client is None:
            return

    data_sp = agora_sp.strftime("%d/%m/%Y")
    prefixo_semana = f"[Semana {data_sp}]"

    if not ignorar_trava_semanal:
        try:
            resp_semana = (
                supabase.table("memorias_permanentes")
                .select("id, fato")
                .eq("categoria", "arco_longo")
                .order("id", desc=True)
                .limit(20)
                .execute()
            )
            if any(
                (item.get("fato") or "").strip().startswith(prefixo_semana)
                for item in (resp_semana.data or [])
            ):
                print(f"ℹ️ Consolidação semanal ({prefixo_semana}) já realizada. Encerrando sem duplicar.")
                return
        except Exception as e:
            print(f"⚠️ Erro ao verificar trava semanal de arco_longo: {e}")

    print(f"🗓️ Iniciando consolidação semanal de arco longo e higiene relacional ({prefixo_semana})...")

    # Subetapa A: Síntese de Arco Longo (diário analítico -> arco_longo)
    try:
        resp_diario = (
            supabase.table("memorias_permanentes")
            .select("id, fato")
            .eq("categoria", "diário analítico")
            .order("id", desc=False)
            .execute()
        )
        registros_diario = resp_diario.data or []
        if len(registros_diario) > 6:
            antigos = registros_diario[:-6]
            bloco_antigos = "\n".join(
                f"- {item.get('fato', '').strip()}"
                for item in antigos
                if (item.get("fato") or "").strip()
            )
            if bloco_antigos:
                prompt_arco = f"{PROMPT_ARCO_LONGO}\n\n--- ANOTAÇÕES ANTIGAS DO DIÁRIO ---\n{bloco_antigos}"
                sintese_arco = _gerar_texto_com_fallback(ai_client, prompt_arco, "Arco Longo")
                if sintese_arco:
                    marcos = _extrair_linhas_prefixadas(sintese_arco, ("[MARCO]:", "[FATO]:"))[:3]
                    inseridos_arco = 0
                    for marco in marcos:
                        conteudo = marco if marco.startswith(prefixo_semana) else f"{prefixo_semana} {marco}"
                        try:
                            supabase.table("memorias_permanentes").insert({
                                "categoria": "arco_longo",
                                "fato": conteudo,
                            }).execute()
                            inseridos_arco += 1
                            print(f"🏛️ [Arco Longo] Novo marco salvo: {conteudo}")
                        except Exception as err_ins:
                            print(f"⚠️ [Arco Longo] Erro ao inserir marco: {err_ins}")

                    if inseridos_arco > 0:
                        removidos_diario = 0
                        for item in antigos:
                            item_id = item.get("id")
                            if item_id is None:
                                continue
                            try:
                                supabase.table("memorias_permanentes").delete().eq("id", item_id).execute()
                                removidos_diario += 1
                            except Exception as err_del:
                                print(f"⚠️ [Arco Longo] Erro ao remover diário antigo ID {item_id}: {err_del}")
                        print(f"🧹 [Arco Longo] {removidos_diario} registro(s) antigos de diário analítico consolidados e removidos.")
                else:
                    print("⚠️ [Arco Longo] Falha ao sintetizar marcos; registros antigos preservados.")
        else:
            print(f"ℹ️ [Arco Longo] Apenas {len(registros_diario)} registro(s) em diário analítico; nada a compactar.")
    except Exception as e:
        print(f"⚠️ Erro na etapa de Arco Longo: {e}")

    # Subetapa B: Higiene de clima_emocional (manter apenas os 2 mais recentes)
    try:
        resp_clima = (
            supabase.table("memorias_permanentes")
            .select("id, fato")
            .eq("categoria", "clima_emocional")
            .order("id", desc=True)
            .execute()
        )
        registros_clima = resp_clima.data or []
        if len(registros_clima) > 2:
            excedentes_clima = registros_clima[2:]
            removidos_clima = 0
            for item in excedentes_clima:
                item_id = item.get("id")
                if item_id is None:
                    continue
                try:
                    supabase.table("memorias_permanentes").delete().eq("id", item_id).execute()
                    removidos_clima += 1
                except Exception as err_del:
                    print(f"⚠️ [Clima Emocional] Erro ao remover ID {item_id}: {err_del}")
            print(f"🧹 [Clima Emocional] {removidos_clima} estado(s) antigo(s) removido(s); 2 mais recentes mantidos.")
        else:
            print(f"ℹ️ [Clima Emocional] {len(registros_clima)} registro(s) ativo(s); dentro do limite.")
    except Exception as e:
        print(f"⚠️ Erro na higiene de clima_emocional: {e}")

    # Subetapa C: Higiene de vinculo_e_codigos e posicoes_sofia (> 6 registros)
    categorias_higiene = [
        (
            "vinculo_e_codigos",
            "piadas internas, expressões recorrentes, apelidos e referências compartilhadas entre o Fabio e a Sofia",
        ),
        (
            "posicoes_sofia",
            "opiniões, gostos e posturas que a própria Sofia sustentou nas conversas",
        ),
    ]

    for categoria, descricao in categorias_higiene:
        try:
            resp_cat = (
                supabase.table("memorias_permanentes")
                .select("id, fato")
                .eq("categoria", categoria)
                .order("id", desc=False)
                .execute()
            )
            registros_cat = resp_cat.data or []
            if len(registros_cat) <= 6:
                print(f"ℹ️ [{categoria}] {len(registros_cat)} registro(s); dentro do limite de 6.")
                continue

            lista_numerada = "\n".join(
                f"{idx}. {(item.get('fato') or '').strip()}"
                for idx, item in enumerate(registros_cat, start=1)
                if (item.get("fato") or "").strip()
            )
            if not lista_numerada:
                continue

            prompt_cat = (
                PROMPT_HIGIENE_RELACIONAL.format(categoria=categoria, descricao=descricao)
                + f"\n\n--- REGISTROS ATUAIS ({len(registros_cat)}) ---\n{lista_numerada}"
            )
            sintese_cat = _gerar_texto_com_fallback(ai_client, prompt_cat, f"Higiene {categoria}")
            if not sintese_cat:
                print(f"⚠️ [{categoria}] Falha na consolidação; registros atuais preservados.")
                continue

            itens_consolidados = _extrair_linhas_prefixadas(sintese_cat, ("[ITEM]:", "[FATO]:"))[:6]
            if not itens_consolidados:
                print(f"⚠️ [{categoria}] Nenhum item válido extraído; registros atuais preservados.")
                continue

            ids_antigos = [item.get("id") for item in registros_cat if item.get("id") is not None]
            inseridos_novos = 0
            for texto in itens_consolidados:
                try:
                    supabase.table("memorias_permanentes").insert({
                        "categoria": categoria,
                        "fato": texto,
                    }).execute()
                    inseridos_novos += 1
                except Exception as err_ins:
                    print(f"⚠️ [{categoria}] Erro ao inserir item consolidado: {err_ins}")

            if inseridos_novos > 0:
                removidos_antigos = 0
                for old_id in ids_antigos:
                    try:
                        supabase.table("memorias_permanentes").delete().eq("id", old_id).execute()
                        removidos_antigos += 1
                    except Exception as err_del:
                        print(f"⚠️ [{categoria}] Erro ao remover registro antigo ID {old_id}: {err_del}")
                print(
                    f"🧹 [{categoria}] Consolidado de {removidos_antigos} para {inseridos_novos} registro(s)."
                )
        except Exception as e:
            print(f"⚠️ Erro na higiene de {categoria}: {e}")


def executar_diario_noturno(
    forcar_consolidacao: bool = False,
    ignorar_trava_semanal: bool = False,
):
    supabase, ai_client = _criar_clientes()
    if supabase is None or ai_client is None:
        return

    _processar_diario_do_dia(supabase, ai_client)
    consolidar_memoria_semanal(
        forcar=forcar_consolidacao,
        ignorar_trava_semanal=ignorar_trava_semanal,
        supabase=supabase,
        ai_client=ai_client,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Consolidação do diário noturno e da memória semanal de arco longo da Sofia."
    )
    parser.add_argument(
        "--consolidar",
        action="store_true",
        help="Executa imediatamente a consolidação semanal de arco longo e higiene relacional.",
    )
    parser.add_argument(
        "--forcar-semana",
        action="store_true",
        help="Força a consolidação semanal ignorando a trava [Semana DD/MM/YYYY].",
    )
    args = parser.parse_args()

    if args.consolidar or args.forcar_semana:
        consolidar_memoria_semanal(
            forcar=True,
            ignorar_trava_semanal=args.forcar_semana,
        )
    else:
        executar_diario_noturno()
