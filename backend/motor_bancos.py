import time
import logging
import asyncio
import httpx
import base64
import threading
import os
from dotenv import load_dotenv
from database import buscar_venda_db, atualizar_status_db, travar_venda_para_estorno
from fastapi.concurrency import run_in_threadpool
from decimal import Decimal, ROUND_HALF_EVEN

# ==============================================================================
# CONFIGURAÇÕES E CREDENCIAIS
# ==============================================================================
load_dotenv()

MODO_PRODUCAO = os.getenv("MODO_PRODUCAO", "False").lower() in ("true", "1", "t")
URL_WEBHOOK_SERVIDOR = "https://api.lienstech.com.br"

if MODO_PRODUCAO:
    EFI_CHAVE_PIX = os.getenv("EFI_CHAVE_PIX_PROD", "")
    EFI_URL_BASE = "https://pix.api.efipay.com.br"
else:
    EFI_CHAVE_PIX = os.getenv("EFI_CHAVE_PIX_HOMOLOG", "")
    EFI_URL_BASE = "https://pix-h.api.efipay.com.br"

EFI_CLIENT_ID = ""
EFI_CLIENT_SECRET = ""
EFI_CERTIFICADO_PEM = ""


TOKEN_PAGSEGURO = os.getenv("TOKEN_PAGSEGURO", "")
CELCASH_CLIENT_ID = os.getenv("CELCASH_CLIENT_ID", "")
CELCASH_CLIENT_SECRET = os.getenv("CELCASH_CLIENT_SECRET", "")
WEBHOOK_SECRET = os.getenv('WEBHOOK_SECRET')

URL_PAGSEGURO = "https://api.pagseguro.com" if MODO_PRODUCAO else "https://sandbox.api.pagseguro.com"
CELCASH_URL_BASE = "https://api-celcash.celcoin.com.br/v2" if MODO_PRODUCAO else "https://api.sandbox.cel.cash/v2"
CELCASH_MASTER_ID = int(CELCASH_CLIENT_ID) if str(CELCASH_CLIENT_ID).isdigit() else 0

# ==============================================================================
# GERENCIAMENTO DE TOKENS (Cache em memória, async-safe)
# ==============================================================================
_CELCASH_TOKEN_ATUAL = None
_CELCASH_TOKEN_EXPIRA_EM = 0
_celcash_lock = asyncio.Lock()

_EFI_TOKEN_ATUAL = None
_EFI_TOKEN_EXPIRA_EM = 0
_efi_lock = asyncio.Lock()

# Loop do servidor — injetado pelo lifespan de servidor_backend.py.
# Permite que threads síncronas (reconciliacao, watchdog) despachem
# corrotinas de estorno sem criar um segundo event loop.
_SERVER_LOOP: asyncio.AbstractEventLoop | None = None


async def obter_token_celcash() -> str | None:
    global _CELCASH_TOKEN_ATUAL, _CELCASH_TOKEN_EXPIRA_EM

    agora = time.time()
    if _CELCASH_TOKEN_ATUAL and _CELCASH_TOKEN_EXPIRA_EM > (agora + 60):
        return _CELCASH_TOKEN_ATUAL

    async with _celcash_lock:
        agora = time.time()
        if _CELCASH_TOKEN_ATUAL and _CELCASH_TOKEN_EXPIRA_EM > (agora + 60):
            return _CELCASH_TOKEN_ATUAL

        credenciais = f"{CELCASH_CLIENT_ID}:{CELCASH_CLIENT_SECRET}"
        credenciais_b64 = base64.b64encode(credenciais.encode('utf-8')).decode('utf-8')
        headers = {
            "Authorization": f"Basic {credenciais_b64}",
            "Content-Type": "application/json"
        }
        payload = {"grant_type": "authorization_code", "scope": "charges.write customers.read"}
        try:
            async with httpx.AsyncClient(timeout=10) as client:
                res = await client.post(f"{CELCASH_URL_BASE}/token", headers=headers, json=payload)
            if res.status_code == 200:
                _CELCASH_TOKEN_ATUAL = res.json().get("access_token")
                _CELCASH_TOKEN_EXPIRA_EM = agora + 600
                return _CELCASH_TOKEN_ATUAL
        except Exception as e:
            logging.error(f"Erro ao gerar Token Celcash: {e}")
        return None


_EFI_TOKENS_CACHE = {} # dict mapping client_id -> (token_str, expires_at)
_efi_tokens_lock = asyncio.Lock()

async def obter_token_efi(client_id: str = "", client_secret: str = "", certificado: str = "") -> str | None:
    global _EFI_TOKENS_CACHE
    if not client_id or not client_secret or not certificado:
        logging.error("[EFI] Falha crítica: Credenciais ausentes na chamada do token.")
        return None

    agora = time.time()
    cached = _EFI_TOKENS_CACHE.get(client_id)
    if cached and cached[1] > (agora + 60):
        return cached[0]

    async with _efi_tokens_lock:
        cached = _EFI_TOKENS_CACHE.get(client_id)
        if cached and cached[1] > (agora + 60):
            return cached[0]

        url = f"{EFI_URL_BASE}/oauth/token"
        credenciais = f"{client_id}:{client_secret}"
        credenciais_b64 = base64.b64encode(credenciais.encode('utf-8')).decode('utf-8')
        headers = {
            "Authorization": f"Basic {credenciais_b64}",
            "Content-Type": "application/json"
        }
        payload = {"grant_type": "client_credentials"}
        try:
            async with httpx.AsyncClient(cert=certificado, timeout=15) as client:
                res = await client.post(url, headers=headers, json=payload)
            if res.status_code == 200:
                token = res.json().get("access_token")
                _EFI_TOKENS_CACHE[client_id] = (token, agora + 3500)
                return token
            else:
                logging.error(f"[EFI] Erro de autenticacao: {res.text}")
                return None
        except Exception as e:
            logging.error(f"[EFI] Falha na rede ao obter token: {e}")
            return None



# ==============================================================================
# MOTOR DE PAGAMENTOS E TRANSAÇÕES
# ==============================================================================
class MotorDePagamentos:

    @staticmethod
    async def gerar_pix(valor_reais, txid, config_banco, lucro_saas_reais):
        provedor = config_banco.get("provedor", "PAGSEGURO")
        efi_split_config_id = config_banco.get("efi_split_config_id")

        if provedor in ("PAGSEGURO", "ASAAS", "CELCOIN"):
            return None, f"Provedor '{provedor}' não suportado nesta versão.", None
        elif provedor == "EFI":
            return await MotorDePagamentos._efi(valor_reais, txid, efi_split_config_id, config_banco)
        return None, "Provedor não suportado", None

    @staticmethod
    async def _efi(valor_reais, txid, split_config_id=None, config_banco=None):
        if not split_config_id:
            return None, "Terminal sem configuracao de Split", None

        if config_banco is None:
            config_banco = {}

        client_id = config_banco.get("client_id")
        client_secret = config_banco.get("client_secret")
        certificado = config_banco.get("certificado")

        if not client_id or not client_secret or not certificado:
            from database import obter_credenciais_efi_por_txid
            try:
                client_id, client_secret, certificado, _ = await run_in_threadpool(obter_credenciais_efi_por_txid, txid)
            except Exception as e:
                logging.error(f"[EFI] Erro ao obter credenciais no _efi para txid {txid}: {e}")
                return None, f"Erro ao obter credenciais: {e}", None

        token_bearer = await obter_token_efi(client_id, client_secret, certificado)
        if not token_bearer:
            return None, "Falha ao gerar Token da Efi", None

        url_cob = f"{EFI_URL_BASE}/v2/cob/{txid}"
        headers = {
            "Authorization": f"Bearer {token_bearer}",
            "Content-Type": "application/json"
        }
        valor_str = f"{valor_reais:.2f}"
        payload_cob = {
            "calendario": {"expiracao": 180},
            "valor": {"original": valor_str},
            "chave": config_banco.get("chave", ""),
            "solicitacaoPagador": "Pagamento no PDV"
        }

        try:
            async with httpx.AsyncClient(cert=certificado, timeout=15) as client:
                res = await client.put(url_cob, headers=headers, json=payload_cob)

                if res.status_code in [200, 201]:
                    dados = res.json()
                    qr_code = dados.get("pixCopiaECola")

                    if not qr_code:
                        return None, "Efí nao retornou o pixCopiaECola", None

                    url_vinculo = f"{EFI_URL_BASE}/v2/gn/split/cob/{txid}/vinculo/{split_config_id}"
                    vinculo_sucesso = False
                    erro_vinculo = ""
                    max_tentativas_split = 20

                    for _ in range(max_tentativas_split):
                        res_vinculo = await client.put(url_vinculo, headers=headers, timeout=15)

                        if res_vinculo.status_code in [200, 201, 204]:
                            vinculo_sucesso = True
                            break

                        erro_vinculo = res_vinculo.text

                        # Fail-fast: erro estrutural → para imediatamente
                        if "não está ATIVA" not in erro_vinculo and "cob.status" not in erro_vinculo:
                            break

                        await asyncio.sleep(0.1)  # Não bloqueia o event loop

                    if vinculo_sucesso:
                        return qr_code, None, txid
                    else:
                        await MotorDePagamentos.cancelar_cobranca(txid, "EFI")
                        return None, f"Falha ao vincular Split apos retrys: {erro_vinculo}", None
                else:
                    return None, f"Erro Efí: {res.text}", None

        except httpx.RequestError as e:
            logging.error(f"[EFI] Falha de rede ao gerar PIX para TXID {txid}: {e}")
            return None, f"Falha de rede (Efi): {e}", None
        except Exception as e:
            logging.error(f"[EFI] Erro inesperado ao gerar PIX para TXID {txid}: {e}")
            return None, f"Erro inesperado (Efi): {e}", None

    @staticmethod
    async def consultar_saldo_efi(client_id, client_secret, certificado):
        token_bearer = await obter_token_efi(client_id, client_secret, certificado)
        if not token_bearer:
            return 0.0, "Falha de Autenticação Efi"

        url = f"{EFI_URL_BASE}/v2/gn/saldo"
        headers = {"Authorization": f"Bearer {token_bearer}"}
        try:
            async with httpx.AsyncClient(cert=certificado, timeout=15) as client:
                res = await client.get(url, headers=headers)
            if res.status_code == 200:
                return float(res.json().get("saldo", "0.00")), None
            else:
                return 0.0, f"Erro Efí Saldo: {res.text}"
        except Exception as e:
            return 0.0, str(e)

    @staticmethod
    async def disparar_sweep_efi(chave_pagador, chave_destino, valor_reais, id_envio, client_id, client_secret, certificado):
        token_bearer = await obter_token_efi(client_id, client_secret, certificado)
        if not token_bearer:
            return False, "Erro de token de varredura."

        url = f"{EFI_URL_BASE}/v2/gn/pix/{id_envio}/mesma-titularidade"
        headers = {
            "Authorization": f"Bearer {token_bearer}",
            "Content-Type": "application/json"
        }
        payload = {
            "valor": f"{valor_reais:.2f}",
            "pagador": {"chave": chave_pagador, "infoPagador": "Limpa Noturna do Gateway SAAS"},
            "favorecido": {"chave": chave_destino}
        }
        try:
            async with httpx.AsyncClient(cert=certificado, timeout=15) as client:
                res = await client.put(url, headers=headers, json=payload)
            if res.status_code in [200, 201]:
                return True, "Sweep Concluido"
            else:
                return False, f"Efí Rejeitou o Saque: {res.text}"
        except Exception as e:
            return False, str(e)

    @staticmethod
    async def cancelar_cobranca(txid, provedor):
        if provedor in ("PAGSEGURO", "CELCOIN"):
            return False

        elif provedor == "EFI":
            from database import obter_credenciais_efi_por_txid
            try:
                client_id, client_secret, certificado, _ = await run_in_threadpool(obter_credenciais_efi_por_txid, txid)
            except Exception as e:
                logging.error(f"[EFI] Erro ao obter credenciais para cancelar cobranca {txid}: {e}")
                return False

            token_bearer = await obter_token_efi(client_id, client_secret, certificado)
            if not token_bearer:
                return False

            url = f"{EFI_URL_BASE}/v2/cob/{txid}"
            headers = {"Authorization": f"Bearer {token_bearer}", "Content-Type": "application/json"}
            payload = {"status": "REMOVIDA_PELO_USUARIO_RECEBEDOR"}
            try:
                async with httpx.AsyncClient(cert=certificado, timeout=15) as client:
                    res = await client.patch(url, headers=headers, json=payload)
                if res.status_code == 200:
                    logging.info(f"[EFI] Cobranca {txid} cancelada com sucesso.")
                    return True
                return False
            except Exception as e:
                logging.error(f"[EFI] Erro ao cancelar cobranca {txid}: {e}")
                return False

        return False

    @staticmethod
    async def estornar_pix_efi(e2eId, valor_reais, id_devolucao):
        txid = id_devolucao.replace("dev", "")
        from database import obter_credenciais_efi_por_txid
        try:
            client_id, client_secret, certificado, _ = await run_in_threadpool(obter_credenciais_efi_por_txid, txid)
        except Exception as e:
            logging.error(f"[EFI] Erro ao obter credenciais para estornar pix com id_devolucao {id_devolucao}: {e}")
            return False

        token_bearer = await obter_token_efi(client_id, client_secret, certificado)
        if not token_bearer:
            return False

        url = f"{EFI_URL_BASE}/v2/gn/split/pix/{e2eId}/devolucao/{id_devolucao}"
        headers = {"Authorization": f"Bearer {token_bearer}", "Content-Type": "application/json"}
        payload = {"valor": f"{valor_reais:.2f}"}
        try:
            async with httpx.AsyncClient(cert=certificado, timeout=15) as client:
                res = await client.put(url, headers=headers, json=payload)
            if res.status_code == 201:
                logging.info(f"[EFI] Devolucao solicitada com sucesso para o Pix {e2eId}.")
                return True
            else:
                logging.error(f"[EFI] Falha ao estornar PIX {e2eId}. Erro Efí: {res.text}")
                return False
        except Exception as e:
            logging.error(f"[EFI] Erro ao estornar pix {e2eId}: {e}")
            return False



# ==============================================================================
# FUNÇÕES DE RECONCILIAÇÃO E ESTORNO
# ==============================================================================
def consultar_status_real_pagseguro(order_id):
    """Mantida síncrona: chamada apenas de validar_e_aprovar_pagamento."""
    url = f"{URL_PAGSEGURO}/orders/{order_id}"
    headers = {"Authorization": f"Bearer {TOKEN_PAGSEGURO}"}
    try:
        with httpx.Client(timeout=5) as client:
            resposta = client.get(url, headers=headers)
        if resposta.status_code == 200:
            pedido = resposta.json()
            status = pedido.get("status", "DESCONHECIDO")
            valor_pago_centavos = 0
            if "charges" in pedido and len(pedido["charges"]) > 0:
                cobranca = pedido["charges"][0]
                status = cobranca.get("status", status)
                valor_pago_centavos = cobranca.get("amount", {}).get("value", 0)
            return status.upper(), valor_pago_centavos
        return "NAO_ENCONTRADO", 0
    except Exception:
        return "ERRO_DE_REDE", 0


async def rotina_em_background(txid, motivo):
    """Corrotina de estorno. Disparada via asyncio.create_task() — nunca via threading.Thread."""
    logging.info(f"--> [ESTORNO SOLICITADO] TXID: {txid} | Motivo: {motivo}")

    try:
        venda = await run_in_threadpool(buscar_venda_db, txid)
    except Exception as e:
        logging.error(f"[ESTORNO ERROR] Falha ao buscar venda para TXID {txid}: {e}")
        return

    if not venda:
        return

    try:
        conseguiu_trava = await run_in_threadpool(travar_venda_para_estorno, txid)
    except Exception as e:
        logging.error(f"[ESTORNO ERROR] Falha ao travar venda para estorno TXID {txid}: {e}")
        return

    if not conseguiu_trava:
        logging.warning(f"[ESTORNO ABORTADO] O estorno para TXID {txid} ja esta em andamento ou a venda ja foi estornada.")
        return

    provedor = venda.get("provedor")
    order_id = venda["order_id"]

    delay = int(os.getenv("ESTORNO_DELAY_SEGUNDOS", "15"))
    logging.info(f"[{txid}] Aguardando {delay}s para liquidacao do PIX ({provedor})...")
    await asyncio.sleep(delay)  # Não bloqueia o event loop

    if provedor == "PAGSEGURO":
        url_pedido = f"{URL_PAGSEGURO}/orders/{order_id}"
        headers = {"Authorization": f"Bearer {TOKEN_PAGSEGURO}", "Content-Type": "application/json"}
        try:
            async with httpx.AsyncClient(timeout=10) as client:
                res_pedido = await client.get(url_pedido, headers=headers)
            if res_pedido.status_code == 200:
                pedido = res_pedido.json()
                if "charges" in pedido and len(pedido["charges"]) > 0:
                    cobranca = pedido["charges"][0]
                    charge_id = cobranca["id"]
                    valor_pago_centavos = cobranca.get("amount", {}).get("value", 0)
                    status_cobranca = cobranca.get("status")

                    if status_cobranca in ["CANCELED", "REFUNDED"]:
                        logging.info(f"O TXID {txid} ja estava estornado no banco.")
                        try:
                            await run_in_threadpool(atualizar_status_db, txid, "estornada")
                        except Exception as e:
                            logging.error(f"[ESTORNO ERROR] Falha ao atualizar status estornada para TXID {txid}: {e}")
                        return

                    if valor_pago_centavos == 0 or status_cobranca not in ["PAID", "PAID_SETTLED"]:
                        logging.warning(f"A cobranca {charge_id} esta com status '{status_cobranca}'. Estorno abortado.")
                        return

                    url_cancel = f"{URL_PAGSEGURO}/charges/{charge_id}/cancel"
                    payload = {"amount": {"value": valor_pago_centavos}}
                    async with httpx.AsyncClient(timeout=15) as client:
                        res_cancel = await client.post(url_cancel, headers=headers, json=payload)

                    if res_cancel.status_code in [200, 201]:
                        logging.warning(f"[ESTORNO CONCLUIDO] Transacao {txid} devolvida. Motivo: {motivo}")
                        try:
                            await run_in_threadpool(atualizar_status_db, txid, "estornada")
                        except Exception as e:
                            logging.error(f"[ESTORNO ERROR] Falha ao atualizar status estornada pós cancelamento para TXID {txid}: {e}")
                    else:
                        logging.error(f"[ERRO API] Falha ao estornar TXID {txid}: {res_cancel.text}")
                        try:
                            await run_in_threadpool(atualizar_status_db, txid, "falha_estorno")
                        except Exception as e:
                            logging.error(f"[ESTORNO ERROR] Falha ao atualizar status falha_estorno pós erro API para TXID {txid}: {e}")
                else:
                    logging.error(f"Estorno falhou: Nenhuma cobranca encontrada no pedido {order_id}.")
                    try:
                        await run_in_threadpool(atualizar_status_db, txid, "falha_estorno")
                    except Exception as e:
                        logging.error(f"[ESTORNO ERROR] Falha ao atualizar status falha_estorno pós sem cobranca para TXID {txid}: {e}")
            else:
                logging.error(f"Estorno falhou: Nao foi possivel consultar o pedido {order_id}.")
                try:
                    await run_in_threadpool(atualizar_status_db, txid, "falha_estorno")
                except Exception as e:
                    logging.error(f"[ESTORNO ERROR] Falha ao atualizar status falha_estorno pós erro de consulta para TXID {txid}: {e}")
        except Exception as e:
            logging.error(f"Erro de rede ao tentar estornar o TXID {txid}: {e}")
            try:
                await run_in_threadpool(atualizar_status_db, txid, "falha_estorno")
            except Exception as ex:
                logging.error(f"[ESTORNO ERROR] Falha secundária ao atualizar status falha_estorno para TXID {txid}: {ex}")

    elif provedor == "EFI":
        from database import obter_credenciais_efi_por_txid
        try:
            client_id, client_secret, certificado, _ = await run_in_threadpool(obter_credenciais_efi_por_txid, txid)
        except Exception as e:
            logging.error(f"[ESTORNO ERROR] Falha ao obter credenciais EFI para TXID {txid}: {e}")
            try:
                await run_in_threadpool(atualizar_status_db, txid, "falha_estorno")
            except Exception as ex:
                logging.error(f"[ESTORNO ERROR] Falha secundária ao atualizar status para TXID {txid}: {ex}")
            return
        
        token = await obter_token_efi(client_id, client_secret, certificado)
        if not token:
            try:
                await run_in_threadpool(atualizar_status_db, txid, "falha_estorno")
            except Exception as e:
                logging.error(f"[ESTORNO ERROR] Falha ao atualizar status falha_estorno sem token para TXID {txid}: {e}")
            return
        try:
            async with httpx.AsyncClient(cert=certificado, timeout=15) as client:
                res_cob = await client.get(
                    f"{EFI_URL_BASE}/v2/cob/{txid}",
                    headers={"Authorization": f"Bearer {token}"}
                )
            if res_cob.status_code == 200:
                dados_cob = res_cob.json()
                if dados_cob.get("status") == "CONCLUIDA" and "pix" in dados_cob:
                    pix_recebido = dados_cob["pix"][0]
                    e2eId = pix_recebido.get("endToEndId")
                    
                    # [REFATORAÇÃO] Captura exata em Decimal
                    valor_original = Decimal(str(pix_recebido.get("valor", "0.00")))

                    # --- NOVA CHECAGEM DE DEFESA BLINDADA COM DECIMAL ---
                    devolucoes = pix_recebido.get("devolucoes", [])
                    valor_ja_devolvido = sum(
                        (Decimal(str(d.get("valor", "0.00"))) 
                        for d in devolucoes 
                        if d.get("status") in ["EM_PROCESSAMENTO", "DEVOLVIDO"]),
                        Decimal('0.00')
                    )
                    
                    if valor_ja_devolvido >= valor_original:
                        logging.info(f"[{txid}] O PIX já consta como devolvido na Efí. Prevenindo duplo estorno.")
                        atualizar_status_db(txid, "estornada")
                        return # Sai da função sem tentar chamar a API de devolução de novo
                    # -------------------------------
                    
                    # Como a requisição HTTPX exige float ou formatação string, passamos formatado
                    sucesso = await MotorDePagamentos.estornar_pix_efi(e2eId, float(valor_original), f"dev{txid}")
                    try:
                        await run_in_threadpool(atualizar_status_db, txid, "estornada" if sucesso else "falha_estorno")
                    except Exception as e:
                        logging.error(f"[ESTORNO ERROR] Falha ao atualizar status final para TXID {txid}: {e}")
                else:
                    logging.info(f"[{txid}] Cobrança Efí não consta como paga. Nada a estornar.")
                    try:
                        await run_in_threadpool(atualizar_status_db, txid, "estornada")
                    except Exception as e:
                        logging.error(f"[ESTORNO ERROR] Falha ao atualizar status estornada final para TXID {txid}: {e}")
            else:
                try:
                    await run_in_threadpool(atualizar_status_db, txid, "falha_estorno")
                except Exception as e:
                    logging.error(f"[ESTORNO ERROR] Falha ao atualizar status falha_estorno pós status Efí não-200 para TXID {txid}: {e}")
        except Exception as e:
            logging.error(f"[EFI] Erro no estorno background de {txid}: {e}")
            try:
                await run_in_threadpool(atualizar_status_db, txid, "falha_estorno")
            except Exception as ex:
                logging.error(f"[ESTORNO ERROR] Falha secundária ao atualizar status falha_estorno para TXID {txid}: {ex}")


def realizar_estorno(txid, motivo):
    """Despacha rotina_em_background de forma segura in qualquer contexto.

    - Dentro do event loop (ex: rota FastAPI): usa loop.create_task()
    - Fora do event loop (ex: thread reconciliacao_ativa): usa
      asyncio.run_coroutine_threadsafe() com o _SERVER_LOOP injetado no lifespan.
    """
    try:
        loop = asyncio.get_running_loop()
        # Contexto async — já dentro do event loop do uvicorn
        loop.create_task(rotina_em_background(txid, motivo))
    except RuntimeError:
        # Contexto de thread OS (reconciliacao_ativa, etc.) — sem loop rodando aqui
        if _SERVER_LOOP and _SERVER_LOOP.is_running():
            asyncio.run_coroutine_threadsafe(rotina_em_background(txid, motivo), _SERVER_LOOP)
            logging.info(f"[{txid}] Estorno agendado via run_coroutine_threadsafe (thread).")
        else:
            logging.critical(
                f"[{txid}] realizar_estorno: _SERVER_LOOP nao disponivel. "
                f"Estorno NAO agendado! Verifique a inicializacao do lifespan."
            )


async def consultar_status_real_efi_async(txid: str) -> tuple[str, int]:
    """
    Consulta o status real da cobrança na API da Efí de forma assíncrona,
    sem confiar cega ou exclusivamente no payload do webhook recebido.
    """
    from database import obter_credenciais_efi_por_txid
    try:
        client_id, client_secret, certificado, _ = await run_in_threadpool(obter_credenciais_efi_por_txid, txid)
    except Exception as e:
        logging.error(f"[EFI ASYNC] Erro ao obter credenciais para txid {txid}: {e}")
        return "WAITING", 0

    token = await obter_token_efi(client_id, client_secret, certificado)

    if not token:
        logging.error(f"[EFI ASYNC] Token nulo para txid {txid}")
        return "WAITING", 0

    url = f"{EFI_URL_BASE}/v2/cob/{txid}"
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }
    try:
        async with httpx.AsyncClient(cert=certificado, timeout=15) as client:
            res = await client.get(url, headers=headers)
        if res.status_code == 200:
            dados = res.json()
            status = dados.get("status", "")
            if status == "CONCLUIDA" and "pix" in dados and len(dados["pix"]) > 0:
                pix_pago = dados["pix"][0]
                # [REFATORAÇÃO] Conversão direta de String do JSON para Decimal, aniquilando erro de float
                valor_str = str(pix_pago.get("valor", "0.00"))
                valor_centavos = int((Decimal(valor_str) * Decimal('100')).quantize(Decimal('1'), rounding=ROUND_HALF_EVEN))
                return "PAID", valor_centavos
            return "WAITING", 0
        else:
            logging.error(f"[EFI ASYNC] Resposta {res.status_code} ao consultar status: {res.text}")
            return "WAITING", 0
    except Exception as e:
        logging.error(f"[EFI ASYNC] Falha na requisicao httpx: {e}")
        return "ERRO_DE_REDE", 0


