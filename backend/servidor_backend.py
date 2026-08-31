import json
import time
import logging
import threading
import asyncio
import re
import secrets
import os
import hmac
import hashlib
from typing import Optional

from fastapi import FastAPI, Request, Depends, HTTPException, status
from fastapi.responses import JSONResponse, FileResponse
from fastapi.concurrency import run_in_threadpool
from fastapi.exceptions import RequestValidationError
from pydantic import BaseModel, Field
from contextlib import asynccontextmanager
import uvicorn
from decimal import Decimal, ROUND_HALF_EVEN

from dotenv import load_dotenv
load_dotenv()

# ==============================================================================
# IMPORTANDO NOSSOS MÓDULOS
# ==============================================================================
from database import (
    obter_conexao, 
    inicializar_banco, 
    salvar_venda_db, 
    atualizar_status_db, 
    buscar_venda_db, 
    buscar_eventos_sync,
    travar_venda_para_processamento,
    validar_e_consumir_pin,
    gerar_pin_ativacao,
    buscar_hwid_terminal,
    atualizar_heartbeat_db,
    buscar_vendas_mortas,
    registrar_nonce_db
)

from motor_bancos import (
    MotorDePagamentos,
    consultar_status_real_pagseguro,
    consultar_status_real_efi_async,
    realizar_estorno
)

# Event Loop global — preenchido no lifespan, usado pelo watchdog (thread) para
# despachar corrotinas de forma segura.
_LOOP: asyncio.AbstractEventLoop | None = None

# ==============================================================================
# CONFIGURAÇÕES DO SERVIDOR
# ==============================================================================
PORTA_GATEWAY = 8000

logging.basicConfig(level=logging.INFO, format='%(asctime)s | GATEWAY | %(message)s')

# ==============================================================================
# REGRAS DE NEGÓCIO E RECONCILIAÇÃO
# ==============================================================================
async def validar_e_aprovar_pagamento(txid, venda, origem_log, dados_webhook=None):
    if not await run_in_threadpool(travar_venda_para_processamento, txid):
        return

    try:
        provedor = venda.get("provedor")
        if not provedor:
            logging.error(f"[{txid}] Provedor nao definido para a transacao. Revertendo para 'pendente'.")
            await run_in_threadpool(atualizar_status_db, txid, "pendente")
            return

        status_banco = "DESCONHECIDO"
        valor_pago_centavos = 0
    
        if provedor == "PAGSEGURO":
            status_banco, valor_pago_centavos = await run_in_threadpool(consultar_status_real_pagseguro, venda["order_id"])
            
        elif provedor == "CELCOIN":
            if dados_webhook:
                bloco_transacao = dados_webhook.get("Transaction", dados_webhook)
                status_transacao = bloco_transacao.get("status", "")
                if status_transacao in ["captured", "paid", "authorized"]:
                    status_banco = "PAID"
                    valor_pago_centavos = int(bloco_transacao.get("value", 0))
                else:
                    status_banco = "WAITING"
            else:
                status_banco = "WAITING"
    
        elif provedor == "EFI":
            status_banco, valor_pago_centavos = await consultar_status_real_efi_async(txid)
    
        if status_banco in ["WAITING", "IN_ANALYSIS", "AUTHORIZED", "ERRO_DE_REDE", "NAO_ENCONTRADO"]:
            if origem_log == "WEBHOOK RAPIDO":
                logging.info(f"Status '{status_banco}'. Aguardando...")
            await run_in_threadpool(atualizar_status_db, txid, "pendente")
            return
            
        elif status_banco == "PAID":
            # [REFATORAÇÃO] Conversão matemática segura, sem herdar lixo de memória do float
            valor_esperado_dec = Decimal(str(venda["valor_esperado"]))
            valor_esperado_centavos = int((valor_esperado_dec * Decimal('100')).quantize(Decimal('1'), rounding=ROUND_HALF_EVEN))
            
            if valor_pago_centavos < valor_esperado_centavos:
                logging.critical(f"[TENTATIVA DE FRAUDE] O TXID {txid} foi pago, mas com valor DIVERGENTE!")
                realizar_estorno(txid, "Fraude: Valor pago menor que o valor cobrado.")
                return
            
            await run_in_threadpool(atualizar_status_db, txid, "concluida")
            logging.info(f"[{origem_log}] Transacao {txid} confirmada com valor integral (R$ {valor_pago_centavos/100:.2f})!") 
                
        elif status_banco != "DESCONHECIDO":
            logging.critical(f"[ALERTA] Status real {status_banco}. Venda cancelada no banco.")
            await run_in_threadpool(atualizar_status_db, txid, "cancelada")
        else:
            await run_in_threadpool(atualizar_status_db, txid, "pendente")
            
    except Exception as e:
        logging.error(f"Falha de integridade ao analisar TXID {txid}: {e}")
        await run_in_threadpool(atualizar_status_db, txid, "pendente")

def reconciliacao_ativa():
    while True:
        time.sleep(60)
        try:
            conn = obter_conexao()
            cursor = conn.cursor()
            cursor.execute('''
                SELECT v.txid, v.order_id, v.porta_caixa, v.valor_esperado, e.provedor_pagamento 
                FROM vendas v
                JOIN empresas e ON v.cnpj = e.cnpj
                WHERE v.status = 'pendente'
            ''')
            pendentes = cursor.fetchall()
            conn.close()

            for txid, order_id, porta_caixa, valor_esperado, provedor in pendentes:
                venda = {"order_id": order_id, "porta_caixa": porta_caixa, "valor_esperado": valor_esperado, "provedor": provedor}
                if _LOOP and _LOOP.is_running():
                    futuro = asyncio.run_coroutine_threadsafe(
                        validar_e_aprovar_pagamento(txid, venda, "RECONCILIACAO"), 
                        _LOOP
                    )
                    try:
                        # A TRAVA SALVADORA: Obriga a thread a esperar pelo Event Loop (processamento sequencial 1 a 1)
                        futuro.result(timeout=20.0)
                    except TimeoutError:
                        logging.error(f"[RECONCILIACAO] Timeout ao processar TXID {txid}.")
                    except Exception as e:
                        logging.error(f"[RECONCILIACAO] Falha ao processar TXID {txid}: {e}")
        except Exception as e:
            logging.error(f"[ERRO CRITICO] O Robo de Reconciliacao engasgou e reiniciou o ciclo: {e}")

async def executar_kill_switch_servidor(txid):
    """Corrotina: verifica a Efí e decide se cancela ou estorna. Roda no event loop principal."""
    logging.critical(f"[KILL-SWITCH] PDV mudo por 11s! Interceptando TXID {txid}.")

    try:
        venda = await run_in_threadpool(buscar_venda_db, txid)
    except Exception as e:
        logging.error(f"[KILL-SWITCH ERROR] Falha ao buscar venda {txid}: {e}")
        return
        
    if not venda:
        return

    provedor = venda.get("provedor", "EFI")
    if provedor != "EFI":
        return

    from database import travar_venda_para_estorno
    conseguiu_trava = await run_in_threadpool(travar_venda_para_estorno, txid)
    if not conseguiu_trava:
        logging.warning(f"[{txid}] Kill-Switch abortado: Venda já travada por outra rotina.")
        return

    from motor_bancos import obter_token_efi, EFI_URL_BASE
    from database import obter_credenciais_efi_por_txid
    import httpx

    try:
        client_id, client_secret, certificado, _ = await run_in_threadpool(obter_credenciais_efi_por_txid, txid)
    except Exception as e:
        logging.error(f"[KILL-SWITCH ERROR] Falha ao obter credenciais para TXID {txid}: {e}")
        return

    if venda["status"] in ["concluida"]:
        logging.warning(f"[{txid}] Kill-Switch: cliente pagou mas caixa caiu. Estornando!")
        try:
            token = await obter_token_efi(client_id, client_secret, certificado)
            if not token:
                return
            async with httpx.AsyncClient(cert=certificado, timeout=15.0) as client:
                res = await client.get(
                    f"{EFI_URL_BASE}/v2/cob/{txid}",
                    headers={"Authorization": f"Bearer {token}"}
                )
            if res.status_code == 200:
                dados = res.json()
                if dados.get("status") == "CONCLUIDA" and "pix" in dados:
                    pix_pago = dados["pix"][0]
                    e2eId = pix_pago.get("endToEndId")
                    valor_original = float(pix_pago.get("valor", "0.00"))
                    sucesso = await MotorDePagamentos.estornar_pix_efi(e2eId, valor_original, f"dev{txid}")
                    try:
                        await run_in_threadpool(atualizar_status_db, txid, "estornada" if sucesso else "falha_estorno")
                    except Exception as e:
                        logging.error(f"[KILL-SWITCH ERROR] Falha ao atualizar status para {txid}: {e}")
        except Exception as e:
            logging.error(f"[{txid}] Falha no Kill-Switch (estorno): {e}")
        return

    if venda["status"] == "pendente":
        try:
            token = await obter_token_efi(client_id, client_secret, certificado)
            if not token:
                return
            async with httpx.AsyncClient(cert=certificado, timeout=15.0) as client:
                res = await client.get(
                    f"{EFI_URL_BASE}/v2/cob/{txid}",
                    headers={"Authorization": f"Bearer {token}"}
                )
            if res.status_code == 200:
                dados = res.json()
                status_cob = dados.get("status")
                if status_cob == "CONCLUIDA" and "pix" in dados:
                    pix_pago = dados["pix"][0]
                    e2eId = pix_pago.get("endToEndId")
                    valor_original = float(pix_pago.get("valor", "0.00"))
                    logging.warning(f"[{txid}] Cliente pagou no 4G durante queda do PDV. Estornando.")
                    sucesso = await MotorDePagamentos.estornar_pix_efi(e2eId, valor_original, f"dev{txid}")
                    try:
                        await run_in_threadpool(atualizar_status_db, txid, "estornada" if sucesso else "falha_estorno")
                    except Exception as e:
                        logging.error(f"[KILL-SWITCH ERROR] Falha ao atualizar status estorno 4G para {txid}: {e}")
                elif status_cob == "ATIVA":
                    await MotorDePagamentos.cancelar_cobranca(txid, "EFI")
                    try:
                        await run_in_threadpool(atualizar_status_db, txid, "cancelada_timeout")
                    except Exception as e:
                        logging.error(f"[KILL-SWITCH ERROR] Falha ao atualizar status cancelada_timeout para {txid}: {e}")
        except Exception as e:
            logging.error(f"[{txid}] Falha no Kill-Switch (cancelamento): {e}")

def watchdog_do_ping_tef():
    """Thread síncrona: varre o heartbeat no SQLite e despacha kill-switch para o event loop."""
    
    def reportar_erro_futuro(futuro):
        try:
            futuro.result()
        except Exception as e:
            logging.error(f"[ERRO CRITICO] O Kill-Switch falhou ao executar no Event Loop: {e}")

    while True:
        time.sleep(3)
        try:
            txids_mortos = buscar_vendas_mortas(11.0)
            if _LOOP and txids_mortos:
                for txid in txids_mortos:
                    # Despacha corrotina async para o event loop e atrela o rastreador
                    futuro = asyncio.run_coroutine_threadsafe(
                        executar_kill_switch_servidor(txid), _LOOP
                    )
                    futuro.add_done_callback(reportar_erro_futuro)
        except Exception as e:
            logging.error(f"[ERRO WATCHDOG] Falha ao varrer ou processar vendas mortas: {e}")

# ==============================================================================
# FASTAPI APP & LIFESPAN
# ==============================================================================
@asynccontextmanager
async def lifespan(app: FastAPI):
    global _LOOP
    _LOOP = asyncio.get_running_loop()
    # Injeta o mesmo loop no motor_bancos para que realizar_estorno funcione
    # corretamente quando chamado da thread síncrona de reconciliação.
    import motor_bancos as _mb
    _mb._SERVER_LOOP = _LOOP
    inicializar_banco()
    t1 = threading.Thread(target=reconciliacao_ativa, daemon=True)
    t2 = threading.Thread(target=watchdog_do_ping_tef, daemon=True)
    t1.start()
    t2.start()
    yield
    # Teardown: nada a fazer — threads daemon encerram com o processo


app = FastAPI(title="Gateway Pix API", lifespan=lifespan)

# ==============================================================================
# MIDDLEWARE E SEGURANÇA (HMAC)
# ==============================================================================
class HmacError(Exception):
    pass

@app.exception_handler(HmacError)
async def hmac_exception_handler(request: Request, exc: HmacError):
    return JSONResponse(
        status_code=401,
        content={"erro": "Acesso Negado. Assinatura invalida."}
    )

@app.exception_handler(RequestValidationError)
async def validation_exception_handler(request: Request, exc: RequestValidationError):
    # Pega exatamente o que o Kiosk tentou mandar
    body = await request.body()
    logging.error(f"[ERRO 422] O Kiosk enviou este JSON: {body.decode('utf-8')}")
    logging.error(f"[ERRO 422] O FastAPI barrou por causa disso: {exc.errors()}")
    
    return JSONResponse(
        status_code=422, 
        content={"erro": "Formato de dados invalido.", "detalhes": exc.errors()}
    )

def validar_assinatura_hmac(headers: dict, body_str: str) -> bool:
    nonce = headers.get('x-nonce') or headers.get('X-Nonce')
    if not nonce:
        raise HmacError()

    terminal_id = headers.get('x-terminal-id')
    assinatura_enviada = headers.get('x-signature')
    
    timestamp_raw = headers.get('x-timestamp')
    if timestamp_raw is None:
        timestamp_raw = headers.get('X-Timestamp')
        
    if timestamp_raw is None:
        raise HmacError()
        
    if isinstance(timestamp_raw, str) and not timestamp_raw.strip():
        raise HmacError()
        
    try:
        timestamp_val = float(timestamp_raw)
    except (ValueError, TypeError):
        raise HmacError()
        
    if abs(timestamp_val - time.time()) > 60.0:
        raise HmacError()

    expiracao = time.time() + 60.0
    if not registrar_nonce_db(nonce, expiracao):
        raise HmacError("Replay attack detectado (Nonce reutilizado)")
        
    if not terminal_id or not assinatura_enviada:
        return False
        
    hwid = buscar_hwid_terminal(terminal_id)
    if not hwid:
        return False
        
    payload = body_str + str(timestamp_raw)
    assinatura_esperada = hmac.new(hwid.encode('utf-8'), payload.encode('utf-8'), hashlib.sha256).hexdigest()
    
    return hmac.compare_digest(assinatura_esperada, assinatura_enviada)

def obter_configuracao_gerar_pix(cnpj, terminal_id, hw_id):
    conn = obter_conexao()
    try:
        cursor = conn.cursor()
        cursor.execute("SELECT hw_id FROM terminais WHERE terminal_id = ?", (terminal_id,))
        maquina_banco = cursor.fetchone()
        
        if not maquina_banco or maquina_banco[0] != hw_id:
            return None, "Terminal bloqueado. Token ou Hardware ID invalidos."
            
        cursor.execute("SELECT provedor_pagamento, token_api, id_conta_baas, efi_split_config_id, taxa_retida_fixa, efi_client_id, efi_client_secret, caminho_certificado, chave_pix_efi FROM empresas WHERE cnpj = ?", (cnpj,))
        config = cursor.fetchone()
        
        if not config:
            return None, "Configuracao bancaria nao encontrada"
            
        return config, None
    except Exception as e:
        logging.error(f"[DB ERROR] Erro ao obter configuracao para gerar pix: {e}")
        raise e
    finally:
        conn.close()

async def verificar_hmac(request: Request):
    headers = dict(request.headers)
    body_bytes = await request.body()
    body_str = body_bytes.decode('utf-8') if body_bytes else ""
    
    nonce = headers.get('x-nonce') or headers.get('X-Nonce')
    if not nonce:
        ip_invasor = request.client.host
        logging.warning(f"[ACESSO NEGADO HMAC] Rota: {request.url.path} | IP: {ip_invasor} | Nonce ausente")
        raise HmacError()

    terminal_id = headers.get('x-terminal-id')
    assinatura_enviada = headers.get('x-signature')
    
    timestamp_raw = headers.get('x-timestamp')
    if timestamp_raw is None:
        timestamp_raw = headers.get('X-Timestamp')
        
    if timestamp_raw is None:
        ip_invasor = request.client.host
        logging.warning(f"[ACESSO NEGADO HMAC] Rota: {request.url.path} | IP: {ip_invasor} | Timestamp ausente")
        raise HmacError()
        
    if isinstance(timestamp_raw, str) and not timestamp_raw.strip():
        ip_invasor = request.client.host
        logging.warning(f"[ACESSO NEGADO HMAC] Rota: {request.url.path} | IP: {ip_invasor} | Timestamp vazio")
        raise HmacError()
        
    try:
        timestamp_val = float(timestamp_raw)
    except (ValueError, TypeError):
        ip_invasor = request.client.host
        logging.warning(f"[ACESSO NEGADO HMAC] Rota: {request.url.path} | IP: {ip_invasor} | Timestamp malformado")
        raise HmacError()
        
    if abs(timestamp_val - time.time()) > 60.0:
        ip_invasor = request.client.host
        logging.warning(f"[ACESSO NEGADO HMAC] Rota: {request.url.path} | IP: {ip_invasor} | Timestamp drift maior que 60s")
        raise HmacError()

    expiracao = time.time() + 60.0
    try:
        sucesso_registro = await run_in_threadpool(registrar_nonce_db, nonce, expiracao)
    except Exception as e:
        logging.error(f"[HMAC ERROR] Erro ao registrar nonce {nonce}: {e}")
        raise HmacError()
        
    if not sucesso_registro:
        ip_invasor = request.client.host
        logging.warning(f"[ACESSO NEGADO HMAC] Rota: {request.url.path} | IP: {ip_invasor} | Replay attack detectado (Nonce reutilizado)")
        raise HmacError("Replay attack detectado (Nonce reutilizado em outro worker)")
        
    if not terminal_id or not assinatura_enviada:
        ip_invasor = request.client.host
        logging.warning(f"[ACESSO NEGADO HMAC] Rota: {request.url.path} | IP: {ip_invasor} | Headers ausentes")
        raise HmacError()
        
    try:
        hwid = await run_in_threadpool(buscar_hwid_terminal, terminal_id)
    except Exception as e:
        logging.error(f"[HMAC ERROR] Erro ao buscar HWID do terminal {terminal_id}: {e}")
        raise HmacError()
        
    if not hwid:
        ip_invasor = request.client.host
        logging.warning(f"[ACESSO NEGADO HMAC] Rota: {request.url.path} | IP: {ip_invasor} | Terminal nao cadastrado")
        raise HmacError()
        
    payload = body_str + str(timestamp_raw)
    assinatura_esperada = hmac.new(hwid.encode('utf-8'), payload.encode('utf-8'), hashlib.sha256).hexdigest()
    
    if not hmac.compare_digest(assinatura_esperada, assinatura_enviada):
        ip_invasor = request.client.host
        logging.warning(f"[ACESSO NEGADO HMAC] Rota: {request.url.path} | IP: {ip_invasor} | Assinatura invalida")
        raise HmacError()
    request.state.terminal_autenticado = terminal_id
    return True


# ==============================================================================
# MODELOS PYDANTIC
# ==============================================================================
class SetupInicialReq(BaseModel):
    cnpj: str
    nome_caixa: str
    hw_id: str
    pin: str

class GerarPinReq(BaseModel):
    cnpj: str

class LogCaixaReq(BaseModel):
    mensagem: str = "Sem mensagem"
    nivel: str = "INFO"

class GerarPixReq(BaseModel):
    valor: float = Field(..., gt=0, description="O valor do PIX deve ser maior que zero")
    cnpj: str
    terminal_id: str
    token: Optional[str] = None  
    hw_id: str

class CancelarPixReq(BaseModel):
    txid: str

class SyncReq(BaseModel):
    cnpj: str
    terminal_id: str
    ultimo_id: int = 0

# ==============================================================================
# ROTAS PÚBLICAS
# ==============================================================================
@app.get("/health")
def health_check():
    return {}

@app.get("/versao")
def versao():
    url_base = os.getenv("API_BASE_URL", "https://api.lienstech.com.br")
    return {"versao_atual": "1.1", "url_download": f"{url_base.rstrip('/')}/download_update"}

@app.get("/download_update")
def download_update():
    caminho_exe = os.path.join("releases", "sistema_pix_novo.exe")
    if not os.path.exists("releases"):
        os.makedirs("releases", exist_ok=True)
    if not os.path.exists(caminho_exe):
        with open(caminho_exe, "wb") as f:
            f.write(b"MOCK_EXECUTAVEL_ATUALIZADO")
    return FileResponse(caminho_exe, media_type='application/octet-stream', filename="sistema_pix_novo.exe")

@app.post("/admin/gerar_pin")
def admin_gerar_pin(req: GerarPinReq, request: Request):
    token_admin_env = os.getenv("ADMIN_SECRET")
    token_header = request.headers.get("x-admin-token")
    
    if not token_admin_env:
        raise HTTPException(status_code=500, detail="ADMIN_SECRET nao configurada no servidor.")
        
    if not token_header or not hmac.compare_digest(token_header, token_admin_env):
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Token de administracao invalido.")
        
    cnpj = re.sub(r'[^0-9]', '', req.cnpj)
    if not cnpj:
        raise HTTPException(status_code=400, detail="CNPJ invalido.")
        
    pin = gerar_pin_ativacao(cnpj)
    return {"pin": pin}

@app.post("/setup_inicial")
def setup_inicial(req: SetupInicialReq):
    cnpj = re.sub(r'[^0-9]', '', req.cnpj)
    nome_caixa = req.nome_caixa.strip().upper()
    hw_id = req.hw_id
    pin = req.pin

    if not cnpj or not nome_caixa or not hw_id or not pin:
        return JSONResponse(status_code=400, content={"erro": "Dados incompletos"})
    
    res_val = validar_e_consumir_pin(cnpj, pin)
    if not res_val["sucesso"]:
        logging.warning(f"[SETUP INVÁLIDO] Falha de PIN do Kiosk: CNPJ {cnpj} | Erro: {res_val['erro']}")
        return JSONResponse(status_code=403, content={"erro": res_val["erro"]})

    novo_token = "hmac_auth"
    terminal_id_novo = f"{cnpj}_{nome_caixa}"
    
    conn = obter_conexao()
    cursor = conn.cursor()

    cursor.execute("SELECT terminal_id FROM terminais WHERE cnpj = ? AND nome_caixa = ?", (cnpj, nome_caixa))
    terminal_existente = cursor.fetchone()

    if terminal_existente:
        cursor.execute("UPDATE terminais SET token_acesso = ?, hw_id = ? WHERE terminal_id = ?", 
                       (novo_token, hw_id, terminal_existente[0]))
        logging.warning(f"[SUBSTITUICAO] Terminal {nome_caixa} do CNPJ {cnpj} transferido via PIN para nova maquina.")
    else:
        cursor.execute("INSERT INTO terminais (terminal_id, cnpj, nome_caixa, token_acesso, hw_id) VALUES (?, ?, ?, ?, ?)",
                       (terminal_id_novo, cnpj, nome_caixa, novo_token, hw_id))
        logging.info(f"[SETUP INICIAL] Novo terminal vinculado ao CNPJ {cnpj}: {nome_caixa}")

    conn.commit()
    conn.close()

    return {"terminal_id": terminal_id_novo, "status": "hmac_ativo"}

# ==============================================================================
# ROTAS PROTEGIDAS (DEPENDS HMAC)
# ==============================================================================
@app.get("/ping", dependencies=[Depends(verificar_hmac)])
def ping(cnpj: Optional[str] = None):
    return {"status": "online", "inadimplente": 0}

@app.get("/status_pix", dependencies=[Depends(verificar_hmac)])
def status_pix(request: Request, txid: str = None):
    if not txid:
        return JSONResponse(status_code=404, content={"erro": "Não encontrado"})
        
    venda = buscar_venda_db(txid)
    if venda:
        if venda["terminal_id"] != request.state.terminal_autenticado:
            logging.warning(f"[IDOR BLOQUEADO] Terminal {request.state.terminal_autenticado} tentou acessar TXID {txid}")
            return JSONResponse(status_code=403, content={"erro": "Acesso Negado"})
            
        agora = time.time()
        if venda["status"] == "pendente":
            ultimo = venda.get("ultimo_heartbeat")
            if ultimo is None or (agora - ultimo) > 5.0:
                atualizar_heartbeat_db(txid, agora)
        elif venda["status"] == "concluida":
            # O KIOSK LEU A MENSAGEM DE SUCESSO! 
            # Jogamos o relógio para o ano 2286. O Watchdog nunca mais toca nessa venda.
            atualizar_heartbeat_db(txid, 9999999999.0)
                
        return {"status": venda["status"]}
        
    return JSONResponse(status_code=404, content={"erro": "Não encontrado"})

@app.post("/log_caixa", dependencies=[Depends(verificar_hmac)])
def log_caixa(req: LogCaixaReq):
    mensagem_segura = req.mensagem.replace('\n', ' ').replace('\r', '')
    if req.nivel == "ERROR":
        logging.error(f"[CAIXA REMOTO] {mensagem_segura}")
    else:
        logging.warning(f"[CAIXA REMOTO] {mensagem_segura}")
    return {}

@app.post("/gerar_pix", dependencies=[Depends(verificar_hmac)])
async def gerar_pix(req: GerarPixReq, request: Request):
    try:
        try:
            config_res, erro_msg = await run_in_threadpool(obter_configuracao_gerar_pix, req.cnpj, req.terminal_id, req.hw_id)
        except Exception as e:
            logging.error(f"[GERAR PIX ERROR] Falha ao consultar configuracao no banco: {e}")
            return JSONResponse(status_code=500, content={"erro": "Erro de banco de dados."})

        if erro_msg:
            logging.critical(f"[TRAVA ATIVADA] {erro_msg}")
            return JSONResponse(status_code=403, content={"erro": erro_msg})

        provedor, token_api, id_conta_baas, efi_split_config_id, taxa_retida_fixa, efi_client_id, efi_client_secret_cifrado, caminho_certificado, chave_pix_efi = config_res
        from database import descriptografar_segredo
        client_secret = descriptografar_segredo(efi_client_secret_cifrado) if efi_client_secret_cifrado else ""

        dados_banco = {
            "provedor": provedor, 
            "token": token_api, 
            "id_conta": id_conta_baas, 
            "efi_split_config_id": efi_split_config_id,
            "client_id": efi_client_id,
            "client_secret": client_secret,
            "certificado": caminho_certificado,
            "chave": chave_pix_efi or ""
        }
        
        txid = f"pdv{int(time.time())}{secrets.token_hex(8)}"

        # ⏱️ CRONÔMETRO EXCLUSIVO DA EFI
        inicio_efi = time.perf_counter()
        qr_code, erro_banco, order_id = await MotorDePagamentos.gerar_pix(req.valor, txid, dados_banco, taxa_retida_fixa)
        tempo_efi_ms = (time.perf_counter() - inicio_efi) * 1000
        
        # Guarda o tempo da Efí no estado da requisição para o Middleware ler depois!
        request.state.tempo_efi = tempo_efi_ms
        
        if qr_code and order_id:
            # [REFATORAÇÃO] Aritmética financeira usando Precisão Arbitrária e Banquer's Rounding
            v_reais_dec = Decimal(str(req.valor)).quantize(Decimal('0.01'), rounding=ROUND_HALF_EVEN)
            t_retida_str = str(taxa_retida_fixa) if taxa_retida_fixa else '0.00'
            t_retida_dec = Decimal(t_retida_str)
            
            valor_taxa_nominal_dec = (v_reais_dec * (t_retida_dec / Decimal('100'))).quantize(Decimal('0.01'), rounding=ROUND_HALF_EVEN)
            
            try:
                # O SQLite usa REAL, então o cast final para float ocorre após a precisão exata ser resolvida
                await run_in_threadpool(
                    salvar_venda_db, 
                    txid, req.cnpj, req.terminal_id, "pendente", order_id, 0, 
                    float(v_reais_dec), float(valor_taxa_nominal_dec)
                )
            except Exception as e:
                logging.error(f"[GERAR PIX ERROR] Falha ao salvar venda {txid}: {e}")
                return JSONResponse(status_code=500, content={"erro": "Erro ao salvar transacao"})
            
            return {"qr_code": qr_code, "txid": txid}
        else:
            logging.error(f"❌ [FALHA EFÍ] O banco recusou gerar o PIX. Motivo: {erro_banco}")
            return {"erro": erro_banco}
    except Exception as e:
        logging.error(f"Erro fatal ao processar pedido de PIX: {e}")
        return JSONResponse(status_code=500, content={"erro": f"Erro interno: {str(e)}"})

@app.post("/cancelar_pix", dependencies=[Depends(verificar_hmac)])
async def cancelar_pix(req: CancelarPixReq):
    try:
        txid = req.txid
        try:
            venda = await run_in_threadpool(buscar_venda_db, txid)
        except Exception as e:
            logging.error(f"[CANCELAR PIX ERROR] Falha ao buscar venda {txid}: {e}")
            return JSONResponse(status_code=500, content={"erro": "Erro de banco de dados."})
        
        if venda:
            if venda["status"] == "pendente":
                provedor = venda.get("provedor", "PAGSEGURO")
                cancelou = await MotorDePagamentos.cancelar_cobranca(txid, provedor)
                if cancelou:
                    try:
                        await run_in_threadpool(atualizar_status_db, txid, "cancelada")
                    except Exception as e:
                        logging.error(f"[CANCELAR PIX ERROR] Falha ao atualizar status para cancelada {txid}: {e}")
                    logging.info(f"O Caixa cancelou a venda {txid} e o QR Code foi inativado no banco ({provedor}).")
                else:
                    logging.warning(f"O banco recusou o cancelamento para TXID {txid}. A venda permanece pendente. Verificando status real...")
                    if provedor == "EFI":
                        status_banco, valor_pago_centavos = await consultar_status_real_efi_async(txid)
                        if status_banco == "PAID":
                            logging.critical(f"[ALERTA DE SEGURANÇA] O cancelamento do TXID {txid} falhou porque já foi PAGO! Iniciando estorno automático.")
                            realizar_estorno(
                                txid, "Cancelamento tardio: Cobrança já estava paga na Efí."
                            )

            elif venda["status"] in ["concluida", "processando"]:
                if venda.get("ultimo_heartbeat") is not None and venda.get("ultimo_heartbeat") >= 9999999999.0:
                    logging.critical(f"[TENTATIVA DE FRAUDE PÓS-NOTA] Bloqueado pedido de estorno para TXID {txid}")
                    return JSONResponse(status_code=403, content={"erro": "Cancelamento negado. Transação concluída na receita."})

                logging.critical(f"[ALERTA] O Caixa exigiu o cancelamento do TXID {txid}, mas ele ja estava PAGO!")
                realizar_estorno(
                    txid, "Cancelamento tardio: O Caixa abortou a venda por queda de internet."
                )
                
        return {}
    except Exception as e:
        logging.error(f"Erro fatal ao processar cancelamento (/cancelar_pix): {e}")
        return JSONResponse(status_code=500, content={"erro": "Erro interno."})

@app.post("/sync", dependencies=[Depends(verificar_hmac)])
def sync(req: SyncReq):
    try:
        if not req.cnpj or not req.terminal_id:
            return JSONResponse(status_code=400, content={"erro": "Faltam credenciais do Kiosk"})
        
        eventos = buscar_eventos_sync(req.cnpj, req.terminal_id, req.ultimo_id)
        return {"eventos": eventos}
        
    except Exception as e:
        logging.error(f"Erro ao processar /sync: {e}")
        return JSONResponse(status_code=500, content={"erro": "Erro interno"})

# ==============================================================================
# ROTAS WEBHOOK (PÚBLICO MAS COM VALIDAÇÃO DE IP/HMAC-URL)
# ==============================================================================
@app.middleware("http")
async def cronometro_de_latencia(request: Request, call_next):
    inicio_servidor = time.perf_counter()
    
    # Executa a rota normalmente
    resposta = await call_next(request)
    
    tempo_total_servidor_ms = (time.perf_counter() - inicio_servidor) * 1000
    
    # Recupera o tempo gasto estritamente com a Efí (se houver)
    tempo_efi_ms = getattr(request.state, "tempo_efi", 0.0)
    
    # Matemática pura: Tempo Total menos o tempo que ficou esperando o banco
    tempo_interno_oracle_ms = tempo_total_servidor_ms - tempo_efi_ms
    
    # Injeta os DOIS tempos separados nos cabeçalhos invisíveis para o PDV ler
    resposta.headers["X-Tempo-Interno-Oracle"] = str(round(tempo_interno_oracle_ms, 2))
    resposta.headers["X-Tempo-Efi"] = str(round(tempo_efi_ms, 2))
    
    return resposta

@app.post("/webhook")
async def webhook(request: Request):
    try:
        dados_req = await request.json()
    except Exception as e:
        logging.warning(f"[WEBHOOK] Erro ao fazer parse do JSON: {e}")
        return {"status": 200, "mensagem": "Webhook operacional"}

    txid_pago = dados_req.get("reference_id")
    
    if not txid_pago and "resource" in dados_req:
        txid_pago = dados_req["resource"].get("reference_id")
    if not txid_pago and "charges" in dados_req and len(dados_req["charges"]) > 0:
        txid_pago = dados_req["charges"][0].get("reference_id")

    if not txid_pago and "Transaction" in dados_req:
        txid_pago = dados_req["Transaction"].get("Charge", {}).get("myId")
        if not txid_pago:
            txid_pago = dados_req["Transaction"].get("myId")

    if not txid_pago and "pix" in dados_req and isinstance(dados_req["pix"], list) and len(dados_req["pix"]) > 0:
        txid_pago = dados_req["pix"][0].get("txid")

    if not txid_pago:
        return {"status": 200, "mensagem": "Webhook operacional"}

    logging.info(f"[WEBHOOK] Recebido aviso de pagamento para o TXID: {txid_pago}")
    
    try:
        venda = await run_in_threadpool(buscar_venda_db, txid_pago)
    except Exception as e:
        logging.error(f"[WEBHOOK ERROR] Falha ao buscar venda {txid_pago}: {e}")
        return {"status": 200, "mensagem": "Webhook operacional"}

    if not venda:
        logging.error(f"Webhook ignorado. TXID '{txid_pago}' nao encontrado no banco de dados SQLite.")
        return {"status": 200, "mensagem": "Webhook operacional"}

    if venda["status"] in ["cancelada", "cancelada_timeout", "falha_estorno"]:
        realizar_estorno(txid_pago, "Venda ja estava cancelada pelo operador ou pelo Kiosk mudo.")
    elif venda["status"] == "pendente":
        try:
            await validar_e_aprovar_pagamento(txid_pago, venda, "WEBHOOK RAPIDO", dados_webhook=dados_req)
        except Exception as e:
            logging.error(f"[WEBHOOK ERROR] Falha ao processar validar_e_aprovar_pagamento {txid_pago}: {e}")

    return {"status": 200, "mensagem": "Webhook operacional"}

if __name__ == "__main__":
    print(f"--> GATEWAY FASTAPI INICIADO NA PORTA {PORTA_GATEWAY}")
    uvicorn.run(app, host="0.0.0.0", port=PORTA_GATEWAY)