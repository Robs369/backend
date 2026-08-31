import sqlite3
import os
import time
from cryptography.fernet import Fernet
import logging

db_path = os.getenv('DB_PATH', os.path.join(os.path.dirname(__file__), 'gateway.db'))
ENCRYPTION_MASTER_KEY = os.getenv("ENCRYPTION_MASTER_KEY", "")

def criptografar_segredo(texto_plano: str) -> str:
    if not ENCRYPTION_MASTER_KEY:
        raise ValueError("ENCRYPTION_MASTER_KEY nao configurada no .env")
    if not texto_plano:
        return ""
    try:
        f = Fernet(ENCRYPTION_MASTER_KEY.encode('utf-8'))
        return f.encrypt(texto_plano.encode('utf-8')).decode('utf-8')
    except Exception as e:
        logging.error(f"Erro ao criptografar segredo: {e}")
        raise e

def descriptografar_segredo(texto_cifrado: str) -> str:
    if not ENCRYPTION_MASTER_KEY:
        raise ValueError("ENCRYPTION_MASTER_KEY nao configurada no .env")
    if not texto_cifrado:
        return ""
    try:
        f = Fernet(ENCRYPTION_MASTER_KEY.encode('utf-8'))
        return f.decrypt(texto_cifrado.encode('utf-8')).decode('utf-8')
    except Exception as e:
        logging.critical(f"[FAIL-CLOSED CRIPTOGRAFICO] Falha grave de descriptografia: {e}")
        raise ValueError("Falha de integridade criptografica") from e


def obter_conexao():
    """Cria uma conexao blindada contra colisoes simultaneas de multiplos caixas."""
    conn = sqlite3.connect(db_path, timeout=10)
    conn.execute('PRAGMA journal_mode=WAL;')
    conn.execute('PRAGMA foreign_keys = ON;')
    return conn

def inicializar_banco():
    conn = obter_conexao()
    cursor = conn.cursor()
    
    # 1. TABELA EMPRESAS (Configuração Bancária Individual)
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS empresas (
            cnpj TEXT PRIMARY KEY,
            nome_loja TEXT, -- Usado nos e-mails
            whatsapp TEXT,
            email TEXT,
            email_cobranca TEXT, -- Email focado pro financeiro
            efi_split_config_id TEXT, -- ID do Split na Efi
            taxa_retida_fixa REAL DEFAULT 0.0, -- Taxa a ser retida no split
            data_cadastro DATETIME DEFAULT CURRENT_TIMESTAMP,
            
            -- DADOS DO CLIENTE (PREPARAÇÃO CONTA SIMPLIFICADA EFI) --
            cpf_representante TEXT,
            dt_nascimento TEXT,
            nome_mae TEXT,
            celular TEXT,
            cep TEXT,
            uf TEXT,
            cidade TEXT,
            bairro TEXT,
            logradouro TEXT,
            numero TEXT,
            complemento TEXT,
            
            -- COLUNAS DE MULTI-BANCO --
            provedor_pagamento TEXT DEFAULT 'EFI', -- PAGSEGURO, ASAAS, CELCOIN, EFI
            token_api TEXT,                              -- O Token/API Key da subconta
            id_conta_baas TEXT,                          -- Account ID no banco (se houver)
            
            -- AMARRAÇÃO FINAL CONTA SIMPLIFICADA EFI --
            efi_conta_id TEXT,
            efi_client_id TEXT,
            efi_client_secret TEXT,
            efi_cert_path TEXT,                          -- Caminho local do arquivo .p12
            caminho_certificado TEXT,                    -- Caminho físico para o arquivo .pem/.p12 do cliente
            
            -- CHAVES DO SWEEP --
            chave_pix_efi TEXT,                          -- Usada para receber do mercado
            chave_pix_banco TEXT,                        -- Usada para transferir pra ele (Favorecido)
            
            pix_no_mes INTEGER DEFAULT 0,
            mes_referencia TEXT,
            
            -- ESCALABILIDADE DE TIMEZONES --
            timezone TEXT DEFAULT 'America/Sao_Paulo',
            horario_fechamento TEXT DEFAULT '22:00'
        )
    ''')

    # Migrações incrementais seguras para bancos de dados existentes
    try:
        cursor.execute("ALTER TABLE empresas ADD COLUMN timezone TEXT DEFAULT 'America/Sao_Paulo'")
    except sqlite3.OperationalError:
        pass
    except Exception as e:
        logging.error(f"[DB MIGRATION] Erro ao adicionar coluna timezone: {e}")

    try:
        cursor.execute("ALTER TABLE empresas ADD COLUMN horario_fechamento TEXT DEFAULT '22:00'")
    except sqlite3.OperationalError:
        pass
    except Exception as e:
        logging.error(f"[DB MIGRATION] Erro ao adicionar coluna horario_fechamento: {e}")

    # 5. TABELA SWEEP_FECHAMENTOS (Controle definitivo de idempotência e timezones)
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS sweep_fechamentos (
            cnpj TEXT,
            data_referencia TEXT,
            status TEXT DEFAULT 'concluido',
            timestamp REAL,
            PRIMARY KEY (cnpj, data_referencia)
        )
    ''')

    
    # 2. TABELA TERMINAIS (Os "Caixas" que ficam nos computadores)
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS terminais (
            terminal_id TEXT PRIMARY KEY,     -- O ID único gerado pro PC (Ex: CAIXA_01)
            cnpj TEXT,                        -- A qual mercado este caixa pertence
            nome_caixa TEXT,                  -- Ex: "CAIXA_01", "CAIXA_02"
            token_acesso TEXT,                -- O nosso "Cartão de Hotel"
            hw_id TEXT,                       -- A placa-mãe da máquina
            ativo BOOLEAN DEFAULT 1,
            FOREIGN KEY(cnpj) REFERENCES empresas(cnpj)
        )
    ''')

    # 3. TABELA VENDAS (Para o fechamento de caixa e contabilidade)
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS vendas (
            txid TEXT PRIMARY KEY,
            cnpj TEXT,
            terminal_id TEXT,
            valor_esperado REAL,
            taxa_retida REAL,                 
            status TEXT,                      
            order_id TEXT,                    
            porta_caixa INTEGER,              
            data_hora DATETIME DEFAULT CURRENT_TIMESTAMP,
            varrido BOOLEAN DEFAULT 0,
            ultimo_heartbeat REAL,
            FOREIGN KEY(cnpj) REFERENCES empresas(cnpj),
            FOREIGN KEY(terminal_id) REFERENCES terminais(terminal_id)
        )
    ''')

    # 4. TABELA DE SYNC (A Fila de Mensagens para o modo Offline)
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS fila_sync (
            id_evento INTEGER PRIMARY KEY AUTOINCREMENT,
            txid TEXT,
            novo_status TEXT,
            data_hora DATETIME DEFAULT CURRENT_TIMESTAMP
        )
    ''')


    
    # 6. MOCK DE TESTE (Carga Inicial Semente)
    cnpj_semente = "46929547000177"
    cursor.execute("SELECT cnpj FROM empresas WHERE cnpj = ?", (cnpj_semente,))
    if not cursor.fetchone():
        cursor.execute('''INSERT INTO empresas (cnpj, email, nome_loja, efi_split_config_id, taxa_retida_fixa) 
                          VALUES (?, 'teste@loja.com.br', 'Mercado Semente Teste', 'split_mock_123', 0.49)''', (cnpj_semente,))
        cursor.execute('''INSERT INTO terminais (terminal_id, cnpj, nome_caixa, token_acesso) 
                          VALUES (?, ?, 'CAIXA_01', '11bcacde108aab8750406288ac5e16ba')''', 
                          (f"{cnpj_semente}_CAIXA_01", cnpj_semente))

    # 7. TABELA DE PINS DE ATIVAÇÃO (Acesso inicial de uso único)
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS pins_ativacao (
            pin TEXT PRIMARY KEY,
            cnpj TEXT,
            consumido BOOLEAN DEFAULT 0,
            tentativas_falhas INTEGER DEFAULT 0,
            data_criacao REAL,
            FOREIGN KEY(cnpj) REFERENCES empresas(cnpj)
        )
    ''')

    # Migrações incrementais para pins_ativacao
    try:
        cursor.execute("ALTER TABLE pins_ativacao ADD COLUMN tentativas_falhas INTEGER DEFAULT 0")
    except sqlite3.OperationalError:
        pass
    except Exception as e:
        logging.error(f"[DB MIGRATION] Erro ao adicionar coluna tentativas_falhas: {e}")

    try:
        cursor.execute("ALTER TABLE pins_ativacao ADD COLUMN data_criacao REAL")
    except sqlite3.OperationalError:
        pass
    except Exception as e:
        logging.error(f"[DB MIGRATION] Erro ao adicionar coluna data_criacao: {e}")

    # 8. TABELA DE NONCES PARA PREVENÇÃO DE REPLAY ATTACKS (MÚLTIPLOS WORKERS)
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS nonces_seguranca (
            nonce TEXT PRIMARY KEY,
            expiracao REAL
        )
    ''')

    conn.commit()
    conn.close()

def salvar_venda_db(txid, cnpj, terminal_id, status, order_id, porta_caixa, valor_esperado, taxa_retida):
    conn = obter_conexao()
    cursor = conn.cursor()
    cursor.execute('''INSERT OR REPLACE INTO vendas 
                   (txid, cnpj, terminal_id, status, order_id, porta_caixa, valor_esperado, taxa_retida, ultimo_heartbeat) 
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)''', 
                   (txid, cnpj, terminal_id, status, order_id, porta_caixa, valor_esperado, taxa_retida, time.time()))
    conn.commit()
    conn.close()

def atualizar_status_db(txid, novo_status):
    conn = obter_conexao()
    cursor = conn.cursor()
    # 1. Muda o status da venda
    if novo_status == "concluida":
        cursor.execute(
            "UPDATE vendas SET status = ? WHERE txid = ? AND status IN ('pendente', 'processando')",
            (novo_status, txid)
        )
    else:
        cursor.execute('UPDATE vendas SET status = ? WHERE txid = ?', (novo_status, txid))
    
    # 2. Registra o evento na fila de correio para o Kiosk ler depois!
    if cursor.rowcount > 0:
        cursor.execute('INSERT INTO fila_sync (txid, novo_status) VALUES (?, ?)', (txid, novo_status))
    conn.commit()
    conn.close()

def buscar_venda_db(txid):
    conn = obter_conexao()
    cursor = conn.cursor()
    cursor.execute('''
        SELECT v.status, v.order_id, v.porta_caixa, v.valor_esperado, e.provedor_pagamento, v.ultimo_heartbeat, v.terminal_id 
        FROM vendas v
        JOIN empresas e ON v.cnpj = e.cnpj
        WHERE v.txid = ?
    ''', (txid,))
    linha = cursor.fetchone()
    conn.close()
    if linha:
        return {
            "status": linha[0], 
            "order_id": linha[1], 
            "porta_caixa": linha[2], 
            "valor_esperado": linha[3], 
            "provedor": linha[4],
            "ultimo_heartbeat": linha[5],
            "terminal_id": linha[6]
        }
    return None

def travar_venda_para_processamento(txid):
    """Semaforo para impedir que Webhook e Reconciliacao aprovem ao mesmo tempo."""
    conn = obter_conexao()
    cursor = conn.cursor()
    cursor.execute("UPDATE vendas SET status = 'processando' WHERE txid = ? AND status = 'pendente'", (txid,))
    linhas_afetadas = cursor.rowcount
    conn.commit()
    conn.close()
    return linhas_afetadas > 0


def travar_venda_para_estorno(txid: str) -> bool:
    """Semaforo para impedir que rotinas concorrentes tentem estornar a mesma venda."""
    conn = obter_conexao()
    cursor = conn.cursor()
    cursor.execute(
        "UPDATE vendas SET status = 'processando_estorno' WHERE txid = ? AND status NOT IN ('processando_estorno', 'estornada')",
        (txid,)
    )
    linhas_afetadas = cursor.rowcount
    conn.commit()
    conn.close()
    return linhas_afetadas > 0



def buscar_eventos_sync(cnpj, terminal_id, ultimo_id):
    conn = obter_conexao()
    cursor = conn.cursor()
    # Busca apenas os eventos que pertencem a esse supermercado e a esse Kiosk específico
    cursor.execute('''
        SELECT f.id_evento, f.txid, f.novo_status
        FROM fila_sync f
        JOIN vendas v ON f.txid = v.txid
        WHERE v.cnpj = ? AND v.terminal_id = ? AND f.id_evento > ?
        ORDER BY f.id_evento ASC
        LIMIT 1000
    ''', (cnpj, terminal_id, ultimo_id))
    eventos = cursor.fetchall()
    conn.close()
    return [{"id_evento": e[0], "txid": e[1], "status": e[2]} for e in eventos]



def obter_empresas_ativas():
    conn = obter_conexao()
    cursor = conn.cursor()
    cursor.execute('SELECT cnpj, email, email_cobranca, data_cadastro, nome_loja, timezone, horario_fechamento FROM empresas')
    empresas = cursor.fetchall()
    conn.close()
    return empresas



# ==========================================================
# SEGURANÇA E AUTH (HMAC)
# ==========================================================
def gerar_pin_ativacao(cnpj: str) -> str:
    import secrets
    pin = f"{secrets.randbelow(1000000):06d}"
    conn = obter_conexao()
    cursor = conn.cursor()
    cursor.execute(
        "INSERT INTO pins_ativacao (pin, cnpj, consumido, tentativas_falhas, data_criacao) VALUES (?, ?, 0, 0, ?)",
        (pin, cnpj, time.time())
    )
    conn.commit()
    conn.close()
    return pin

def validar_e_consumir_pin(cnpj: str, pin_informado: str) -> dict:
    conn = obter_conexao()
    cursor = conn.cursor()
    
    # 1. Busque o PIN no banco
    cursor.execute(
        "SELECT pin, tentativas_falhas, data_criacao FROM pins_ativacao WHERE cnpj = ? AND pin = ? AND consumido = 0",
        (cnpj, pin_informado)
    )
    registro = cursor.fetchone()
    
    if not registro:
        # Incrementa tentativas falhas para o último PIN não consumido desse CNPJ
        cursor.execute(
            "UPDATE pins_ativacao SET tentativas_falhas = tentativas_falhas + 1 WHERE cnpj = ? AND consumido = 0 AND data_criacao = (SELECT MAX(data_criacao) FROM pins_ativacao WHERE cnpj = ? AND consumido = 0)",
            (cnpj, cnpj)
        )
        conn.commit()
        conn.close()
        return {"sucesso": False, "erro": "PIN invalido."}
        
    pin, tentativas_falhas, data_criacao = registro
    
    # 2. Verifique se tentativas_falhas >= 5
    if tentativas_falhas >= 5:
        cursor.execute("UPDATE pins_ativacao SET tentativas_falhas = tentativas_falhas + 1 WHERE pin = ?", (pin,))
        conn.commit()
        conn.close()
        return {"sucesso": False, "erro": "PIN bloqueado por excesso de tentativas."}
        
    # 3. Verifique expiração (10 minutos = 600 segundos)
    if time.time() - data_criacao > 600:
        cursor.execute("UPDATE pins_ativacao SET tentativas_falhas = tentativas_falhas + 1 WHERE pin = ?", (pin,))
        conn.commit()
        conn.close()
        return {"sucesso": False, "erro": "PIN expirado."}
        
    # 4. Sucesso: Consome o PIN atomicamente
    cursor.execute("UPDATE pins_ativacao SET consumido = 1 WHERE pin = ? AND consumido = 0", (pin,))
    conn.commit()
    conn.close()
    return {"sucesso": True, "erro": None}

def buscar_hwid_terminal(terminal_id):
    conn = obter_conexao()
    cursor = conn.cursor()
    cursor.execute("SELECT hw_id FROM terminais WHERE terminal_id = ?", (terminal_id,))
    res = cursor.fetchone()
    conn.close()
    if res:
        return res[0]
    return None

# ==========================================================
# ROTINAS DE SWEEP EFÍ (TRANSFERÊNCIA DE SALDO)
# ==========================================================


def marcar_vendas_como_varridas(cnpj):
    """Sela todas as vendas que não tinham sido repassadas para o Lojista."""
    conn = obter_conexao()
    cursor = conn.cursor()
    cursor.execute("UPDATE vendas SET varrido = 1 WHERE cnpj = ? AND varrido = 0", (cnpj,))
    afetadas = cursor.rowcount
    conn.commit()
    conn.close()
    return afetadas
    
def obter_empresas_para_sweep_efi():
    """Busca todas as empresas que têm CHAVES de destino configuradas para fazer a limpa PIX"""
    conn = obter_conexao()
    cursor = conn.cursor()
    cursor.execute('''
        SELECT cnpj, nome_loja, chave_pix_efi, chave_pix_banco, efi_client_id, efi_client_secret, caminho_certificado, timezone, horario_fechamento 
        FROM empresas 
        WHERE provedor_pagamento = 'EFI' AND chave_pix_efi IS NOT NULL AND chave_pix_banco IS NOT NULL
    ''')
    resultados = cursor.fetchall()
    conn.close()
    return resultados

def obter_credenciais_efi_por_cnpj(cnpj):
    conn = obter_conexao()
    cursor = conn.cursor()
    cursor.execute("SELECT efi_client_id, efi_client_secret, caminho_certificado, chave_pix_efi FROM empresas WHERE cnpj = ?", (cnpj,))
    res = cursor.fetchone()
    conn.close()
    if res:
        client_id, client_secret_cifrado, caminho_certificado, chave_pix_efi = res
        if client_id and client_secret_cifrado and caminho_certificado:
            try:
                client_secret = descriptografar_segredo(client_secret_cifrado)
                return client_id, client_secret, caminho_certificado, chave_pix_efi
            except Exception as e:
                logging.error(f"Erro ao descriptografar credenciais do CNPJ {cnpj}: {e}")
        return None, None, None, None
    return None, None, None, None

def obter_credenciais_efi_por_txid(txid):
    conn = obter_conexao()
    cursor = conn.cursor()
    cursor.execute('''
        SELECT e.efi_client_id, e.efi_client_secret, e.caminho_certificado, e.chave_pix_efi
        FROM vendas v
        JOIN empresas e ON v.cnpj = e.cnpj
        WHERE v.txid = ?
    ''', (txid,))
    res = cursor.fetchone()
    conn.close()
    if res:
        client_id, client_secret_cifrado, caminho_certificado, chave_pix_efi = res
        if client_id and client_secret_cifrado and caminho_certificado:
            try:
                client_secret = descriptografar_segredo(client_secret_cifrado)
                return client_id, client_secret, caminho_certificado, chave_pix_efi
            except Exception as e:
                logging.error(f"Erro ao descriptografar credenciais para TXID {txid}: {e}")
        return None, None, None, None
    return None, None, None, None


def atualizar_heartbeat_db(txid: str, timestamp: float):
    conn = obter_conexao()
    cursor = conn.cursor()
    cursor.execute('UPDATE vendas SET ultimo_heartbeat = ? WHERE txid = ?', (timestamp, txid))
    conn.commit()
    conn.close()

def buscar_vendas_mortas(limite_tempo_segundos: float):
    agora = time.time()
    limite = agora - limite_tempo_segundos
    conn = obter_conexao()
    cursor = conn.cursor()
    
    # Limpeza de nonces de seguranca expirados
    cursor.execute("DELETE FROM nonces_seguranca WHERE expiracao < ?", (agora,))
    
    # 1. Caça as vendas que o Kiosk abandonou ou ainda não recebeu o 'concluida'
    cursor.execute(
        "SELECT txid FROM vendas WHERE status IN ('pendente', 'processando', 'concluida') AND ultimo_heartbeat < ?", 
        (limite,)
    )
    candidatos = cursor.fetchall()
    
    txids_confirmados = []
    
    # 2. Trava Otimista (Dribla o bug do Python que ignora RETURNING)
    for (txid,) in candidatos:
        cursor.execute(
            "UPDATE vendas SET ultimo_heartbeat = ? WHERE txid = ? AND ultimo_heartbeat < ?",
            (agora, txid, limite)
        )
        if cursor.rowcount > 0: # Fomos o primeiro worker a pegar essa venda!
            txids_confirmados.append(txid)
            
    conn.commit()
    conn.close()
    return txids_confirmados

def verificar_fechamento_executado(cnpj: str, data_referencia: str) -> bool:
    """Verifica de forma idempotente se o fechamento já ocorreu para o CNPJ e data fornecidos."""
    try:
        conn = obter_conexao()
        cursor = conn.cursor()
        cursor.execute("SELECT status FROM sweep_fechamentos WHERE cnpj = ? AND data_referencia = ?", (cnpj, data_referencia))
        res = cursor.fetchone()
        conn.close()
        return res is not None and res[0] == 'concluido'
    except Exception as e:
        logging.error(f"[DB ERROR] Falha ao verificar status de fechamento para CNPJ {cnpj} em {data_referencia}: {e}")
        raise e

def registrar_fechamento_executado(cnpj: str, data_referencia: str, status: str = 'concluido'):
    """Registra atomicamente a execução bem-sucedida do fechamento diário e sweep para evitar disparos duplicados."""
    try:
        conn = obter_conexao()
        cursor = conn.cursor()
        cursor.execute(
            "INSERT OR REPLACE INTO sweep_fechamentos (cnpj, data_referencia, status, timestamp) VALUES (?, ?, ?, ?)",
            (cnpj, data_referencia, status, time.time())
        )
        conn.commit()
        conn.close()
    except Exception as e:
        logging.error(f"[DB ERROR] Falha ao registrar fechamento executado para CNPJ {cnpj} em {data_referencia}: {e}")
        raise e

def registrar_nonce_db(nonce: str, expiracao: float) -> bool:
    """Registra de forma atomica um nonce de seguranca no banco. Retorna False se ja existir (Replay Attack)."""
    try:
        conn = obter_conexao()
        cursor = conn.cursor()
        cursor.execute("INSERT INTO nonces_seguranca (nonce, expiracao) VALUES (?, ?)", (nonce, expiracao))
        conn.commit()
        conn.close()
        return True
    except sqlite3.IntegrityError:
        return False
    except Exception as e:
        logging.error(f"[DB ERROR] Falha ao registrar nonce {nonce}: {e}")
        raise e
