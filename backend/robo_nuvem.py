import schedule
import time
import logging
import smtplib
import io
import csv
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from email.message import EmailMessage
from datetime import datetime
from zoneinfo import ZoneInfo
import secrets
import os
import tempfile
from dotenv import load_dotenv

load_dotenv()

from database import (
    obter_empresas_ativas, 
    obter_empresas_para_sweep_efi,
    marcar_vendas_como_varridas,
    verificar_fechamento_executado,
    registrar_fechamento_executado
)
from motor_bancos import MotorDePagamentos

logging.basicConfig(level=logging.INFO, format='%(asctime)s | WORKER SAAS | %(message)s')

# ==============================================================================
# CONFIGURAÇÕES DE EMAIL (Módulo 3: O Mensageiro)
# ==============================================================================
SMTP_USER = os.getenv("SMTP_USER", "")
SMTP_PASS = os.getenv("SMTP_PASS", "")
SMTP_HOST = os.getenv("SMTP_HOST", "smtp-relay.brevo.com")
SMTP_PORT = int(os.getenv("SMTP_PORT", "587"))
EMAIL_REMETENTE = os.getenv("EMAIL_REMETENTE", SMTP_USER)

def enviar_email_generico(email_destino, assunto, texto, html):
    """
    Função dedicada a notificar o cliente via e-mail. 
    """
    if not SMTP_USER or not SMTP_PASS:
        logging.warning("SMTP_USER ou SMTP_PASS nao configurados no .env. Ignorando envio de e-mail.")
        return False
        
    if not email_destino:
        return False

    remetente = SMTP_USER
    destinatario = email_destino

    # Defina o nome bonito que vai aparecer para o cliente
    nome_exibicao = "Lienstech" 

    mensagem = MIMEMultipart("alternative")
    mensagem["Subject"] = assunto
    
    # Formata no padrão: "Nome de Exibição <email@dominio.com>"
    mensagem["From"] = f"{nome_exibicao} <{remetente}>" 
    mensagem["To"] = destinatario

    parte1 = MIMEText(texto, "plain")
    parte2 = MIMEText(html, "html")
    mensagem.attach(parte1)
    mensagem.attach(parte2)

    try:
        server = smtplib.SMTP("smtp.gmail.com", 587)
        server.starttls()
        server.login(SMTP_USER, SMTP_PASS)
        server.sendmail(remetente, destinatario, mensagem.as_string())
        server.quit()
        return True
    except Exception as e:
        logging.error(f"Falha ao enviar e-mail para {destinatario}: {e}")
        return False





# ==============================================================================
# ALERTA DE EMERGÊNCIA PARA O ADMIN (Módulo de Auditoria)
# ==============================================================================
def enviar_alerta_emergencia_admin(cnpj, saldo_api, saldo_local):
    """
    Envia um e-mail de emergência para o dono do SaaS (SMTP_USER)
    quando o Sweep detecta uma divergência explosiva entre a API da EFI
    e o SQLite local. O e-mail é enviado para o próprio operador do sistema.
    """
    if not SMTP_USER or not SMTP_PASS:
        logging.warning("[ALERTA ADMIN] SMTP não configurado — alerta de divergência não enviado.")
        return False

    try:
        mensagem = MIMEMultipart("alternative")
        mensagem["Subject"] = f"🚨 ALERTA CRÍTICO: Divergência de Saldo no Sweep — CNPJ {cnpj}"
        mensagem["From"]    = SMTP_USER
        mensagem["To"]      = SMTP_USER   # O alerta vai para o próprio dono do SaaS

        corpo_texto = (
            f"ALERTA DE SEGURANÇA — SWEEP BLOQUEADO\n\n"
            f"O robô de varredura detectou uma DIVERGÊNCIA EXPLOSIVA para o CNPJ {cnpj}.\n\n"
            f"  Saldo reportado pela API Efí:  R$ {saldo_api:.2f}\n"
            f"  Saldo calculado pelo SQLite:   R$ {saldo_local:.2f}\n"
            f"  Diferença:                     R$ {abs(saldo_api - saldo_local):.4f}\n\n"
            f"A transferência foi BLOQUEADA automaticamente.\n"
            f"Verifique o banco de dados e a conta Efí imediatamente."
        )
        mensagem.attach(MIMEText(corpo_texto, "plain"))

        server = smtplib.SMTP("smtp.gmail.com", 587)
        server.starttls()
        server.login(SMTP_USER, SMTP_PASS)
        server.sendmail(SMTP_USER, SMTP_USER, mensagem.as_string())
        server.quit()
        logging.critical(f"[ALERTA ADMIN] E-mail de emergência enviado para {SMTP_USER}.")
        return True
    except Exception as e:
        logging.error(f"[ALERTA ADMIN] Falha ao enviar alerta de emergência: {e}")
        return False



# ==============================================================================
# RELATÓRIOS FINANCEIROS DIÁRIOS (Módulo de Fechamento por E-mail)
# ==============================================================================
def converter_fuso_transacao(data_bruta_db: str, fuso_servidor: str, fuso_loja: str) -> str:
    # 1. Converte a string do banco em um objeto datetime bruto (naive)
    dt_naiv = datetime.fromisoformat(data_bruta_db)
    
    # 2. CARIMBA o fuso de origem (Diz ao Python onde esse relógio bateu)
    dt_origem = dt_naiv.replace(tzinfo=ZoneInfo(fuso_servidor))
    
    # 3. CONVERTE para o fuso de destino (O Python faz a matemática de somar/subtrair horas)
    dt_destino = dt_origem.astimezone(ZoneInfo(fuso_loja))
    
    # 4. Retorna formatado no padrão brasileiro para o arquivo CSV
    return dt_destino.strftime("%d/%m/%Y %H:%M:%S")

def gerar_csv_diario(cnpj, data_yyyy_mm_dd):
    """
    Gera um relatório de fechamento diário em formato CSV em disco de forma segura.
    Busca o timezone da empresa no banco de dados e converte os registros UTC de forma exata em Python.
    """
    arquivo_temp = None
    try:
        from database import obter_conexao
        from datetime import datetime
        
        conn = obter_conexao()
        cursor = conn.cursor()
        
        # 1. Busca o fuso horário (timezone) cadastrado para a empresa no SQL
        cursor.execute('SELECT timezone FROM empresas WHERE cnpj = ?', (cnpj,))
        row_emp = cursor.fetchone()
        fuso_loja = row_emp[0] if (row_emp and row_emp[0]) else "America/Sao_Paulo"
        
        # 2. Busca todas as transações em um intervalo de 4 dias para processar em memória
        cursor.execute('''
            SELECT data_hora, terminal_id, porta_caixa, txid, valor_esperado, status
            FROM vendas
            WHERE cnpj = ? AND date(data_hora) >= date(?, '-2 days') AND date(data_hora) <= date(?, '+2 days')
            ORDER BY data_hora ASC
        ''', (cnpj, data_yyyy_mm_dd, data_yyyy_mm_dd))
        
        MAPA_STATUS = {
            "concluida": "RECEBIDO",
            "cancelada": "CANCELADO PELO OPERADOR (ESC)",
            "cancelada_timeout": "EXPIRADO (SEM PAGAMENTO)",
            "estornada": "ESTORNADO AUTOMATICO (QUEDA DE REDE)",
            "falha_estorno": "ALERTA: PAGO MAS RETIDO NO BANCO",
            "pendente": "EM ABERTO / TRAVADA",
            "processando": "EM ABERTO / TRAVADA"
        }
        
        import csv
        arquivo_temp = tempfile.NamedTemporaryFile(mode='w', delete=False, suffix='.csv', encoding='utf-8', newline='')
        writer = csv.writer(arquivo_temp, delimiter=';')
        
        # Cabeçalho limpo sem o ID_BANCO
        writer.writerow(["DATA_HORA", "CAIXA", "PORTA", "TXID", "VALOR_R$", "STATUS_FINANCEIRO"])
        
        total_liquido = 0.0
        linhas_escritas = 0
        
        while True:
            lote = cursor.fetchmany(1000)
            if not lote:
                break
                
            for data_hora, terminal_id, porta_caixa, txid, valor_esperado, status in lote:
                # Converte a data do banco (UTC) para o fuso local da loja
                try:
                    dt_naiv = datetime.fromisoformat(data_hora)
                    dt_origem = dt_naiv.replace(tzinfo=ZoneInfo("UTC"))
                    dt_destino = dt_origem.astimezone(ZoneInfo(fuso_loja))
                    
                    # Se a transação convertida não pertencer ao dia local solicitado, pula
                    if dt_destino.strftime("%Y-%m-%d") != data_yyyy_mm_dd:
                        continue
                        
                    data_formatada = dt_destino.strftime("%d/%m/%Y %H:%M:%S")
                except Exception as e:
                    import logging
                    logging.error(f"Erro ao converter fuso para data_hora {data_hora}: {e}")
                    data_formatada = data_hora
                    # Fallback de data naive se der ruim
                    if data_hora[:10] != data_yyyy_mm_dd:
                        continue
                
                status_financeiro = MAPA_STATUS.get(status, "EM ABERTO / TRAVADA")
                valor_esperado_float = float(valor_esperado) if valor_esperado is not None else 0.0
                
                if status == "concluida":
                    total_liquido += valor_esperado_float
                
                # Limpa o nome do caixa tirando o prefixo do CNPJ
                nome_caixa = terminal_id.replace(f"{cnpj}_", "")
                
                writer.writerow([
                    data_formatada,
                    nome_caixa,
                    porta_caixa,
                    txid,
                    f"{valor_esperado_float:.2f}".replace('.', ','), # Virgula do Brasil
                    status_financeiro
                ])
                linhas_escritas += 1
                
        conn.close()
        
        if linhas_escritas == 0:
            import logging
            logging.info(f"Nenhuma venda encontrada para o CNPJ {cnpj} na data {data_yyyy_mm_dd} após conversão de timezone.")
            arquivo_temp.close()
            try:
                os.unlink(arquivo_temp.name)
            except Exception:
                pass
            return None
            
        writer.writerow(["TOTAL LIQUIDO RECEBIDO NO DIA", "", "", "", f"{total_liquido:.2f}".replace('.', ','), ""])
        arquivo_temp.close()
        return arquivo_temp.name
        
    except Exception as e:
        import logging
        logging.error(f"Erro ao gerar CSV diario para CNPJ {cnpj} na data {data_yyyy_mm_dd}: {e}")
        if arquivo_temp:
            try:
                arquivo_temp.close()
            except Exception:
                pass
            try:
                os.unlink(arquivo_temp.name)
            except Exception:
                pass
        return None

def disparar_email_fechamento(destinatario, nome_loja, data_str, caminho_csv):
    """
    Dispara um e-mail com o fechamento financeiro diário em formato CSV a partir de um arquivo temporário no disco.
    Garante a deleção do arquivo ao final para evitar Disk Leaks.
    """
    if not SMTP_USER or not SMTP_PASS:
        logging.warning("SMTP_USER ou SMTP_PASS nao configurados. Ignorando envio de e-mail.")
        try:
            os.unlink(caminho_csv)
        except Exception as ex:
            logging.error(f"Erro ao deletar arquivo temporario após SMTP não configurado: {ex}")
        return False

    try:
        msg = EmailMessage()
        msg["Subject"] = f"Fechamento Financeiro Diário - {nome_loja} - {data_str}"
        
        # Formata no padrão: "Nome de Exibição <email@dominio.com>"
        remetente_real = EMAIL_REMETENTE or SMTP_USER
        msg["From"] = f"Lienstech <{remetente_real}>"
        
        msg["To"] = destinatario
        
        corpo = (
            f"Olá,\n\n"
            f"Segue em anexo o relatório de fechamento financeiro diário da loja {nome_loja} "
            f"referente ao dia {data_str}.\n\n"
            f"Este relatório foi gerado automaticamente pela nossa rotina noturna de background.\n\n"
            f"Atenciosamente,\n"
            f"Lienstech"
        )
        msg.set_content(corpo)
        
        # Anexa o CSV lido do disco em modo binário
        with open(caminho_csv, "rb") as f:
            msg.add_attachment(
                f.read(),
                maintype="text",
                subtype="csv",
                filename=f"fechamento_{nome_loja.lower().replace(' ', '_')}_{data_str}.csv"
            )
        
        with smtplib.SMTP(SMTP_HOST, SMTP_PORT) as server:
            server.starttls()
            server.login(SMTP_USER, SMTP_PASS)
            server.send_message(msg)
            
        logging.info(f"E-mail de fechamento enviado com sucesso para {destinatario}.")
        return True
    except Exception as e:
        logging.error(f"Falha ao enviar e-mail de fechamento para {destinatario}: {e}")
        return False
    finally:
        # Garante a deleção do arquivo em qualquer hipótese (sucesso ou falha)
        try:
            os.unlink(caminho_csv)
        except Exception as ex:
            logging.error(f"Erro ao excluir arquivo temporario {caminho_csv}: {ex}")


import asyncio

# ==============================================================================
# MOTOR DA VARREDURA (TIMEZONE-AWARE E IDEMPOTENTE)
# ==============================================================================

async def processar_sweep_bancario_empresa(cnpj, nome_loja):
    """Executa de forma isolada e segura o sweep financeiro para uma única empresa."""
    try:
        try:
            empresas = obter_empresas_para_sweep_efi()
        except Exception as e:
            logging.error(f"[WORKER SAAS] Erro ao carregar empresas para sweep: {e}")
            return False

        # Encontra a empresa correspondente na lista
        emp = None
        for e in empresas:
            if e[0] == cnpj:
                emp = e
                break

        if not emp:
            logging.info(f"Sweep {nome_loja} ({cnpj}): Empresa nao elegivel ou sem chaves PIX configuradas.")
            return False

        # Extrai campos suportando tamanhos de tupla legados
        cnpj, nome_loja, chave_pix_efi, chave_pix_banco, efi_client_id, efi_client_secret_cifrado, caminho_certificado = emp[:7]
        
        try:
            from database import descriptografar_segredo
            client_secret = descriptografar_segredo(efi_client_secret_cifrado) if efi_client_secret_cifrado else ""
        except Exception as e:
            logging.error(f"[WORKER SAAS] Falha ao descriptografar segredo da empresa {nome_loja}: {e}")
            return False

        # 1. Busca o saldo bruto real da Efí
        try:
            saldo_api, erro_saldo = await MotorDePagamentos.consultar_saldo_efi(efi_client_id, client_secret, caminho_certificado)
        except Exception as e:
            logging.error(f"[WORKER SAAS] Excecao critica ao consultar saldo na Efí para {nome_loja}: {e}")
            return False

        if erro_saldo:
            logging.error(f"Sweep {nome_loja}: Falha ao pegar saldo na API -> {erro_saldo}")
            return False
            
        if saldo_api <= 0:
            logging.info(f"Sweep {nome_loja}: Saldo ja consta zerado na Efí.")
            return True
            
        if saldo_api <= 5.00:
            logging.info(f"Sweep {nome_loja}: Saldo insuficiente para varredura (<= R$ 5.00).")
            return True
            
        valor_transferir = saldo_api - 5.00
        
        # 4. Envia para fora o valor com Fundo de Reserva
        id_envio = f"sweep{cnpj}{int(time.time())}"
        try:
            sucesso, erro = await MotorDePagamentos.disparar_sweep_efi(chave_pix_efi, chave_pix_banco, valor_transferir, id_envio, efi_client_id, client_secret, caminho_certificado)
        except Exception as e:
            logging.error(f"[WORKER SAAS] Excecao critica ao disparar sweep Efí para {nome_loja}: {e}")
            return False
        
        if sucesso:
            try:
                vendas_afetadas = marcar_vendas_como_varridas(cnpj)
            except Exception as e:
                logging.error(f"[WORKER SAAS] Erro ao marcar vendas como varridas para {nome_loja}: {e}")
                vendas_afetadas = 0

            msg_sucesso = f"Sweep {nome_loja}: SUCESSO! R$ {saldo_api:.2f} transferidos. {vendas_afetadas} transacoes seladas."
            logging.info(msg_sucesso)
            
            # --- LOG DE AUDITORIA INDIVIDUAL ---
            try:
                pasta_logs = "logs_sweep"
                os.makedirs(pasta_logs, exist_ok=True)
                caminho_log = os.path.join(pasta_logs, f"auditoria_sweep_{cnpj}.txt")
                with open(caminho_log, "a") as f:
                    f.write(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] SWEEP CONCLUIDO | ID: {id_envio}\n")
                    f.write(f" -> Saldo total lido na API da Efí: R$ {saldo_api:.2f}\n")
                    f.write(f" -> Valor real transferido (descontado R$ 5 de reserva): R$ {valor_transferir:.2f}\n")
                    f.write(f" -> Vendas locais afetadas/seladas: {vendas_afetadas}\n")
                    f.write("-" * 50 + "\n")
            except Exception as e:
                logging.error(f"[WORKER SAAS] Falha ao escrever log de auditoria para {nome_loja}: {e}")
            return True
        else:
            logging.error(f"Sweep {nome_loja}: ERRO na API de Saque Efí -> {erro}")
            return False
    except Exception as e:
        logging.error(f"[WORKER SAAS] Erro geral nao tratado no processamento do sweep da empresa {nome_loja}: {e}")
        return False

async def realizar_sweep_e_fechamento_timezones():
    """Rotina principal que avalia dinamicamente os timezones de cada cliente e executa fechamento + sweep."""
    logging.info("Iniciando varredura periodica de fusos horários das subcontas...")
    try:
        empresas_ativas = obter_empresas_ativas()
    except Exception as e:
        logging.error(f"[WORKER SAAS] Erro ao carregar empresas ativas do banco: {e}")
        return

    for emp in empresas_ativas:
        try:
            cnpj = emp[0]
            email = emp[1]
            email_cobranca = emp[2]
            nome_loja = emp[4]
            
            # Suporta tuplas legadas de testes
            timezone = emp[5] if len(emp) > 5 else "America/Sao_Paulo"
            horario_fechamento = emp[6] if len(emp) > 6 else "22:00"

            if not timezone:
                timezone = "America/Sao_Paulo"
            if not horario_fechamento:
                horario_fechamento = "22:00"

            # 1. Calcula a hora atual exata no fuso horário do cliente
            try:
                tz = ZoneInfo(timezone)
                local_dt = datetime.now(tz)
                local_date_str = local_dt.strftime("%Y-%m-%d")
                local_time_str = local_dt.strftime("%H:%M")
            except Exception as e:
                logging.error(f"[WORKER SAAS] Timezone invalido '{timezone}' para a empresa {nome_loja}: {e}")
                continue

            # 2. Avalia se a hora local atual é igual ou superior ao fechamento configurado
            if local_time_str >= horario_fechamento:
                # 3. Garante idempotência robusta: impede dupla execução no mesmo dia
                try:
                    ja_executado = verificar_fechamento_executado(cnpj, local_date_str)
                except Exception as e:
                    logging.error(f"[WORKER SAAS] Falha ao consultar idempotencia de fechamento para {nome_loja}: {e}")
                    continue

                if ja_executado:
                    continue

                logging.info(f"CNPJ {cnpj} ({nome_loja}) atingiu o horario de fechamento ({horario_fechamento}). Iniciando sweep/fechamento...")

                # --- 3.1. Envio de e-mail de fechamento diário ---
                destinatario = email_cobranca if email_cobranca else email
                if destinatario and isinstance(destinatario, str) and "@" in destinatario:
                    logging.info(f"Processando fechamento diario para {nome_loja} ({cnpj})...")
                    try:
                        conteudo_csv = gerar_csv_diario(cnpj, local_date_str)
                        if conteudo_csv:
                            disparar_email_fechamento(destinatario, nome_loja, local_date_str, conteudo_csv)
                        else:
                            logging.info(f"Nenhum dado financeiro para enviar no fechamento de {nome_loja} ({cnpj}).")
                    except Exception as e:
                        logging.error(f"[WORKER SAAS] Falha na geracao/envio do fechamento de {nome_loja}: {e}")
                else:
                    logging.warning(f"Empresa {nome_loja} ({cnpj}) nao possui e-mail valido configurado.")

                # --- 3.2. Execução do sweep de saldo bancário ---
                sucesso_sweep = False
                try:
                    sucesso_sweep = await processar_sweep_bancario_empresa(cnpj, nome_loja)
                except Exception as e:
                    logging.error(f"Erro não tratado no sweep da loja {nome_loja}: {e}")
                    sucesso_sweep = False

                # --- 3.3. Registra execução com sucesso no banco para idempotência ---
                if sucesso_sweep:
                    try:
                        registrar_fechamento_executado(cnpj, local_date_str, 'concluido')
                        logging.info(f"[{nome_loja}] Fechamento cravado com sucesso no banco.")
                    except Exception as e:
                        logging.error(f"Falha ao registrar idempotência para {nome_loja}: {e}")
                else:
                    logging.warning(f"[{nome_loja}] Sweep falhou. O fechamento NÃO foi registrado e será retentado no próximo ciclo.")

        except Exception as e:
            logging.error(f"[WORKER SAAS] Erro geral ao processar empresa {emp}: {e}")

async def realizar_sweep_noturno():
    """Wrapper retrocompativel exigido por modulos legados e testes antigos."""
    await realizar_sweep_e_fechamento_timezones()

# ==============================================================================
# AGENDADOR DO LINUX/WINDOWS
# ==============================================================================
if __name__ == "__main__":
    print("---> ROBO WORKER INICIADO: AGUARDANDO INSTRUCOES...")
    
    # Executa uma rodada inicial imediata para autoverificação
    try:
        asyncio.run(realizar_sweep_e_fechamento_timezones())
    except Exception as e:
        logging.error(f"[WORKER SAAS] Erro na autoverificacao inicial do loop: {e}")

    print("---> ROBO WORKER INICIADO: MODO ANCORAGEM 30 MINUTOS...")
    
    while True:
        try:
            asyncio.run(realizar_sweep_e_fechamento_timezones())
        except Exception as e:
            logging.error(f"[WORKER SAAS] Erro no orquestrador: {e}")
            
        # --- A MATEMÁTICA DA ANCORAGEM ---
        agora = datetime.now()
        
        # Quantos minutos se passaram desde a última hora cheia (ex: se for 18:11, passou 11. Se for 18:45, passou 45)
        minutos_passados = agora.minute
        
        # Define o próximo marco. Se passou de 30, o marco é a próxima hora (60). Se for antes, o marco é 30.
        proximo_marco_minutos = 30 if minutos_passados < 30 else 60
        
        # Calcula quantos segundos faltam até o marco
        segundos_para_dormir = (proximo_marco_minutos - minutos_passados) * 60 - agora.second
        
        logging.info(f"[ORQUESTRADOR] Dormindo por {segundos_para_dormir} segundos até a próxima marca de 30 min.")
        time.sleep(segundos_para_dormir)
