import sqlite3
import time
from database import obter_conexao, inicializar_banco
from robo_nuvem import realizar_sweep_noturno
from motor_bancos import MotorDePagamentos

print("=== INICIANDO TESTE DO SWEEP DIÁRIO (ROBÔ DE RECONCILIAÇÃO) ===")

# 1. Garante que o banco existe e as tabelas com a Semente estão criadas
print("1. Verificando/Criando Banco de Dados...")
inicializar_banco()

# 2. Configurando o MOCK do sweep
print("2. Injetando dados de teste (Chaves PIX e Vendas)...")
conn = obter_conexao()
cursor = conn.cursor()

# Atualiza a empresa de teste para estar pronta pro SWEEP
cursor.execute('''
    UPDATE empresas 
    SET provedor_pagamento = 'EFI',
        chave_pix_efi = 'chave_de_recebimento@efi.com',
        chave_pix_banco = 'chave_do_lojista@banco.com'
    WHERE cnpj = '46929547000177'
''')

# MOCKAMOS O VALOR DA CHAVE DE API DA EFI ===================================
# Monkeypatch no Motor de Banco apenas para o Teste
def mock_consultar_saldo():
    return 150.0, None

def mock_disparar_sweep(chave_pagador, chave_destino, valor_reais, id_envio):
    print(f"   [MOCK-EFI] Simulando envio da API Pix: R$ {valor_reais} de {chave_pagador} para {chave_destino}")
    return True, "Mock Concluido"

MotorDePagamentos.consultar_saldo_efi = mock_consultar_saldo
MotorDePagamentos.disparar_sweep_efi = mock_disparar_sweep
# ===========================================================================

# Inserindo vendas falsas para gerar saldo_local (3 * 50 = 150.00)
for i in range(3):
    txid_falso = f"tx_teste_{int(time.time())}_{i}"
    cursor.execute('''
        INSERT OR IGNORE INTO vendas (txid, cnpj, terminal_id, valor_esperado, status, data_hora)
        VALUES (?, '46929547000177', '46929547000177_CAIXA_01', 50.00, 'concluida', datetime('now'))
    ''', (txid_falso,))

conn.commit()
conn.close()

# 3. Dispara o SWEEP DIÁRIO Manualmente
print(f"3. Disparando Sweep Noturno!")
print("   - Serão verificadas as empresas aptas para sweep.")
print("   - Ele vai comparar o saldo da Efí (Mockado em R$ 150) com as vendas de hoje inseridas acima (150 reais).\n")

realizar_sweep_noturno()

print("\n=== TESTE CONCLUÍDO ===")
