import os
import requests
import time
import uuid
from flask import Flask, request, jsonify, render_template_string
from dotenv import load_dotenv

load_dotenv()

# ==============================================================================
# IMPORTANDO O SEU MOTOR DE BANCOS
# ==============================================================================
from motor_bancos import MotorDePagamentos, EFI_CERTIFICADO_PEM

EFI_CLIENT_ID = os.getenv("EFI_CLIENT_ID")
EFI_CLIENT_SECRET = os.getenv("EFI_CLIENT_SECRET")
EFI_URL_BASE = "https://openfinance.api.efipay.com.br" 

app = Flask(__name__)

# =========================================================================
# FUNÇÃO PARA OBTER O TOKEN DE OPEN FINANCE
# =========================================================================
def obter_token_open_finance():
    url = f"{EFI_URL_BASE}/v1/oauth/token"
    auth = (EFI_CLIENT_ID, EFI_CLIENT_SECRET)
    payload = {"grant_type": "client_credentials"}
    try:
        res = requests.post(url, auth=auth, json=payload, cert=EFI_CERTIFICADO_PEM)
        if res.status_code == 200:
            return res.json().get("access_token")
    except Exception as e:
        print(f"[X] Erro Token OPB: {e}")
    return None

# =========================================================================
# HTML DO CELULAR (UX Melhorada com Texto e Teclado Normal)
# =========================================================================
PAGINA_HTML = """
<!DOCTYPE html>
<html lang="pt-BR">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Pagamento Rápido</title>
    <style>
        body { background-color: #121212; color: #ffffff; display: flex; flex-direction: column; align-items: center; justify-content: center; height: 100vh; font-family: Arial; text-align: center; margin: 0;}
        
        .aviso-seguranca { font-size: 0.9rem; color: #888; margin-bottom: 15px; max-width: 85%; line-height: 1.4; }
        .input-cpf { padding: 15px; font-size: 1.2rem; border-radius: 8px; border: 1px solid #333; background-color: #222; color: white; width: 85%; max-width: 320px; margin-bottom: 25px; text-align: center;}
        .input-cpf:focus { outline: none; border-color: #FF7A00; }
        
        .botao { color: white; border: none; padding: 18px 20px; font-size: 1.3rem; border-radius: 12px; cursor: pointer; width: 85%; max-width: 350px; font-weight: bold; margin-bottom: 20px; box-shadow: 0 4px 15px rgba(0,0,0,0.3); transition: transform 0.1s;}
        .botao:active { transform: scale(0.98); }
        .btn-inter { background-color: #FF7A00; }
        
        #loading { display: none; margin-top: 20px; font-size: 1.2rem; color: #888; }
        #form-container { display: flex; flex-direction: column; align-items: center; width: 100%; }
    </style>
</head>
<body>
    <h1>Mercadinho do Zé</h1>
    <p style="color: #bbb; margin-bottom: 10px; font-size: 1.5rem; font-weight: bold;">R$ 10,00</p>

    <div id="form-container">
        <p class="aviso-seguranca" id="mensagem_boas_vindas">Insira seu CPF para ativar o pagamento App-to-App ⚡</p>
        
        <input type="text" id="cpf_cliente" class="input-cpf" placeholder="Seu CPF">

        <button class="botao btn-inter" onclick="pagar('INTER')">Pagar com Inter</button>
        <button class="botao btn-nubank" onclick="pagar('NUBANK')">Pagar com Nubank</button>
    </div>

    <div id="loading">Integrando ambiente seguro...</div>

    <script>
        // 1. ASSIM QUE A TELA ABRE: Verifica se já conhecemos esse cliente
        window.onload = function() {
            const cpfSalvo = localStorage.getItem('meu_cpf_expresso');
            if (cpfSalvo) {
                // Se já tem CPF salvo, preenche o campo automaticamente
                document.getElementById('cpf_cliente').value = cpfSalvo;
                document.getElementById('mensagem_boas_vindas').innerHTML = "Bem-vindo de volta! Seu CPF já está pronto ⚡";
                // UX Extra: Muda a cor da borda pra verde indicando sucesso
                document.getElementById('cpf_cliente').style.borderColor = "#4CAF50";
            }
        };

        async function pagar(banco) {
            let cpfCru = document.getElementById('cpf_cliente').value;
            let cpfLimpo = cpfCru.replace(/\D/g, '');

            if (cpfLimpo.length !== 11) {
                alert("Por favor, digite um CPF válido com 11 números.");
                return;
            }

            // 2. O PULO DO GATO: Salva o CPF na memória do celular do cliente para a próxima compra!
            localStorage.setItem('meu_cpf_expresso', cpfLimpo);

            document.getElementById('form-container').style.display = 'none';
            document.getElementById('loading').style.display = 'block';

            try {
                const resposta = await fetch('/gerar_link_itp', {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ banco: banco, cpf: cpfLimpo }) 
                });

                const dados = await resposta.json();

                if (dados.link_oficial) {
                    window.location.href = dados.link_oficial;
                } else {
                    alert("Ops! O banco recursou a abertura automática.");
                    location.reload();
                }
            } catch (erro) {
                alert("Erro de conexão.");
                location.reload();
            }
        }
    </script>
</body>
</html>
"""

@app.route('/')
def index():
    return render_template_string(PAGINA_HTML)

@app.route('/gerar_link_itp', methods=['POST'])
def gerar_link():
    dados = request.json
    banco_escolhido = dados.get("banco")
    cpf_recebido = dados.get("cpf") 
    
    print(f"\n[!] 1. Celular solicitou pagamento: {banco_escolhido} | CPF Limpo: {cpf_recebido}")

    if not cpf_recebido or len(cpf_recebido) != 11:
        return jsonify({"erro": "CPF Inválido"}), 400

    # =========================================================================
    # PASSO A: MOTOR GERA A COBRANÇA
    # =========================================================================
    print("[!] 2. Chamando seu motor_bancos.py para gerar a dívida...")
    txid_venda = uuid.uuid4().hex
    
    copia_e_cola, erro_banco, _ = MotorDePagamentos._efi(1.00, txid_venda)
    
    if not copia_e_cola:
        print(f"[X] Motor falhou: {erro_banco}")
        return jsonify({"erro": "Falha na geração do QR Code Base"}), 500
        
    # =========================================================================
    # PASSO B: OPEN FINANCE ENVELOPA
    # =========================================================================
    token = obter_token_open_finance()
    if not token:
        return jsonify({"erro": "Falha OPB"}), 500
        
    ids_participantes = {
        "NUBANK": "9326f9b2-ae57-42c4-a0d9-acc4ba434696",
        "ITAU": "9326f9b2-ae57-42c4-a0d9-acc4ba434696",  
        "INTER": "d7e27a98-ef6c-4b79-b2d8-c2527eba8d84"   
    }
    id_banco = ids_participantes.get(banco_escolhido)

    url_pix = f"{EFI_URL_BASE}/v1/pagamentos/pix"
    from motor_bancos import EFI_CHAVE_PIX 
    
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
        "x-idempotency-key": str(uuid.uuid4())
    }
    
    payload = {
        "pagador": {
            "idParticipante": id_banco,
            "cpf": cpf_recebido 
        },
        "pagamento": {
            "valor": "1.00", 
            "qrCode": copia_e_cola
        }
    }
    
    print("[!] 3. Solicitando Link App-to-App...")
    try:
        res = requests.post(url_pix, headers=headers, json=payload, cert=EFI_CERTIFICADO_PEM)
        if res.status_code == 200:
            link_real = res.json().get("redirectURI")
            print(f"[!] 4. BINGO! Redirecionando cliente para o banco...")
            return jsonify({"link_oficial": link_real})
        else:
            print(f"[X] Recusado: {res.status_code} - {res.text}")
            return jsonify({"erro": "Banco indisponível ou CPF divergente"}), 400
    except Exception as e:
        print(f"[X] Erro de Rede: {e}")
        return jsonify({"erro": "Erro OPB"}), 500

if __name__ == '__main__':
    print("--> PDV AUTOATENDIMENTO OPB: INICIADO")
    app.run(host='0.0.0.0', port=5000)