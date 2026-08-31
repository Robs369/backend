import requests
import base64
import os
from dotenv import load_dotenv

load_dotenv()

# Configurações
import requests
import base64
import os
from dotenv import load_dotenv

load_dotenv()

MODO_PRODUCAO = os.getenv("MODO_PRODUCAO", "False").lower() in ("true", "1", "t")

if MODO_PRODUCAO:
    CLIENT_ID = os.getenv("EFI_CLIENT_ID_PROD")
    CLIENT_SECRET = os.getenv("EFI_CLIENT_SECRET_PROD")
    CERT_PEM = os.getenv("EFI_CERTIFICADO_PEM_PROD")
    CHAVE_PIX = os.getenv("EFI_CHAVE_PIX_PROD")
    URL_BASE = "https://pix.api.efipay.com.br"
else:
    CLIENT_ID = os.getenv("EFI_CLIENT_ID_HOMOLOG")
    CLIENT_SECRET = os.getenv("EFI_CLIENT_SECRET_HOMOLOG")
    CERT_PEM = os.getenv("EFI_CERTIFICADO_PEM_HOMOLOG")
    CHAVE_PIX = os.getenv("EFI_CHAVE_PIX_HOMOLOG")
    URL_BASE = "https://pix-h.api.efipay.com.br"

WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET")
MINHA_URL_WEBHOOK = f"https://api.lienstech.com.br/webhook?hmac={WEBHOOK_SECRET}"

def registrar():
    # 1. Obter Token
    auth = base64.b64encode(f"{CLIENT_ID}:{CLIENT_SECRET}".encode()).decode()
    res_auth = requests.post(f"{URL_BASE}/oauth/token", 
                             headers={"Authorization": f"Basic {auth}", "Content-Type": "application/json"},
                             json={"grant_type": "client_credentials"}, cert=CERT_PEM)
    
    token = res_auth.json().get("access_token")
    
    # 2. Registrar Webhook com Skip-mTLS
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
        "x-skip-mtls-checking": "true" # O segredo está aqui!
    }
    payload = {"webhookUrl": MINHA_URL_WEBHOOK}
    
    res = requests.put(f"{URL_BASE}/v2/webhook/{CHAVE_PIX}", headers=headers, json=payload, cert=CERT_PEM)
    
    if res.status_code in [200, 201]:
        print("✅ SUCESSO ABSOLUTO: O webhook foi aceito pela Efí!")
        print(f"Resposta do Banco: {res.text}")
    else:
        print(f"❌ FALHA REAL. Código: {res.status_code}")
        print(f"Motivo: {res.text}")

if __name__ == "__main__":
    registrar()