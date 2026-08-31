import os
import requests
from dotenv import load_dotenv

load_dotenv()

EFI_CLIENT_ID = os.getenv("EFI_CLIENT_ID")
EFI_CLIENT_SECRET = os.getenv("EFI_CLIENT_SECRET")
EFI_CERTIFICADO_PEM = os.getenv("EFI_CERTIFICADO_PEM")
EFI_URL_BASE = "https://openfinance.api.efipay.com.br"

def gravar_configuracao_api():
    print("[!] 1. Obtendo token...")
    url_auth = f"{EFI_URL_BASE}/v1/oauth/token"
    auth = (EFI_CLIENT_ID, EFI_CLIENT_SECRET)
    
    # Voltamos ao padrão simples. A permissão agora vem do que você configurou no painel.
    payload_token = {
        "grant_type": "client_credentials"
    }
    
    res_token = requests.post(url_auth, auth=auth, json=payload_token, cert=EFI_CERTIFICADO_PEM)
    
    if res_token.status_code != 200:
        print(f"[X] Erro ao obter token: {res_token.text}")
        return
        
    token = res_token.json().get("access_token")
    
    print("[!] 2. Injetando a Configuração de Redirecionamento na Efí (Modo HMAC)...")
    url_config = f"{EFI_URL_BASE}/v1/config"
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json"
    }
    
    # Mantemos o "hmac", que é o pulo do gato para o Netlify não barrar a checagem
    # AJUSTE: Adicionando a chave 'hash' exigida pelo método HMAC
    payload = {
        "redirectURL": "https://zewebpix.netlify.app", 
        "webhookURL": "https://webhook.site/08e77d73-b213-475f-94d2-eac3f0582a79", # Ex: https://webhook.site/1234abcd-5678...
        "webhookSecurity": {
            "type": "hmac",
            "hash": "abc123def567ghi" # Formato alfanumérico minúsculo validado pela doc
        },
        "processPayment": "async"
    }
    
    res = requests.put(url_config, headers=headers, json=payload, cert=EFI_CERTIFICADO_PEM)
    
    print(f"Status da Efí: {res.status_code}")
    print(f"Resposta da Efí: {res.text}")
    
    if res.status_code in [200, 201]:
        print("\n[+] SUCESSO! Configuração gravada. Agora seu Pix vai gerar o link!")

if __name__ == '__main__':
    gravar_configuracao_api()