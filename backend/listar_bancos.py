import os
import requests
from dotenv import load_dotenv

load_dotenv()

EFI_CLIENT_ID = os.getenv("EFI_CLIENT_ID")
EFI_CLIENT_SECRET = os.getenv("EFI_CLIENT_SECRET")
EFI_CERTIFICADO_PEM = os.getenv("EFI_CERTIFICADO_PEM")
EFI_URL_BASE = "https://openfinance.api.efipay.com.br"

def listar_participantes_sandbox():
    print("[!] 1. Obtendo token...")
    url_auth = f"{EFI_URL_BASE}/v1/oauth/token"
    auth = (EFI_CLIENT_ID, EFI_CLIENT_SECRET)
    
    # O seu token usará os escopos que você marcou no painel web da Efí
    payload_token = {"grant_type": "client_credentials"}
    res_token = requests.post(url_auth, auth=auth, json=payload_token, cert=EFI_CERTIFICADO_PEM)
    
    if res_token.status_code != 200:
        print(f"[X] Erro ao obter token: {res_token.text}")
        return
        
    token = res_token.json().get("access_token")
    
    print("[!] 2. Consultando o diretório de participantes do Sandbox...")
    url_participantes = f"{EFI_URL_BASE}/v1/participantes"
    headers = {"Authorization": f"Bearer {token}"}
    
    res = requests.get(url_participantes, headers=headers, cert=EFI_CERTIFICADO_PEM)
    
    if res.status_code == 200:
        participantes = res.json().get("participantes", [])
        print(f"\n[+] SUCESSO! O Banco Central do Sandbox retornou {len(participantes)} instituições:\n")
        print("-" * 60)
        
        for p in participantes:
            nome = p.get('nome', 'Sem Nome')
            identificador = p.get('identificador', 'Sem ID')
            ispb = p.get('ispb', 'Sem ISPB')
            
            print(f"Nome do Banco : {nome}")
            print(f"ISPB (Bacen)  : {ispb}")
            print(f"ID do Payload : {identificador}")
            print("-" * 60)
    else:
        print(f"[X] A Efí recusou a listagem: {res.status_code} - {res.text}")

if __name__ == '__main__':
    listar_participantes_sandbox()