import requests
import sqlite3
import json
import logging
import os
import time
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# Configurar logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    filename='etl_log.log'
)

# Função para configurar sessão com retries
def create_session():
    session = requests.Session()
    retries = Retry(total=5, backoff_factor=2, status_forcelist=[429, 500, 502, 503, 504])
    session.mount('http://', HTTPAdapter(max_retries=retries))
    return session

# Função para coletar dados da API
def collect_data(country=None):
    url = "http://universities.hipolabs.com/search"
    if country:
        url += f"?country={country}"
    logging.info(f"Coletando dados da URL: {url}")
    cache_file = f"cache_{country or 'all'}.json"
    
    # Verificar se há cache local
    if os.path.exists(cache_file):
        logging.info(f"Carregando dados do cache: {cache_file}")
        with open(cache_file, 'r', encoding='utf-8') as f:
            return json.load(f)
    
    try:
        session = create_session()
        response = session.get(url, stream=True, timeout=60)
        response.raise_for_status()
        data = []
        for chunk in response.iter_content(chunk_size=16384, decode_unicode=True):
            if chunk:
                data.append(chunk)
        raw_data = ''.join(data)
        try:
            parsed_data = json.loads(raw_data)
            # Salvar no cache
            with open(cache_file, 'w', encoding='utf-8') as f:
                json.dump(parsed_data, f)
            logging.info(f"Dados salvos no cache: {cache_file}")
            return parsed_data
        except json.JSONDecodeError as e:
            logging.error(f"Erro ao decodificar JSON: {e}. Dados brutos: {raw_data[:1000]}...")
            raise
    except requests.exceptions.RequestException as e:
        logging.error(f"Erro ao acessar a API: {e}")
        raise

# Função para obter lista de países
def get_countries():
    cache_file = 'countries.json'
    if os.path.exists(cache_file):
        logging.info(f"Carregando países do cache: {cache_file}")
        with open(cache_file, 'r', encoding='utf-8') as f:
            return json.load(f)
    
    try:
        # Tentar obter um país para extrair lista de países
        data = collect_data(country='Brazil')  # Usar um país pequeno para teste
        countries = sorted(set(uni.get('country', '') for uni in data if uni.get('country')))
        with open(cache_file, 'w', encoding='utf-8') as f:
            json.dump(countries, f)
        logging.info(f"Países salvos no cache: {len(countries)} países")
        return countries
    except Exception as e:
        logging.warning(f"Falha ao obter lista de países: {e}. Usando lista padrão.")
        return ['Brazil', 'United States', 'United Kingdom', 'Canada', 'Australia']

# Função para tratar os dados
def process_data(data):
    processed = []
    for uni in data:
        try:
            domains = ','.join(uni.get('domains', [])) or ''
            web_pages = ','.join(uni.get('web_pages', [])) or ''
            state_province = uni.get('state-province') or ''
            processed.append({
                'name': uni.get('name', ''),
                'country': uni.get('country', ''),
                'alpha_two_code': uni.get('alpha_two_code', ''),
                'state_province': state_province,
                'domains': domains,
                'web_pages': web_pages
            })
        except Exception as e:
            logging.warning(f"Erro ao processar registro {uni.get('name', 'desconhecido')}: {e}")
            continue
    logging.info(f"Processados {len(processed)} registros.")
    return processed

# Função para criar o banco e a tabela
def create_database():
    try:
        conn = sqlite3.connect('universities.db')
        cursor = conn.cursor()
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS universities (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                country TEXT NOT NULL,
                alpha_two_code TEXT NOT NULL,
                state_province TEXT,
                domains TEXT,
                web_pages TEXT
            )
        ''')
        conn.commit()
        logging.info("Banco de dados e tabela criados com sucesso.")
        return conn
    except sqlite3.Error as e:
        logging.error(f"Erro ao criar banco de dados: {e}")
        raise

# Função para inserir dados no banco
def load_data(conn, processed_data):
    try:
        cursor = conn.cursor()
        cursor.executemany('''
            INSERT OR IGNORE INTO universities (name, country, alpha_two_code, state_province, domains, web_pages)
            VALUES (?, ?, ?, ?, ?, ?)
        ''', [(uni['name'], uni['country'], uni['alpha_two_code'], uni['state_province'], uni['domains'], uni['web_pages']) for uni in processed_data])
        conn.commit()
        logging.info(f"Inseridos {len(processed_data)} registros no banco.")
    except sqlite3.Error as e:
        logging.error(f"Erro ao inserir dados no banco: {e}")
        raise

# Processo ETL principal
def etl_process():
    try:
        logging.info("Iniciando processo ETL.")
        conn = create_database()
        countries = get_countries()
        
        for country in countries:
            try:
                logging.info(f"Carregando dados para o país: {country}")
                data = collect_data(country=country)
                processed_data = process_data(data)
                load_data(conn, processed_data)
                time.sleep(2)  # Aumentar pausa para evitar sobrecarga
            except Exception as e:
                logging.error(f"Erro ao processar país {country}: {e}")
                continue
        
        conn.close()
        logging.info("ETL concluído com sucesso.")
    except Exception as e:
        logging.error(f"Erro no processo ETL: {e}")
        raise

# Função para executar consultas de demonstração
def run_queries():
    try:
        conn = sqlite3.connect('universities.db')
        cursor = conn.cursor()

        print("\nTotal de universidades por país (top 5):")
        cursor.execute('''
            SELECT country, COUNT(*) AS total_universities
            FROM universities
            GROUP BY country
            ORDER BY total_universities DESC
            LIMIT 5;
        ''')
        for row in cursor.fetchall():
            print(f"País: {row[0]}, Total: {row[1]}")

        print("\nUniversidades no Brasil (primeiras 5):")
        cursor.execute('''
            SELECT name, state_province
            FROM universities
            WHERE country = 'Brazil'
            LIMIT 5;
        ''')
        for row in cursor.fetchall():
            print(f"Universidade: {row[0]}, Estado: {row[1] or 'N/A'}")

        print("\nUniversidades com 'Technology' no nome (primeiras 5):")
        cursor.execute('''
            SELECT name, country
            FROM universities
            WHERE name LIKE '%Technology%'
            LIMIT 5;
        ''')
        for row in cursor.fetchall():
            print(f"Universidade: {row[0]}, País: {row[1]}")

        conn.close()
    except sqlite3.Error as e:
        logging.error(f"Erro ao executar consultas: {e}")
        raise

# Executar o processo
if __name__ == "__main__":
    try:
        etl_process()
        run_queries()
    except Exception as e:
        print(f"Erro durante a execução: {e}")