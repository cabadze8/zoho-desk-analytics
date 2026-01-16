import requests
import sys
from typing import Optional, List, Dict
import json
import time
import pandas as pd
import io
from datetime import date
import os
import numpy

from typing import Dict, Any
from sqlalchemy import String, Integer

from sqlalchemy import create_engine, text as sqltext
from sqlalchemy.exc import OperationalError
from sqlalchemy import Integer, String, DateTime
from dotenv import load_dotenv

load_dotenv()

TOKEN_LINK = "https://accounts.zoho.com/oauth/v2/token"
DESK_API_URL = "https://desk.zoho.com/api/v1"

CONFIG_FILE = 'config.json'
TOKENS_FILE = 'tokens.json'
PAGE_SIZE = 100
current_token: Optional[str] = None
DETAIL_FETCH_DELAY = 0.3
DB_URL = os.getenv('DATABASE_URL')
TABLE = 'zoho_reports'

def load_json(filename: str) -> dict:
    try:
        with open(filename, 'r', encoding='utf-8') as f:
            return json.load(f)
    except FileNotFoundError:
        print(f"could not find file named {filename}")
        return {}
    except json.JSONDecodeError:
        print(f"cound not decode file named {filename}")
        return {}
    except Exception as e:
        print(f"could not read file named {filename}: {e}")
        return {}

def save_json(filename: str, data: dict):
    try:
        with open(filename, 'w', encoding='utf-8') as f:
            json.dump(data, f, indent=4, ensure_ascii=False)
    except IOError as e:
        print(f"could not save file: {e}")

def get_new_access_token():
    global current_token
    print("loading token <->...")
    config = load_json(CONFIG_FILE)
    tokens = load_json(TOKENS_FILE)
    client_id = config.get('client_id')
    client_secret = config.get('client_secret')
    refresh_token = tokens.get('refresh_token')

    if not all([client_id, client_secret, refresh_token]):
        print("could not find one of these: client_id, client_secret or refresh_token.")
        return None

    payload = {
        'grant_type': 'refresh_token',
        'client_id': client_id,
        'client_secret': client_secret,
        'refresh_token': refresh_token
    }
    try:
        response = requests.post(TOKEN_LINK, data=payload, timeout=30)
        response.raise_for_status()
        token_data = response.json()
        if 'access_token' in token_data:
            new_access_token = token_data['access_token']
            tokens['access_token'] = new_access_token
            save_json(TOKENS_FILE, tokens)
            current_token = new_access_token
            print("Token file successfully updated")
            return new_access_token
        else:
            print(f"Error while refreshing token: {token_data.get('error', 'unknown error')}")
            if 'error_description' in token_data:
                print(f"error details: {token_data['error_description']}")
            return None
    except requests.exceptions.RequestException as e:
        print(f'request error: {e}')
        return None

def get_reports_via_api(report_number, token):
    report_link = f"https://desk.zoho.com/api/v1/reports/{report_number}/export?format=csv"
    config = load_json(CONFIG_FILE)
    org_id = config.get('org_id')
    if not org_id:
        print("error: there is not org_id in config.json")
        return None

    headers = {
        'Authorization': f"Zoho-oauthtoken {token}",
        'orgId': org_id,
    }

    print(f"trying to fetch report {report_number}")
    try:
        response = requests.get(report_link, headers=headers, timeout=60)
        response.raise_for_status()
        report_data = response.text
        print(report_data.splitlines()[:4])
        return report_data
    except requests.exceptions.RequestException as e:
        print(f"Error while fetching Reports: {e}")
        return None
    except Exception as e:
        print(f"general error {e}")
        return None

def save_or_merge_to_csv(new_df: pd.DataFrame, output_filename: str, output_delimiter: str = ';'):
    MERGE_KEY = 'Ticket Id'
    if MERGE_KEY not in new_df.columns:
        print(f"[Error]: Dataframe missing column named {MERGE_KEY}")
        return
    new_df[MERGE_KEY] = new_df[MERGE_KEY].astype(str)
    final_df_to_save = new_df

    if os.path.exists(output_filename):
        print(f"file {output_filename} exists. loading for merge..")
        try:
            existing_df = pd.read_csv(
                output_filename,
                sep=output_delimiter,
                encoding='utf-8',
                dtype={MERGE_KEY: str}
            )
            combined_df = pd.concat([existing_df, final_df_to_save], ignore_index=True)
            final_df = combined_df.drop_duplicates(subset=[MERGE_KEY], keep='last')
            print(f"[MERGE SUCCESS] new total rows: {len(final_df)}")
        except Exception as e:
            print(f"[SAVE ERROR]: Could not read/merge existing file: {e}. Saving new data only.")
            final_df = final_df_to_save
    else:
        print(f"[SAVE] File {output_filename} does not exist. Saving as new.")
        final_df = final_df_to_save

    try:
        final_df.to_csv(output_filename, index=False, encoding='utf-8', sep=output_delimiter)
        print(f"[SAVE SUCCESS] Data saved to {output_filename}")
    except Exception as e:
        print(f"[SAVE ERROR] General error while saving CSV file: {e}")

import os, io
import pandas as pd
from sqlalchemy import create_engine, text as sqltext, Integer, String, DateTime

RAW_DIR = "raw_reports"
os.makedirs(RAW_DIR, exist_ok=True)

def save_raw_report(report_id: str, data: str):
    path = os.path.join(RAW_DIR, f"report_{report_id}.csv")
    with open(path, "w", encoding="utf-8") as f:
        f.write(data or "")
    print(f"[RAW] saved -> {path}")

def process_reports_to_df(data: str, input_delimiter: str = ','):
    if not data:
        print("[PARSE] empty payload")
        return None
    try:
        text = data.replace('\r\n', '\n').replace('\r', '\n').replace('\ufeff', '')
        lines = [ln.strip() for ln in text.split('\n')]

        header_prefix = "Created By (Ticket),Created Time (Ticket)"
        hdr_idx = next((i for i, ln in enumerate(lines) if ln.startswith(header_prefix)), None)
        if hdr_idx is None:
            print("[PARSE] header not found")
            return None

        sliced = "\n".join(lines[hdr_idx:])
        csv_io = io.StringIO(sliced)

        df = pd.read_csv(
            csv_io,
            sep=input_delimiter,
            engine="python",
            dtype={"Ticket Id": str},
            quoting=0,           
            keep_default_na=True
        )
        df.columns = [c.strip().replace('\ufeff', '') for c in df.columns]

        if 'Ticket Id' not in df.columns:
            print("[PARSE] 'Ticket Id' column missing ->", df.columns.tolist())
            return None

        before = len(df)
        df = df.dropna(how="all")
        df['Ticket Id'] = df['Ticket Id'].astype(str).str.strip()
        df = df[df['Ticket Id'].ne('')]
        after = len(df)

        print(f"[PARSE] rows {before} -> {after}")
        return df if after > 0 else None

    except Exception as e:
        print(f"[PARSE] error: {e}")
        return None

def create_table_if_needed(force_recreate: bool = False):
    if not DB_URL:
        print("[DB ERROR] DATABASE_URL is not set")
        return False
    try:
        engine = create_engine(DB_URL)
        with engine.begin() as conn:
            if force_recreate:
                conn.execute(sqltext(f'DROP TABLE IF EXISTS "{TABLE}";'))
                print(f"[DB ACTION] dropped '{TABLE}'")
            ddl = f"""
            CREATE TABLE IF NOT EXISTS "{TABLE}" (
                "Created By (Ticket)"                       VARCHAR(255),
                "Created Time (Ticket)"                     TIMESTAMP,
                "Agent Responded Time"                      TIMESTAMP,
                "First Response Time in Business Hours"     VARCHAR(50),
                "Ticket Owner"                              VARCHAR(255),
                "Ticket Closed Time"                        TIMESTAMP,
                "Resolution Time in Business Hours"         VARCHAR(50),
                "Status (Ticket)"                           VARCHAR(50),
                "Channel"                                   VARCHAR(50),
                "Ticket Id"                                 VARCHAR(50) PRIMARY KEY,
                "Happiness Rating"                          VARCHAR(50),
                "SLA Violation Type"                        VARCHAR(100),
                "თემატიკა"                                  VARCHAR(255),
                "FRT"                                       VARCHAR(50),
                "კატეგორია."                                VARCHAR(255),
                "Number of Outgoing"                        INTEGER,
                "Number of Responses"                       INTEGER
            );"""
            conn.execute(sqltext(ddl))
        print(f"[DB SUCCESS] ensured '{TABLE}'")
        return True
    except Exception as e:
        print(f"[DB ERROR] {e}")
        return False

def export_reports_to_db(filepath: str = 'zoho_combined_reports.csv'):
    if not create_table_if_needed(force_recreate=True):
        print("[EXPORT] abort: table create failed")
        return
    if not DB_URL or not os.path.exists(filepath):
        print("[EXPORT] abort: missing DB_URL or file")
        return

    sql_target_cols = [
        "Created By (Ticket)", "Created Time (Ticket)", "Agent Responded Time",
        "First Response Time in Business Hours", "Ticket Owner", "Ticket Closed Time",
        "Resolution Time in Business Hours", "Status (Ticket)", "Channel",
        "Ticket Id", "Happiness Rating", "SLA Violation Type", "თემატიკა",
        "FRT", "კატეგორია.", "Number of Outgoing", "Number of Responses"
    ]

    try:
        df = pd.read_csv(filepath, sep=';', encoding='utf-8', dtype={'Ticket Id': str}, engine="python")
        df.columns = [c.strip().replace('\ufeff', '') for c in df.columns]

        if len(df.columns) != len(sql_target_cols):
            print(f"[EXPORT] abort: CSV cols={len(df.columns)} expected={len(sql_target_cols)}")
            print("[EXPORT] columns in CSV:", df.columns.tolist())
            return

        df.rename(columns=dict(zip(list(df.columns), sql_target_cols)), inplace=True)

        print("[EXPORT] CSV total rows:", len(df))
        if len(df) == 0:
            print("[EXPORT] abort: CSV has 0 rows")
            return

        df = df.replace({'-': pd.NA, '': pd.NA})
        for col in ["Created Time (Ticket)", "Agent Responded Time", "Ticket Closed Time"]:
            df[col] = pd.to_datetime(df[col], errors='coerce', format='mixed')

        for c in ["Number of Outgoing", "Number of Responses"]:
            df[c] = pd.to_numeric(df[c], errors='coerce').astype('Int64')

        df = df.dropna(subset=['Ticket Id'])
        print("[EXPORT] rows after cleaning:", len(df))
        if len(df) == 0:
            print("[EXPORT] abort: nothing to load after cleaning")
            return

    except Exception as e:
        print(f"[EXPORT] read/clean error: {e}")
        return

    staging_table = f"temp_{TABLE}_{int(time.time())}"
    dtype_map = {
        "Created By (Ticket)": String(255),
        "Created Time (Ticket)": DateTime(),
        "Agent Responded Time": DateTime(),
        "First Response Time in Business Hours": String(50),
        "Ticket Owner": String(255),
        "Ticket Closed Time": DateTime(),
        "Resolution Time in Business Hours": String(50),
        "Status (Ticket)": String(50),
        "Channel": String(50),
        "Ticket Id": String(50),
        "Happiness Rating": String(50),
        "SLA Violation Type": String(100),
        "თემატიკა": String(255),
        "FRT": String(50),
        "კატეგორია.": String(255),
        "Number of Outgoing": Integer(),
        "Number of Responses": Integer(),
    }

    try:
        engine = create_engine(DB_URL)

        df.to_sql(staging_table, engine, if_exists='replace', index=False, dtype=dtype_map)

        all_cols = [c for c in df.columns if c != "Ticket Id"]
        set_clause = ",\n".join([f'"{c}" = EXCLUDED."{c}"' for c in all_cols])
        insert_cols = ', '.join(f'"{c}"' for c in df.columns)
        select_cols = ', '.join(f'"{c}"' for c in df.columns)

        upsert = f"""
        INSERT INTO "{TABLE}" ({insert_cols})
        SELECT {select_cols}
        FROM "{staging_table}"
        ON CONFLICT ("Ticket Id") DO UPDATE SET
            {set_clause}
        ;
        DROP TABLE "{staging_table}";
        """

        with engine.begin() as conn:
            conn.execute(sqltext(upsert))
            total = conn.execute(sqltext(f'SELECT COUNT(*) FROM "{TABLE}"')).scalar()
            print(f"[EXPORT] done. table rows now: {total}")

    except Exception as e:
        print(f"[EXPORT] db error: {e}")


if __name__ == "__main__":
    REPORT_ID = [
        # 664628000089582045,
        # 664628000099044001,
        # 664628000099044027,
        # 664628000099044053,
        # 664628000099044079,
        # 664628000099044125,
        # 664628000099044151,
        # 664628000099044177,
        # 664628000099044203,
        # 664628000099044229,
        664628000099459139
    ]

    FINAL_OUTPUT_FILE = 'zoho_combined_reports.csv'


    new_token = get_new_access_token()
    if not new_token:
        sys.exit("[EXIT] Could not get new Zoho token")


    for report_id in REPORT_ID:
        report_id_str = str(report_id)
        print(f"[FETCH START] {report_id_str}")
        report_data_raw = get_reports_via_api(report_id_str, new_token)

        if report_data_raw is None:
            print(f"[FETCH FAIL] {report_id_str} -> None returned")
            continue

        print(f"[FETCH OK] {report_id_str}, len={len(report_data_raw)}")
        save_raw_report(report_id_str, report_data_raw)

       
        reports_df = process_reports_to_df(report_data_raw)
        if reports_df is None or reports_df.empty:
            print(f"[SKIP] report {report_id_str}: 0 valid rows after parsing")
            continue

        print(f"[OK] report {report_id_str}: {len(reports_df)} rows parsed")

        
        save_or_merge_to_csv(reports_df, FINAL_OUTPUT_FILE)
        time.sleep(1)


    export_reports_to_db(FINAL_OUTPUT_FILE)

