"""Plano e aplicação transacional em banco descartável explicitamente marcado.

Não usa DATABASE_URL, não cria conexões e não integra o startup da aplicação.
Os onze SQLs de origem são preservados; BEGIN/COMMIT externos são controlados aqui.
"""
import hashlib
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1]
MIGRATIONS = ROOT / 'modulos/fiscalizacao_contratos/migrations'


def inventario():
    rows = []
    for p in sorted(MIGRATIONS.glob('*.sql')):
        sql = p.read_text(encoding='utf8')
        rows.append(dict(numero=int(p.name[:3]), arquivo=p.name,
                         sha256=hashlib.sha256(p.read_bytes()).hexdigest(),
                         tabelas=re.findall(r'CREATE TABLE IF NOT EXISTS (\w+)', sql),
                         referencias=sorted(set(re.findall(r'REFERENCES\s+(\w+)', sql)))))
    owners = {t:row['numero'] for row in rows for t in row['tabelas']}
    for row in rows:
        row['dependencias'] = sorted({owners[t] for t in row['referencias'] if t in owners and owners[t] != row['numero']})
        row['externas'] = sorted(t for t in row['referencias'] if t not in owners)
    assert [r['numero'] for r in rows] == list(range(1, 12))
    return rows


def selecionar(numeros=None):
    rows = inventario()
    chosen = set(range(1, 12) if numeros is None else numeros)
    if not chosen or not chosen <= set(range(1, 12)):
        raise ValueError('Selecione migrations entre 1 e 11.')
    while True:
        closure = chosen | {dep for row in rows if row['numero'] in chosen for dep in row['dependencias']}
        if closure == chosen:
            break
        chosen = closure
    return [row for row in rows if row['numero'] in chosen]


def exigir_descartavel(conn, token):
    # A marca só existe no cluster criado pelo runner; não se aceita DSN externo.
    with conn.cursor() as c:
        c.execute('SELECT current_database(), host(inet_server_addr())')
        db, host = c.fetchone()
        if not db.startswith('recic3_f05_3_') or host != '127.0.0.1':
            raise RuntimeError('Operação limitada ao PostgreSQL descartável F05.3.')
        c.execute('SELECT token FROM f05_3_sandbox_marker')
        if c.fetchone() != (token,):
            raise RuntimeError('Marca de descarte divergente.')


def aplicar(conn, rows, token, confirmar=True):
    exigir_descartavel(conn, token)
    tables = [t for row in rows for t in row['tabelas']]
    try:
        with conn.cursor() as c:
            c.execute("SELECT tablename FROM pg_tables WHERE schemaname='public' AND tablename=ANY(%s)", (tables,))
            if c.fetchall():
                raise RuntimeError('Tabelas alvo já existem; não usar IF NOT EXISTS como reconciliação de schema.')
            c.execute("SELECT format_type(atttypid,atttypmod) FROM pg_attribute WHERE attrelid='usuarios'::regclass AND attname='id'")
            if c.fetchone() != ('integer',):
                raise RuntimeError('Dependência externa usuarios.id INTEGER ausente/incompatível.')
            for row in rows:
                p = MIGRATIONS / row['arquivo']
                if hashlib.sha256(p.read_bytes()).hexdigest() != row['sha256']:
                    raise RuntimeError('Migration mudou após o plano.')
                sql = p.read_text(encoding='utf8').strip()
                if not sql.startswith('BEGIN;') or not sql.endswith('COMMIT;'):
                    raise RuntimeError('Limites transacionais inesperados.')
                c.execute(sql[len('BEGIN;'):-len('COMMIT;')])
        if confirmar:
            conn.commit()
        else:
            conn.rollback()
    except Exception:
        conn.rollback()
        raise


def reverter(conn, rows, token):
    exigir_descartavel(conn, token)
    from psycopg2 import sql
    try:
        with conn.cursor() as c:
            # Ordem inversa, sem CASCADE; qualquer dependência externa impede a remoção.
            for row in reversed(rows):
                for table in reversed(row['tabelas']):
                    c.execute(sql.SQL('DROP TABLE {} RESTRICT').format(sql.Identifier(table)))
        conn.commit()
    except Exception:
        conn.rollback()
        raise
