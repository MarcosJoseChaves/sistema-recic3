"""Harness integrado: rotas reais, fixtures e nenhuma credencial ou conexão real.

Só na cópia AST da prévia são suprimidos dotenv, configuração Cloudinary,
migração de importação e inicialização/seed do schema. app.py permanece intacto.
"""
import ast
from contextlib import ExitStack
import os
import re
from pathlib import Path
import socket
import sys
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'tests'))


def forbidden(*args, **kwargs):
    raise AssertionError('F05.2: operação real bloqueada')


def guards(stack, network=True):
    import psycopg2
    import requests
    import cloudinary.uploader
    stack.enter_context(patch.object(psycopg2, 'connect', forbidden))
    stack.enter_context(patch.object(requests, 'get', forbidden))
    stack.enter_context(patch.object(requests.sessions.Session, 'request', forbidden))
    for name in ('upload', 'destroy'):
        stack.enter_context(patch.object(cloudinary.uploader, name, forbidden))
    if network:
        for target, name in ((socket.socket, 'connect'), (socket.socket, 'connect_ex'),
                             (socket, 'create_connection'), (socket, 'getaddrinfo')):
            stack.enter_context(patch.object(target, name, forbidden))


def build(enabled=True, native=True):
    from test_admin_execucao import harness
    _, auth, state = harness()
    auth.update(maz_ativo=True, maz_inativado_em=None)
    delegate = state['connect']
    state['legacy_queries'] = []
    state['unknown_queries'] = []

    class Cursor:
        closed = False
        def __init__(self, **kwargs):
            self.as_dict = bool(kwargs.get('cursor_factory'))

        def __enter__(self): return self
        def __exit__(self, *args): pass
        def close(self): self.closed = True

        def execute(self, sql, params=()):
            if not re.match(r'^\s*SELECT\b', sql, re.I):
                raise AssertionError('SQL de escrita proibido no harness')
            state['legacy_queries'].append((sql, params))
            self.rows = []
            if 'FROM usuarios WHERE id' in sql:
                if sql.startswith('SELECT role, username'):
                    self.rows = [(auth['db_role'], auth['username'])]
                else:
                    self.rows = [(7, auth['username'], auth['role'], 'UVR real A',
                                  auth['maz_ativo'], auth['maz_inativado_em'])]
            elif 'FROM fc_' in sql:
                if 'FROM fc_empresas' in sql:
                    self.rows = [dict(id=11, cnpj='11222333000181', razao_social='Associação sintética A',
                                      nome_fantasia='Associação sintética A', ativo=True, cidade='Marechal', uf='PR')]
                elif 'FROM fc_servidores' in sql:
                    self.rows = [dict(id=1, nome='Fiscal sintético', matricula='S-001', ativo=True)]
                else:
                    cursor = delegate().cursor()
                    cursor.execute(sql, params)
                    try:
                        self.rows = cursor.fetchall()
                    except AssertionError:
                        state['unknown_queries'].append(sql)
            elif 'SELECT DISTINCT' in sql:
                self.rows = ([dict(uvr='UVR real A')] if self.as_dict else [('UVR real A',)])
            elif 'GROUP BY' in sql and 'COUNT(*)' in sql:
                self.rows = [('Pendente', 1)]
            elif 'COUNT(*)' in sql:
                self.rows = [(1,)]

        def fetchone(self): return self.rows[0] if self.rows else None
        def fetchall(self): return self.rows

    class Connection:
        closed = False
        def __enter__(self): return self
        def __exit__(self, *args): self.close()
        def cursor(self, **kwargs): return Cursor(**kwargs)
        def set_session(self, **kwargs): state['sessions'].append(kwargs)
        def close(self): self.closed = True
        def rollback(self): pass
        def commit(self): raise AssertionError('Commit proibido no harness')

    tree = ast.parse((ROOT / 'app.py').read_text(encoding='utf8'))
    body = []
    for node in tree.body:
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.Call):
            if isinstance(node.value.func, ast.Name) and node.value.func.id in {'load_dotenv', 'migrar_dados_antigos_produtos'}:
                continue
        if isinstance(node, ast.If) and '__main__' in ast.unparse(node.test):
            continue
        if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == 'cloudinary_configured' for t in node.targets):
            node.value = ast.Constant(False)
        if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == 'app' for t in node.targets):
            node.value = ast.parse("Flask('recic3_f05_preview', root_path=" + repr(str(ROOT)) + ")", mode='eval').body
        if isinstance(node, ast.FunctionDef) and node.name == 'conectar_banco':
            node.body = ast.parse('return _f05_connection()').body
        body.append(node)
    ns = {'__name__': 'recic3_f05_preview', '__file__': str(ROOT / 'app.py'), '_f05_connection': Connection}
    flags = ('ADMIN_PORTAL_ENABLED', 'ADMIN_CONTRATOS_ENABLED', 'ADMIN_EXECUCAO_ENABLED', 'ADMIN_MAZ_ENABLED')
    env = {flag: 'true' if enabled else 'false' for flag in flags}
    env.update(ESG_MAZ_NATIVE_ENABLED='true', SECRET_KEY='f05-somente-sintetico',
               FISCALIZACAO_CONTRATOS_ENABLED='true' if native else 'false')
    with patch.dict(os.environ, env, clear=True):
        exec(compile(ast.fix_missing_locations(ast.Module(body=body, type_ignores=[])), '<F05.2 AST isolada>', 'exec'), ns)
    ns['_estrutura_db_garantida'] = True
    ns['garantir_tipologias_ouvidoria_iniciais'] = lambda: None
    app = ns['app']
    app.config['TESTING'] = True
    app.context_processor(lambda: dict(previa_f05=True))
    state['namespace'] = ns
    return app, auth, state


def authenticated(app):
    client = app.test_client()
    with client.session_transaction() as session:
        session['_user_id'] = '7'
        session['_fresh'] = True
    return client
