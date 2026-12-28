"""F01: Flask real, sessão e banco sintéticos; nunca importa app.py."""
import ast
from datetime import date
from pathlib import Path
import socket
import sys
import unittest
from unittest.mock import patch

from flask import Flask, jsonify, request
from flask_login import LoginManager, UserMixin, current_user

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from modulos.admin_portal import configurar_portal_admin, adicionar_cartao_admin, habilitado


def harness(enabled=True):
    app = Flask('f01', template_folder=str(ROOT / 'templates'))
    app.config.update(TESTING=True, SECRET_KEY='f01-sintetico', ADMIN_PORTAL_ENABLED=enabled)
    state = dict(role='admin', db_role='admin', username='gestor', fail=set(), calls=[], closed=0, empty=False)

    class User(UserMixin):
        id = 7
        @property
        def role(self): return state['role']
        @property
        def username(self): return state['username']
        @property
        def maz_ativo(self): return state.get('maz_ativo')
        @property
        def maz_inativado_em(self): return state.get('maz_inativado_em', '__MAZ_AUSENTE__')

    lm = LoginManager(app)
    lm.login_view = 'login'
    @lm.user_loader
    def load_user(identity): return User() if identity == '7' else None

    class Cursor:
        def execute(self, sql, params):
            state['calls'].append((sql, params))
            self.sql = sql
            if any('FROM ' + table in sql for table in state['fail']):
                raise RuntimeError('falha sintética')
        def fetchone(self): return (state['db_role'], state['username'])
        def fetchall(self):
            if state['empty']: return []
            if 'SELECT DISTINCT' in self.sql: return [('UVR real A',), ('UVR real B',)]
            return [('Ativo', 2), (None, 1)]
        def close(self): pass

    class Connection:
        def set_session(self, **kwargs): assert kwargs == dict(readonly=True)
        def cursor(self): return Cursor()
        def rollback(self): pass
        def close(self): state['closed'] += 1

    # Executa somente o controle ADMIN existente, sem startup, migrações ou serviços.
    tree = ast.parse((ROOT / 'app.py').read_text(encoding='utf-8'))
    gate = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == 'exigir_admin')
    ns = dict(current_user=current_user, request=request, jsonify=jsonify, conectar_banco=Connection)
    exec(compile(ast.Module(body=[gate], type_ignores=[]), '<gate ADMIN existente>', 'exec'), ns)
    state['exigir_admin'] = ns['exigir_admin']
    for endpoint in ('index', 'login', 'coleta_seletiva', 'documentos', 'auditoria'):
        app.add_url_rule('/' + endpoint, endpoint, lambda: 'stub sintético')
    configurar_portal_admin(app, Connection, ns['exigir_admin'])
    return app, state


def authenticated(app):
    client = app.test_client()
    with client.session_transaction() as session:
        session['_user_id'] = '7'
        session['_fresh'] = True
    return client


class PortalTests(unittest.TestCase):
    def setUp(self):
        def forbidden(*args, **kwargs): raise AssertionError('Rede proibida no F01')
        for name in ('connect', 'connect_ex'):
            p = patch.object(socket.socket, name, forbidden)
            p.start()
            self.addCleanup(p.stop)
        p = patch.object(socket, 'create_connection', forbidden)
        p.start()
        self.addCleanup(p.stop)
        self.app, self.state = harness()
        self.client = authenticated(self.app)

    def test_disabled_default_and_runtime(self):
        for value in (None, '', 'false', '0', 'invalid'): self.assertFalse(habilitado(value))
        for value in ('true', '1', 'ON'): self.assertTrue(habilitado(value))
        bare = Flask('default')
        configurar_portal_admin(bare, lambda: self.fail('DB'), lambda: self.fail('gate'))
        self.assertFalse(bare.config['ADMIN_PORTAL_ENABLED'])
        self.assertEqual(bare.test_client().get('/admin/portal/').status_code, 404)
        self.app.config['ADMIN_PORTAL_ENABLED'] = False
        self.assertEqual(self.client.get('/admin/portal/').status_code, 404)
        self.assertEqual(self.state['calls'], [])

    def test_anonymous_uses_existing_login(self):
        response = self.app.test_client().get('/admin/portal/')
        self.assertEqual(response.status_code, 302)
        self.assertIn('/login?next=', response.location)
        self.assertEqual(self.state['calls'], [])

    def test_roles_and_uvr_accounts_denied(self):
        for role in ('uvr', 'auditor', 'visitante', '', None):
            self.state['role'] = role
            self.assertEqual(self.client.get('/admin/portal/').status_code, 403)
        self.state.update(role='admin', username=' UVR01 ')
        self.assertEqual(self.client.get('/admin/portal/').status_code, 403)

    def test_database_revocation_and_gate_failure(self):
        self.state['db_role'] = 'auditor'
        self.assertEqual(self.client.get('/admin/portal/').status_code, 403)
        self.state.update(db_role='admin', fail={'usuarios'})
        self.assertEqual(self.client.get('/admin/portal/').status_code, 403)

    def test_summary_filters_links_and_no_store(self):
        response = self.client.get('/admin/portal/?uvr=UVR+real+A&periodo=2024-02')
        self.assertEqual(response.status_code, 200)
        html = response.get_data(as_text=True)
        self.assertIn('no-store', response.headers['Cache-Control'])
        for text in ('Associados', 'Documentos', 'Financeiro', 'Auditoria', 'Sem classificação', 'UVR real A'):
            self.assertIn(text, html)
        self.assertIn('mes_inicio=2024-02', html)
        self.assertIn('periodo_analise=2024-02', html)
        for sql, params in self.state['calls']:
            self.assertTrue(sql.startswith('SELECT '))
            if 'COUNT(*)' in sql:
                self.assertIn('WHERE uvr = %s', sql)
                self.assertEqual(params[0], 'UVR real A')
                if 'FROM documentos' in sql or 'FROM transacoes_financeiras' in sql:
                    self.assertEqual(params[1:], (date(2024, 2, 1), date(2024, 3, 1)))
        self.assertEqual(self.state['closed'], 10)

    def test_invalid_filters_and_parameter_injection(self):
        for query in ('periodo=2024-13', 'periodo=abc', 'periodo=0000-01', 'periodo=9999-12',
                      'uvr=inexistente', 'uvr=%27%3BDELETE+FROM+usuarios'):
            self.assertEqual(self.client.get('/admin/portal/?' + query).status_code, 400)

    def test_partial_failure_preserves_other_cards(self):
        self.state['fail'] = {'documentos'}
        response = self.client.get('/admin/portal/')
        self.assertEqual(response.status_code, 200)
        html = response.get_data(as_text=True)
        self.assertIn('Integração indisponível', html)
        self.assertIn('Lista de UVRs parcial', html)
        self.assertIn('Registros encontrados', html)
        self.assertNotIn('falha sintética', html)
        self.assertEqual(self.state['closed'], 10)

    def test_empty_sources_have_no_fake_uvrs(self):
        self.state['empty'] = True
        html = self.client.get('/admin/portal/').get_data(as_text=True)
        self.assertIn('Nenhuma UVR disponível', html)
        self.assertIn('Nenhum registro no recorte', html)
        self.assertNotIn('UVR 01', html)

    def test_all_uvrs_and_december_boundary(self):
        self.assertEqual(self.client.get('/admin/portal/?periodo=2025-12').status_code, 200)
        for sql, params in self.state['calls']:
            if 'COUNT(*)' in sql:
                self.assertNotIn('uvr = %s', sql)
                if 'FROM documentos' in sql:
                    self.assertEqual(params, (date(2025, 12, 1), date(2026, 1, 1)))

    def test_navigation_flag_and_roles(self):
        with self.app.test_request_context():
            from flask_login import login_user
            user = type('Synthetic', (UserMixin,), dict(id=7, role='admin', username='gestor'))()
            login_user(user)
            cards = []
            adicionar_cartao_admin(self.app, cards)
            self.assertEqual(cards[0]['rota'], 'admin_portal.inicio')
            self.app.config['ADMIN_PORTAL_ENABLED'] = False
            cards = []
            adicionar_cartao_admin(self.app, cards)
            self.assertEqual(cards, [])


if __name__ == '__main__':
    if '--preview' in sys.argv:
        app, _ = harness()
        @app.before_request
        def synthetic_session():
            from flask import session
            session['_user_id'] = '7'
            session['_fresh'] = True
        print('PRÉVIA SINTÉTICA F01 — http://127.0.0.1:5051/admin/portal/ — sem banco; links são stubs.')
        app.run(host='127.0.0.1', port=5051, debug=False)
    else:
        unittest.main()
