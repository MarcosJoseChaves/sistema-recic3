"""Homologação isolada: AST selecionada do portal, sessão e SQL sintéticos.

Não importa app.py. Rede e importações de serviços reais são proibidas.
Executar: python -B -m unittest discover -s tests -p 'test_*maz*.py' -v
"""
import ast
import builtins
import copy
from contextlib import ExitStack
from pathlib import Path
import socket
import subprocess
import sys
import unittest
from unittest.mock import patch

from flask import Flask, render_template
from flask_login import LoginManager, UserMixin, current_user, login_required

ROOT = Path(__file__).resolve().parents[1]
BASELINE = 'da8c054550b7603b8701fe1e5ae7a6c02657edab'
BASE_TEXT = subprocess.check_output(['git', '-c', f'safe.directory={ROOT.as_posix()}', '-C', str(ROOT), 'show', BASELINE + ':app.py']).decode('utf-8')
TEXT = (ROOT / 'app.py').read_text(encoding='utf-8')
TREE = ast.parse(TEXT)
BASE_TREE = ast.parse(BASE_TEXT)


def extract(tree, names, namespace):
    selected = [copy.deepcopy(n) for n in tree.body if isinstance(n, (ast.FunctionDef, ast.ClassDef)) and n.name in names]
    assert len(selected) == len(names)
    exec(compile(ast.fix_missing_locations(ast.Module(body=selected, type_ignores=[])), '<AST selecionada; sem startup>', 'exec'), namespace)


def forbidden(*args, **kwargs):
    raise AssertionError('Rede/serviço real proibido no harness')


class GuardedCase(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        for name in ('connect', 'connect_ex'):
            self.stack.enter_context(patch.object(socket.socket, name, forbidden))
        for name in ('create_connection', 'getaddrinfo', 'gethostbyname'):
            self.stack.enter_context(patch.object(socket, name, forbidden))
        original = builtins.__import__
        def guarded_import(name, *args, **kwargs):
            if name.split('.')[0] in ('app', 'psycopg2', 'cloudinary', 'dotenv', 'requests', 'httpx'):
                raise AssertionError('Importação de serviço/startup proibida: ' + name)
            return original(name, *args, **kwargs)
        self.stack.enter_context(patch('builtins.__import__', guarded_import))
        self.addCleanup(self.stack.close)


def harness(enabled=False, baseline=False):
    app = Flask('harness_consultivo', root_path=str(ROOT), template_folder=str(ROOT / 'templates'), static_folder=str(ROOT / 'static'))
    app.config.update(TESTING=True, SECRET_KEY='somente-harness-sintetico', ESG_MAZ_NATIVE_ENABLED=enabled)
    lm = LoginManager(app)
    lm.login_view = 'login'
    from modulos.esg.integracao_maz import adicionar_cartao_maz, configurar_maz_nativo
    ns = dict(app=app, login_manager=lm, UserMixin=UserMixin, current_user=current_user,
              login_required=login_required, render_template=render_template,
              adicionar_cartao_maz=adicionar_cartao_maz)
    # The actual candidate loader and User run with an in-memory cursor, never SQL.
    state = dict(row=(7, 'gestor', 'admin', None, True, None), fail=False, calls=[], closes=0)
    class Cursor:
        def execute(self, sql, params):
            state['calls'].append((sql, params))
            if state['fail']:
                raise RuntimeError('falha sintética')
        def fetchone(self):
            row = state['row']
            return row if row is None or enabled else row[:4]
        def close(self):
            state['closes'] += 1
    class Connection:
        def cursor(self): return Cursor()
        def close(self): state['closes'] += 1
    ns['conectar_banco'] = Connection
    extract(TREE, {'User', 'load_user'}, ns)
    extract(BASE_TREE if baseline else TREE, {'index'}, ns)
    for endpoint in ('login', 'logout', 'alterar_senha', 'coleta_seletiva', 'ouvidoria', 'auditoria', 'entrega_documentos'):
        app.add_url_rule('/' + endpoint, endpoint, lambda: 'stub legado; sem homologação funcional')
    if not baseline:
        configurar_maz_nativo(app)
    return app, state, ns


def authenticated(app):
    client = app.test_client()
    with client.session_transaction() as session:
        session['_user_id'] = '7'
        session['_fresh'] = True
    return client


class PortalTests(GuardedCase):
    def test_default_flag_and_disabled_routes(self):
        from modulos.esg.integracao_maz import configurar_maz_nativo, ler_flag_maz
        blank = Flask('default')
        self.assertFalse(configurar_maz_nativo(blank))
        self.assertFalse(ler_flag_maz(None))
        for value in ('', 'false', '0', 'off', 'no'):
            self.assertFalse(ler_flag_maz(value))
        app, _, _ = harness()
        for path in ('/esg/maz/', '/esg/maz/catalogo', '/esg/maz/materialidade', '/esg/maz/assets/css/maz_native.css'):
            self.assertEqual(authenticated(app).get(path).status_code, 404)

    def test_flag_validation(self):
        from modulos.esg.integracao_maz import configurar_maz_nativo, ler_flag_maz
        for value in ('true', '1', 'on', 'YES'):
            self.assertTrue(ler_flag_maz(value))
        with self.assertRaises(ValueError): ler_flag_maz('talvez')
        app = Flask('invalid')
        app.config['ESG_MAZ_NATIVE_ENABLED'] = 'false'
        with self.assertRaises(RuntimeError): configurar_maz_nativo(app)

    def test_flag_off_preserves_entire_rendered_portal(self):
        candidate, _, _ = harness()
        original, _, _ = harness(baseline=True)
        self.assertEqual(authenticated(candidate).get('/').data, authenticated(original).get('/').data)

    def test_portal_template_and_previous_cards_preserved(self):
        original_template = subprocess.check_output(['git', '-c', f'safe.directory={ROOT.as_posix()}', '-C', str(ROOT), 'show', BASELINE + ':templates/modulos.html'])
        self.assertEqual((ROOT / 'templates/modulos.html').read_bytes().replace(b'\r\n', b'\n'), original_template)
        def cards(tree):
            index = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'index')
            return ast.literal_eval(next(n.value for n in index.body if isinstance(n, ast.Assign)))
        self.assertEqual(cards(TREE), cards(BASE_TREE))
        app, _, _ = harness(True)
        page = authenticated(app).get('/').get_data(as_text=True)
        for card in cards(BASE_TREE): self.assertIn(card['nome'], page)
        self.assertEqual(page.count('class="module-card '), 5)
        self.assertIn('Marechal Aterro Zero — ESG', page)
        self.assertIn('Catálogo metodológico e dupla materialidade do Marechal Aterro Zero.', page)

    def test_anonymous_and_roles_cannot_access_direct_urls_or_css(self):
        paths = ('/esg/maz/', '/esg/maz/catalogo', '/esg/maz/materialidade', '/esg/maz/assets/css/maz_native.css')
        app, state, _ = harness(True)
        for path in paths: self.assertEqual(app.test_client().get(path).status_code, 403)
        for role in ('auditor', 'uvr', 'visitante', 'user', '', None):
            state['row'] = (7, 'gestor', role, 'UVR 01', True, None)
            with self.subTest(role=role):
                client = authenticated(app)
                for path in paths: self.assertEqual(client.get(path).status_code, 403)
                self.assertNotIn('Marechal Aterro Zero — ESG', client.get('/').get_data(as_text=True))

    def test_user_inactive_unknown_or_inactivated_is_denied(self):
        app, state, _ = harness(True)
        for active, timestamp in ((False, None), (None, None), ('true', None), (1, None), (True, '2042-01-01')):
            state['row'] = (7, 'gestor', 'admin', None, active, timestamp)
            with self.subTest(active=active, timestamp=timestamp):
                client = authenticated(app)
                self.assertEqual(client.get('/esg/maz/catalogo').status_code, 403)
                self.assertNotIn('Marechal Aterro Zero — ESG', client.get('/').get_data(as_text=True))

    def test_uvr_username_cannot_be_admin(self):
        app, state, _ = harness(True)
        state['row'] = (7, ' UVR01 ', 'admin', None, True, None)
        self.assertEqual(authenticated(app).get('/esg/maz/').status_code, 403)

    def test_bad_id_or_empty_username_denied(self):
        app, state, _ = harness(True)
        for identity, name in ((0, 'gestor'), (-1, 'gestor'), (True, 'gestor'), ('7', 'gestor'), (7, ' '), (7, None)):
            state['row'] = (identity, name, 'admin', None, True, None)
            self.assertEqual(authenticated(app).get('/esg/maz/').status_code, 403)

    def test_role_and_active_revocation_take_effect_next_request(self):
        app, state, _ = harness(True)
        client = authenticated(app)
        self.assertEqual(client.get('/esg/maz/').status_code, 200)
        state['row'] = (7, 'gestor', 'auditor', None, True, None)
        self.assertEqual(client.get('/esg/maz/').status_code, 403)
        state['row'] = (7, 'gestor', 'admin', None, False, None)
        self.assertEqual(client.get('/esg/maz/').status_code, 403)

    def test_deleted_user_and_resolution_failure_fail_closed(self):
        app, state, _ = harness(True)
        state['row'] = None
        self.assertEqual(authenticated(app).get('/esg/maz/').status_code, 403)
        state['fail'] = True
        self.assertEqual(authenticated(app).get('/esg/maz/catalogo').status_code, 403)
        self.assertEqual(state['closes'], 4)

    def test_authorized_pages_and_local_css_no_build_error(self):
        app, state, _ = harness(True)
        client = authenticated(app)
        for path in ('/esg/maz/', '/esg/maz/catalogo', '/esg/maz/materialidade', '/esg/maz/assets/css/maz_native.css'):
            with self.subTest(path=path):
                page = client.get(path)
                self.assertEqual(page.status_code, 200)
                self.assertNotIn(b'ESG anterior', page.data)
                page.close()
        self.assertNotIn('esg.painel', app.view_functions)
        self.assertEqual(client.get('/esg/maz/assets/js/maz_demo.js').status_code, 404)

    def test_catalogue_has_sixteen_indicators_and_no_results(self):
        app, _, _ = harness(True)
        page = authenticated(app).get('/esg/maz/catalogo').get_data(as_text=True)
        self.assertEqual(page.count('<article id="K'), 16)
        self.assertIn('16 indicadores na seleção', page)
        self.assertEqual(page.count('Resultado: indisponível'), 16)
        self.assertNotIn('<form method="post"', page.lower())

    def test_search_accents_dimensions_engine_and_no_matches(self):
        app, _, _ = harness(True)
        client = authenticated(app)
        for query, expected in (('q=inclusao', 4), ('dimensao=social', 4), ('motor=implementado', 1), ('motor=pendente', 15), ('q=zzzinexistente', 0), ('dimensao=social&motor=implementado', 0)):
            with self.subTest(query=query):
                page = client.get('/esg/maz/catalogo?' + query)
                self.assertEqual(page.status_code, 200)
                self.assertEqual(page.get_data(as_text=True).count('<article id="K'), expected)

    def test_invalid_filters_and_search_html_escaping(self):
        app, _, _ = harness(True)
        client = authenticated(app)
        for query in ('motor=outro', 'dimensao=outra'):
            self.assertEqual(client.get('/esg/maz/catalogo?' + query).status_code, 400)
        page = client.get('/esg/maz/catalogo', query_string={'q': '<script>alert(1)</script>'}).get_data(as_text=True)
        self.assertNotIn('<script>', page)
        self.assertIn('&lt;script&gt;', page)

    def test_materiality_is_conceptual_without_priorities(self):
        app, _, _ = harness(True)
        page = authenticated(app).get('/esg/maz/materialidade').get_data(as_text=True)
        self.assertEqual(page.count('<article data-tema='), 5)
        self.assertIn('sem pontuações, pesos ou prioridades homologadas', page)
        self.assertIn('Avaliação participativa não realizada', page)

    def test_writes_and_persistent_urls_do_not_exist(self):
        app, state, _ = harness(True)
        client = authenticated(app)
        for path in ('/esg/maz/', '/esg/maz/catalogo', '/esg/maz/materialidade'):
            for method in ('post', 'put', 'patch', 'delete'):
                self.assertEqual(getattr(client, method)(path, data={'ator': '7'}).status_code, 405)
        for path in ('/esg/maz/trcs', '/esg/maz/trcs/nova', '/esg/maz/obrigacoes', '/esg/maz/obrigacoes/nova', '/esg/maz/publicar', '/esg', '/esg/painel'):
            for method in ('get', 'post'):
                self.assertEqual(getattr(client, method)(path).status_code, 404)
        self.assertTrue(all(sql.startswith('SELECT ') for sql, _ in state['calls']))

    def test_live_disable_hides_card_and_closes_routes(self):
        app, _, _ = harness(True)
        client = authenticated(app)
        self.assertEqual(client.get('/esg/maz/').status_code, 200)
        app.config['ESG_MAZ_NATIVE_ENABLED'] = False
        self.assertEqual(client.get('/esg/maz/').status_code, 404)
        original, _, _ = harness(baseline=True)
        self.assertEqual(client.get('/').data, authenticated(original).get('/').data)

    def test_consultive_views_do_not_open_connections(self):
        app, _, ns = harness(True)
        # Pre-resolve a synthetic authenticated principal and prohibit even the loader mock.
        user = ns['User'](7, 'gestor', 'admin', None, True, None)
        app.login_manager._user_callback = lambda _: user
        ns['conectar_banco'] = forbidden
        client = authenticated(app)
        for path in ('/', '/esg/maz/', '/esg/maz/catalogo', '/esg/maz/materialidade', '/esg/maz/assets/css/maz_native.css'):
            with client.get(path) as response:
                self.assertEqual(response.status_code, 200)
        self.assertNotIn('modulos.esg.maz.persistencia', sys.modules)
        self.assertNotIn('modulos.fiscalizacao_contratos', sys.modules)
        self.assertNotIn('modulos.esg.maz_web', sys.modules)

    def test_real_loader_contract_one_parameterized_select_and_same_flag_off_query(self):
        for enabled in (False, True):
            app, state, _ = harness(enabled)
            self.assertEqual(authenticated(app).get('/').status_code, 200)
            self.assertEqual(len(state['calls']), 1)
            sql, params = state['calls'][0]
            self.assertEqual(params, ('7',))
            self.assertEqual(state['closes'], 2)
            if enabled:
                self.assertIn("to_jsonb(usuarios) -> 'ativo'", sql)
                self.assertIn("to_jsonb(usuarios) ->> 'inativado_em'", sql)
            else:
                self.assertEqual(sql, 'SELECT id, username, role, uvr_acesso FROM usuarios WHERE id = %s')

    def test_production_startup_was_never_imported(self):
        self.assertNotIn('app', sys.modules)
        self.assertNotIn('cloudinary', sys.modules)
        self.assertNotIn('psycopg2', sys.modules)


if __name__ == '__main__':
    unittest.main(verbosity=2)
