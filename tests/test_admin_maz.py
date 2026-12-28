"""F04: catálogo original, dados/sessão sintéticos e nenhuma consulta de fonte."""
import ast
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import socket
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'tests'))
from test_admin_execucao import harness as harness_f03
from test_admin_portal import authenticated
from modulos.esg.integracao_maz import configurar_maz_nativo
from modulos.esg.maz.catalogo import criar_catalogo_maz, CODIGOS
from modulos.esg.nativo_consultivo import TEMAS
from modulos.esg.painel_admin import configurar_painel_admin_maz, construir_painel


def harness(enabled=True):
    app, auth, state = harness_f03()
    app.config.update(ADMIN_MAZ_ENABLED=enabled, ESG_MAZ_NATIVE_ENABLED=True)
    auth.update(maz_ativo=True, maz_inativado_em=None)
    configurar_maz_nativo(app)
    configurar_painel_admin_maz(app, auth['exigir_admin'])
    return app, auth, state


class MAZAdminTests(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        def forbidden(*args, **kwargs): raise AssertionError('Banco, rede ou fonte operacional proibidos no F04')
        for target, name in ((socket.socket, 'connect'), (socket.socket, 'connect_ex'),
                             (socket, 'create_connection'), (socket, 'getaddrinfo')):
            self.stack.enter_context(patch.object(target, name, forbidden))
        import psycopg2
        self.stack.enter_context(patch.object(psycopg2, 'connect', forbidden))
        self.stack.enter_context(patch('modulos.admin_portal.consultar', forbidden))
        self.stack.enter_context(patch('modulos.admin_consultas_contratuais.consulta.consultar_execucao', forbidden))
        self.app, self.auth, self.state = harness()
        self.client = authenticated(self.app)
        self.url = '/admin/portal/esg-maz/'

    def test_all_flags_default_off_and_no_auth_or_source_query(self):
        for flag in ('ADMIN_PORTAL_ENABLED', 'ADMIN_MAZ_ENABLED', 'ESG_MAZ_NATIVE_ENABLED'):
            self.app.config[flag] = False
            for suffix in ('', 'materialidade'):
                self.assertEqual(self.client.get(self.url + suffix).status_code, 404)
            self.app.config[flag] = True
        self.assertEqual(self.auth['calls'], [])
        self.assertEqual(self.state['calls'], [])
        tree = ast.parse((ROOT / 'app.py').read_text(encoding='utf-8'))
        self.assertIn("admin_portal_habilitado(os.getenv('ADMIN_MAZ_ENABLED'))", ast.unparse(tree))
        app, _, _ = harness(False)
        self.assertEqual(authenticated(app).get(self.url).status_code, 404)

    def test_existing_login_and_roles(self):
        for suffix in ('', 'materialidade'):
            self.assertEqual(self.app.test_client().get(self.url + suffix).status_code, 302)
            for role in ('uvr', 'auditor', 'visitante', '', None):
                self.auth['role'] = role
                self.assertEqual(self.client.get(self.url + suffix).status_code, 403)
            self.auth.update(role='admin', username='uvr01')
            self.assertEqual(self.client.get(self.url + suffix).status_code, 403)
            self.auth['username'] = 'gestor'
        self.assertEqual(self.state['calls'], [])

    def test_native_maz_active_and_deactivation_gates(self):
        for ativo, inativado in ((False, None), (None, None), (1, None), ('true', None),
                                 (True, '__MAZ_AUSENTE__'), (True, '2026-12-01')):
            self.auth.update(maz_ativo=ativo, maz_inativado_em=inativado)
            self.assertEqual(self.client.get(self.url).status_code, 403)
            self.assertEqual(self.client.get('/esg/maz/').status_code, 403)
        self.assertEqual(self.auth['calls'], [])

    def test_database_gate_revocation_and_failure_closed(self):
        self.auth['db_role'] = 'auditor'
        self.assertEqual(self.client.get(self.url).status_code, 403)
        self.auth.update(db_role='admin', fail={'usuarios'})
        self.assertEqual(self.client.get(self.url).status_code, 403)
        self.assertEqual(self.state['calls'], [])

    def test_catalog_exact_no_new_definitions_or_results(self):
        response = self.client.get(self.url)
        self.assertEqual(response.status_code, 200)
        self.assertIn('no-store', response.headers['Cache-Control'])
        html = response.get_data(as_text=True)
        for d in criar_catalogo_maz().definicoes:
            self.assertIn('id="' + d.codigo + '"', html)
            self.assertIn(d.nome, html)
            self.assertIn(d.metodologia, html)
            for fonte in d.fontes_verificacao:
                self.assertIn(fonte, html)
        self.assertEqual(html.count('Resultado homologado: indisponível'), 16)
        self.assertEqual(html.count('Fonte integrada: não'), 16)
        self.assertEqual(html.count('Cálculo disponível: não'), 16)
        self.assertIn('K09: renda líquida', html)
        self.assertEqual(self.state['calls'], [])
        self.assertEqual(len(self.auth['calls']), 1)  # Apenas a reconferência ADMIN simulada.

    def test_dimension_and_definition_status_filters(self):
        for dim in ('ambiental', 'social', 'governanca'):
            html = self.client.get(self.url + '?dimensao=' + dim).get_data(as_text=True)
            for d in criar_catalogo_maz().definicoes:
                self.assertEqual('id="' + d.codigo + '"' in html, d.dimensao.value == dim)
        html = self.client.get(self.url + '?situacao=aprovado').get_data(as_text=True)
        self.assertIn('Nenhum indicador corresponde', html)
        html = self.client.get(self.url + '?situacao=proposto&dimensao=social').get_data(as_text=True)
        self.assertIn('4 indicadores na seleção', html)

    def test_independent_stages_without_promotion(self):
        for etapa, expected in (('definido', 16), ('motor_implementado', 1), ('motor_pendente', 15),
                                ('fonte_candidata', 8), ('fonte_integrada', 0),
                                ('calculo_disponivel', 0), ('resultado_homologado', 0)):
            html = self.client.get(self.url + '?etapa=' + etapa).get_data(as_text=True)
            self.assertIn(str(expected) + ' indicadores na seleção', html)
        html = self.client.get(self.url + '?etapa=motor_implementado').get_data(as_text=True)
        self.assertIn('id="K01"', html)
        self.assertIn('Motor: implementado', html)
        self.assertNotIn('id="K02"', html)

    def test_invalid_filters_rejected(self):
        for query in ('dimensao=x', 'situacao=homologado', 'etapa=publicar', 'etapa=__dict__',
                      'dimensao=%3Cscript%3E'):
            self.assertEqual(self.client.get(self.url + '?' + query).status_code, 400)

    def test_materiality_reuses_all_existing_themes(self):
        html = self.client.get(self.url + 'materialidade').get_data(as_text=True)
        self.assertEqual(html.count('data-tema='), 5)
        for nome, impacto, financeiro, codigos in TEMAS:
            for value in (nome, impacto, financeiro): self.assertIn(value, html)
            for codigo in codigos: self.assertIn('/esg-maz/#' + codigo, html)
        self.assertIn('sem pontuações, pesos, posições de matriz ou prioridades homologadas', html)
        self.assertEqual(self.state['calls'], [])

    def test_module_enabled_is_not_integrated_source(self):
        with self.app.test_request_context(self.url):
            catalogo, indicadores, fontes = construir_painel(self.app)
            self.assertEqual(catalogo, criar_catalogo_maz())
            self.assertEqual(tuple(i['definicao'].codigo for i in indicadores), CODIGOS)
            self.assertTrue(all(f['navegacao'] for f in fontes))
            self.assertTrue(all(f['dados'] == 'Não verificados nesta entrega' for f in fontes))
            self.assertFalse(any(i['fonte_integrada'] or i['calculo_disponivel'] or i['resultado_homologado'] for i in indicadores))
        self.app.config['ADMIN_EXECUCAO_ENABLED'] = False
        html = self.client.get(self.url).get_data(as_text=True)
        self.assertNotIn('href="/admin/portal/contratos/execucao"', html)
        self.assertIn('Fonte integrada: não', html)

    def test_source_failure_does_not_trigger_probes_or_queries(self):
        self.state['fail'] = {'fc_medicoes', 'fc_contratos', 'documentos'}
        html = self.client.get(self.url).get_data(as_text=True)
        self.assertIn('Dados operacionais: Não verificados nesta entrega', html)
        self.assertIn('Fonte operacional indisponível', html)
        self.assertEqual(self.state['calls'], [])

    def test_portal_navigation_and_canonical_pages_preserved(self):
        # Para renderizar o portal F01, libera somente o seu leitor sintético.
        from modulos.admin_portal import consultar
        with patch('modulos.admin_portal.consultar', lambda *args, **kwargs: []):
            html = self.client.get('/admin/portal/').get_data(as_text=True)
            self.assertIn('Consultar painel integrado ESG-MAZ', html)
            self.app.config['ADMIN_MAZ_ENABLED'] = False
            html = self.client.get('/admin/portal/').get_data(as_text=True)
            self.assertNotIn('Consultar painel integrado ESG-MAZ', html)
        for path in ('/esg/maz/', '/esg/maz/catalogo', '/esg/maz/materialidade'):
            self.assertEqual(self.client.get(path).status_code, 200)

    def test_protected_references_unchanged_and_no_calculator_or_candidate(self):
        manifest = json.loads((ROOT / 'modulos/esg/REFERENCIAS_F04.json').read_text(encoding='utf-8'))
        for ref in manifest['referencias_locais']:
            self.assertEqual(hashlib.sha256((ROOT / ref['arquivo']).read_bytes()).hexdigest(), ref['sha256'])
        self.client.get(self.url)
        for name in ('modulos.esg.maz.trcs', 'recic3_fisica_candidate', 'recic3_medicoes_candidate', 'maz_auth_candidate'):
            self.assertNotIn(name, sys.modules)
        html = self.client.get(self.url).get_data(as_text=True)
        for code in ('RF-1A', '10.2C', 'A31.02', '18D.3'): self.assertIn(code, html)

    def test_only_read_routes_no_publication_surface(self):
        for rule in self.app.url_map.iter_rules():
            if rule.endpoint.startswith('admin_maz.'):
                self.assertLessEqual(rule.methods, {'GET', 'HEAD', 'OPTIONS'})
                self.assertEqual(self.client.post(rule.rule).status_code, 405)
        for suffix in ('calcular', 'publicar', 'integrar', 'resultados'):
            self.assertEqual(self.client.get(self.url + suffix).status_code, 404)


if __name__ == '__main__':
    if '--preview' in sys.argv or '--export' in sys.argv:
        app, _, _ = harness()
        import psycopg2
        def no_database(*args, **kwargs): raise AssertionError('Banco real proibido na prévia F04')
        psycopg2.connect = no_database
        from flask import session
        @app.before_request
        def sessao_sintetica():
            session['_user_id'] = '7'
            session['_fresh'] = True
        @app.context_processor
        def banner(): return dict(previa_f04=True)
        if '--export' in sys.argv:
            dest = ROOT / '.local/f04_preview'
            dest.mkdir(parents=True, exist_ok=True)
            client = app.test_client()
            for name, path in (('portal', '/admin/portal/'), ('painel_maz', '/admin/portal/esg-maz/'),
                               ('materialidade', '/admin/portal/esg-maz/materialidade'),
                               ('ambiental', '/admin/portal/esg-maz/?dimensao=ambiental'),
                               ('contratos', '/admin/portal/contratos/?periodo=2026-12'),
                               ('execucao', '/admin/portal/contratos/execucao?periodo=2026-12')):
                response = client.get(path)
                assert response.status_code == 200, path
                (dest / (name + '.html')).write_text(response.get_data(as_text=True), encoding='utf-8')
            print('6 HTMLs isolados exportados para .local/f04_preview. Nenhum resultado ESG simulado.')
        else:
            print('PRÉVIA ISOLADA F04: http://127.0.0.1:5054/admin/portal/ — sem banco.')
            app.run(host='127.0.0.1', port=5054, debug=False)
    else:
        unittest.main()
