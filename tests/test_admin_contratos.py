"""F02/F05.2: serviços completos, SQL e sessão simulados, sem app.py/startup."""
import ast
import copy
from datetime import date
import hashlib
import json
import re
from pathlib import Path
import socket
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'tests'))
from test_admin_portal import authenticated, harness as harness_f01
from modulos.admin_consultas_contratuais import criar_blueprint_admin_contratos
from modulos.admin_consultas_contratuais.blueprint import data_valida
from modulos.admin_consultas_contratuais.consulta import ConexaoLeitura


def harness(enabled=True):
    app, auth = harness_f01()
    app.config['ADMIN_CONTRATOS_ENABLED'] = enabled
    contratos = [dict(id=1, numero_contrato='CT-001', objeto='Coleta de recicláveis',
                      empresa_id=11, empresa_nome='Associação sintética A', situacao='Vigente',
                      ativo=True, vigencia_inicio=date(2025, 1, 1), vigencia_fim=date(2026, 12, 31)),
                 dict(id=2, numero_contrato='CT-002', objeto='Iluminação pública',
                      empresa_id=12, empresa_nome='Empresa sintética B', situacao='Suspenso',
                      ativo=False, vigencia_inicio=None, vigencia_fim=None)]
    state = dict(calls=[], sessions=[], closed=0, rollback=0, fail=set(),
                 contratos=contratos,
                 aditivos=[dict(id=21, contrato_id=1, numero_contrato='CT-001', numero_termo='TA-001',
                                empresa_nome='Associação sintética A', tipo_aditivo='Prorrogação de prazo',
                                data_assinatura=date(2026, 2, 1), nova_vigencia_fim=date(2027, 12, 31), ativo=True)],
                 fiscalizacoes=[dict(id=31, contrato_id=1, numero_contrato='CT-001',
                                     empresa_nome='Associação sintética A', data_fiscalizacao=date(2026, 12, 10),
                                     tipo_fiscalizacao='Rotina', objeto_verificado='Coleta',
                                     servidor_nome='Fiscal sintético', status='Finalizada', resultado='Conforme'),
                                dict(id=32, contrato_id=2, numero_contrato='CT-002',
                                     empresa_nome='Empresa sintética B', data_fiscalizacao=date(2026, 11, 10),
                                     tipo_fiscalizacao='Rotina', objeto_verificado='Iluminação',
                                     servidor_nome='Fiscal sintético', status='Em elaboração', resultado=None)],
                 ocorrencias=[dict(id=41, contrato_id=1, fiscalizacao_id=31, numero_contrato='CT-001',
                                   titulo='Correção de relatório', status='Aberta', ativo=True,
                                   prazo_correcao=date(2026, 1, 1), vencida=True)])

    class Cursor:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def execute(self, sql, params=()):
            assert sql.lstrip().startswith('SELECT '), 'Somente consultas são autorizadas'
            state['calls'].append((sql, params))
            self.sql, self.params = sql, params
            if any('FROM ' + table in sql for table in state['fail']):
                raise RuntimeError('detalhe interno sintético')
        def fetchall(self):
            sql, params = self.sql, self.params
            if state.get('consulta_execucao'):
                rows = state['consulta_execucao'](sql, params)
                if rows is not NotImplemented:
                    return copy.deepcopy(rows)
            if 'FROM fc_contrato_responsaveis' in sql:
                return [dict(servidor_nome='Gestor sintético', tipo_responsabilidade='Gestor')]
            if 'FROM fc_contratos c' in sql:
                rows = state['contratos']
                if 'WHERE c.id = %s' in sql:
                    return copy.deepcopy([r for r in rows if r['id'] == params[0]])
                busca = params[0].lower()
                return copy.deepcopy([r for r in rows if busca in (r['numero_contrato'] + r['objeto'] + r['empresa_nome']).lower()])
            if 'FROM fc_aditivos a' in sql:
                name, cid = 'aditivos', params[8]
            elif 'FROM fc_fiscalizacoes f' in sql:
                name, cid = 'fiscalizacoes', params[7]
            elif 'FROM fc_ocorrencias o' in sql:
                name, cid = 'ocorrencias', params[8]
            else:
                raise AssertionError('Consulta inesperada: ' + sql)
            rows = [r for r in state[name] if cid is None or r['contrato_id'] == cid]
            if name == 'fiscalizacoes':
                rows = [r for r in rows if params[19] <= r['data_fiscalizacao'] <= params[21]]
            busca = (params[0] or '').strip('%').lower()
            return copy.deepcopy([r for r in rows if busca in (r.get('numero_contrato', '') + r.get('empresa_nome', '') + r.get('titulo', '')).lower()])
        def fetchone(self):
            rows = self.fetchall()
            return rows[0] if rows else None
        def close(self): pass

    class Connection:
        def set_session(self, **kwargs): state['sessions'].append(kwargs)
        def cursor(self, **kwargs): return Cursor()
        def rollback(self): state['rollback'] += 1
        def close(self): state['closed'] += 1
        def commit(self): raise AssertionError('Commit proibido')

    state['connect'] = Connection

    # O gate F01 é o controle existente extraído por AST; usa apenas mocks.
    app.register_blueprint(criar_blueprint_admin_contratos(Connection, auth['exigir_admin']), url_prefix='/admin/portal/contratos')
    return app, auth, state


class ContratosTests(unittest.TestCase):
    def setUp(self):
        def forbidden(*args, **kwargs): raise AssertionError('Rede proibida no F02')
        for target, name in ((socket.socket, 'connect'), (socket.socket, 'connect_ex'),
                             (socket, 'create_connection'), (socket, 'getaddrinfo')):
            p = patch.object(target, name, forbidden)
            p.start()
            self.addCleanup(p.stop)
        import psycopg2
        p = patch.object(psycopg2, 'connect', forbidden)
        p.start()
        self.addCleanup(p.stop)
        self.app, self.auth, self.state = harness()
        self.client = authenticated(self.app)
        self.url = '/admin/portal/contratos/?periodo=2026-12'

    def test_both_flags_required_and_no_queries(self):
        for flag in ('ADMIN_PORTAL_ENABLED', 'ADMIN_CONTRATOS_ENABLED'):
            self.app.config[flag] = False
            self.assertEqual(self.client.get(self.url).status_code, 404)
            self.app.config[flag] = True
        self.assertEqual(self.state['calls'], [])
        self.assertEqual(self.auth['calls'], [])

    def test_default_disabled_in_app_composition(self):
        tree = ast.parse((ROOT / 'app.py').read_text(encoding='utf-8'))
        text = ast.unparse(tree)
        self.assertIn("admin_portal_habilitado(os.getenv('ADMIN_CONTRATOS_ENABLED'))", text)

    def test_anonymous_roles_uvr_and_revocation(self):
        for path in ('/admin/portal/contratos/', '/admin/portal/contratos/contratos', '/admin/portal/contratos/contratos/1'):
            self.assertEqual(self.app.test_client().get(path).status_code, 302)
            for role in ('uvr', 'auditor', 'visitante'):
                self.auth['role'] = role
                self.assertEqual(self.client.get(path).status_code, 403)
            self.auth.update(role='admin', db_role='auditor')
            self.assertEqual(self.client.get(path).status_code, 403)
            self.auth.update(db_role='admin', username='uvr01')
            self.assertEqual(self.client.get(path).status_code, 403)
            self.auth['username'] = 'gestor'
        self.assertEqual(self.state['calls'], [])

    def test_authorization_failure_is_closed(self):
        self.auth['fail'] = {'usuarios'}
        self.assertEqual(self.client.get(self.url).status_code, 403)
        self.assertEqual(self.state['calls'], [])

    def test_service_queries_readonly_close_and_no_uvr_restriction(self):
        response = self.client.get(self.url + '&uvr=UVR+real+A')
        self.assertEqual(response.status_code, 200)
        html = response.get_data(as_text=True)
        for value in ('CT-001', 'CT-002', 'Iluminação pública', 'TA-001', 'Correção de relatório'):
            self.assertIn(value, html)
        self.assertIn('no-store', response.headers['Cache-Control'])
        self.assertEqual(len(self.state['calls']), 4)
        self.assertEqual(self.state['closed'], 4)
        self.assertEqual(self.state['rollback'], 4)
        for session in self.state['sessions']:
            self.assertEqual(session, dict(readonly=True, autocommit=False))
        for sql, params in self.state['calls']:
            self.assertNotIn('uvr', sql.lower())
            self.assertNotIn('UVR real A', params)

    def test_real_contract_relations_detail_and_period(self):
        response = self.client.get('/admin/portal/contratos/contratos/1?periodo=2026-12')
        self.assertEqual(response.status_code, 200)
        html = response.get_data(as_text=True)
        self.assertIn('Gestor sintético', html)
        self.assertIn('TA-001', html)
        self.assertIn('Fiscalização vinculada #31', html)
        self.assertNotIn('CT-002', html)
        for sql, params in self.state['calls']:
            if 'FROM fc_fiscalizacoes f' in sql:
                self.assertEqual(params[7:9], (1, 1))
                self.assertEqual(params[19:23], (date(2026, 12, 1), date(2026, 12, 1), date(2026, 12, 31), date(2026, 12, 31)))
        self.assertEqual(self.state['closed'], 4)

    def test_missing_sources_and_zero_are_distinct(self):
        self.state.update(aditivos=[], ocorrencias=[], fail={'fc_fiscalizacoes'})
        html = self.client.get(self.url).get_data(as_text=True)
        self.assertIn('>0</div>', html)
        self.assertIn('Fiscalizações indisponíveis', html)
        self.assertIn('Nenhum termo aditivo encontrado', html)
        self.assertIn('Obrigações: fonte de consulta indisponível', html)
        self.assertNotIn('detalhe interno sintético', html)
        self.assertEqual(self.state['closed'], 4)

    def test_missing_dependency_preserves_f01(self):
        with patch('modulos.admin_consultas_contratuais.blueprint.criar_servicos', side_effect=ImportError('ausente')):
            response = self.client.get(self.url)
            self.assertEqual(response.status_code, 200)
            self.assertIn('Contratos indisponíveis', response.get_data(as_text=True))
            self.assertEqual(self.client.get('/admin/portal/').status_code, 200)

    def test_navigation_from_f01_keeps_period_without_uvr(self):
        html = self.client.get('/admin/portal/?periodo=2024-02&uvr=UVR+real+A').get_data(as_text=True)
        self.assertIn('/admin/portal/contratos/?periodo=2024-02', html)
        self.app.config['ADMIN_CONTRATOS_ENABLED'] = False
        html = self.client.get('/admin/portal/').get_data(as_text=True)
        self.assertNotIn('Consultar contratos e instrumentos', html)

    def test_no_write_routes_or_service_methods(self):
        for rule in self.app.url_map.iter_rules():
            if rule.endpoint.startswith('admin_contratos.'):
                self.assertLessEqual(rule.methods, {'GET', 'HEAD', 'OPTIONS'})
                self.assertEqual(self.client.post(re.sub(r'<int:[^>]+>', '1', rule.rule)).status_code, 405)
        for path in ('contratos/novo', 'contratos/1/editar', 'empresas/nova', 'fiscalizacoes/nova'):
            self.assertEqual(self.client.get('/admin/portal/contratos/' + path).status_code, 404)
        from modulos.admin_consultas_contratuais.consulta import criar_servicos
        for service in criar_servicos(lambda: self.fail('Conexão inesperada')).values():
            self.assertFalse(hasattr(service, 'criar'))
            self.assertFalse(hasattr(service, 'atualizar'))

    def test_invalid_inputs_and_parameterized_search(self):
        for query in ('periodo=0000-01', 'periodo=2026-13', 'periodo=x', 'busca=' + 'x' * 201):
            self.assertEqual(self.client.get('/admin/portal/contratos/?' + query).status_code, 400)
        self.assertEqual(self.client.get('/admin/portal/contratos/contratos/999').status_code, 404)
        response = self.client.get(self.url + '&busca=%27%3BDELETE+FROM+usuarios')
        self.assertEqual(response.status_code, 200)
        for sql, params in self.state['calls']:
            self.assertNotIn(';DELETE', sql)

    def test_html_escaping_and_invalid_dates(self):
        self.state['contratos'][0].update(objeto='<script>alert(1)</script>', vigencia_inicio='data inválida')
        html = self.client.get(self.url).get_data(as_text=True)
        self.assertIn('&lt;script&gt;', html)
        self.assertNotIn('<script>alert', html)
        self.assertIn('Vigência original: Indisponível', html)
        self.assertIsNone(data_valida('2026-02-30'))
        self.assertIsNone(data_valida(0))


    def test_readonly_connection_cleanup_on_error(self):
        class BadConnection:
            closed = False
            def set_session(self, **kwargs): raise RuntimeError('set_session falhou')
            def close(self): self.closed = True
        raw = BadConnection()
        with self.assertRaises(RuntimeError): ConexaoLeitura(raw)
        self.assertTrue(raw.closed)


if __name__ == '__main__':
    if '--preview' in sys.argv or '--export' in sys.argv:
        app, _, _ = harness()
        from flask import session
        @app.before_request
        def sessao_sintetica():
            session['_user_id'] = '7'
            session['_fresh'] = True
        @app.context_processor
        def identificar_previa():
            return dict(previa_f02=True)
        if '--export' in sys.argv:
            destination = ROOT / '.local/f02_preview'
            destination.mkdir(parents=True, exist_ok=True)
            client = app.test_client()
            for filename, path in (('portal.html', '/admin/portal/?periodo=2026-12'),
                                   ('contratos.html', '/admin/portal/contratos/?periodo=2026-12'),
                                   ('contrato_1.html', '/admin/portal/contratos/contratos/1?periodo=2026-12')):
                response = client.get(path)
                assert response.status_code == 200
                (destination / filename).write_text(response.get_data(as_text=True), encoding='utf-8')
            print('HTMLs sintéticos exportados para .local/f02_preview; links interativos exigem --preview.')
        else:
            print('PRÉVIA SINTÉTICA F02 — http://127.0.0.1:5052/admin/portal/ — sem banco.')
            app.run(host='127.0.0.1', port=5052, debug=False)
    else:
        unittest.main()
