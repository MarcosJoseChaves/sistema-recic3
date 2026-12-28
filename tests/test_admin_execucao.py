"""F03/F05.2: serviços completos, conexão e dados sintéticos; rede bloqueada."""
import ast
import copy
from datetime import date
from decimal import Decimal
import hashlib
import json
from pathlib import Path
import re
import socket
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'tests'))
from test_admin_contratos import harness as harness_f02
from test_admin_portal import authenticated


def harness(enabled=True):
    app, auth, state = harness_f02()
    app.config['ADMIN_EXECUCAO_ENABLED'] = enabled
    medidas = [dict(id=51, contrato_id=1, numero_contrato='CT-001', numero_medicao=1,
                    empresa_nome='Associação sintética A', competencia=date(2026, 12, 1),
                    periodo_inicio=date(2026, 12, 1), periodo_fim=date(2026, 12, 31),
                    versao=1, atual=True, ativo=True, status='Aprovada',
                    valor_bruto=Decimal('100'), valor_liquido=Decimal('80')),
               dict(id=52, contrato_id=2, numero_contrato='CT-002', numero_medicao=2,
                    empresa_nome='Empresa sintética B', competencia=date(2026, 11, 1),
                    versao=1, atual=False, ativo=False, status='Cancelada',
                    valor_bruto=None, valor_liquido=None)]
    atestes = [dict(id=61, medicao_id=51, contrato_id=1, numero_contrato='CT-001', numero_medicao=1,
                   numero_ateste=1, medicao_versao=1, empresa_nome='Associação sintética A',
                   competencia=date(2026, 12, 1), data_ateste=date(2026, 12, 20),
                   valor_atestado=Decimal('0'), status='Encaminhado para pagamento', ativo=True,
                   atestador_nome='Atestador sintético', parecer='Execução verificada'),
               dict(id=62, medicao_id=99, contrato_id=1, numero_contrato='CT-001', numero_medicao=9,
                   numero_ateste=2, competencia=date(2026, 12, 1), valor_atestado=Decimal('0'),
                   status='Em elaboração', ativo=True)]
    documentos = [dict(id=71, contrato_id=1, numero_contrato='CT-001', empresa_nome='Associação sintética A',
                       titulo='Relatório comprobatório', categoria='Relatório de execução',
                       nome_original='relatorio_sintetico.pdf', mime_type='application/pdf',
                       extensao='pdf', tamanho_bytes=0, ativo=True,
                       armazenamento_chave='CHAVE_PRIVADA_NAO_EXIBIR')]
    state.update(medicoes=medidas, atestes=atestes, documentos=documentos,
                 itens=[dict(id=81, medicao_id=51, descricao='Serviço por unidade contratual',
                             unidade='t', quantidade_medida=Decimal('0.000'), valor_medido=Decimal('0'), ativo=True),
                        dict(id=82, medicao_id=51, descricao='Horas contratuais', unidade='h',
                             quantidade_medida=Decimal('2.5'), valor_medido=Decimal('100'), ativo=True)],
                 ajustes=[dict(id=91, medicao_id=51, tipo_ajuste='Desconto', descricao='Ajuste documentado',
                               valor=Decimal('20'), fiscalizacao_id=31, ocorrencia_id=41, ativo=True)],
                 medicao_documentos=[dict(id=101, medicao_id=51, documento_id=71,
                                         titulo='Relatório comprobatório', documento_categoria='Relatório de execução', ativo=True)],
                 ateste_documentos=[dict(id=111, ateste_id=61, documento_id=71,
                                        titulo='Relatório comprobatório', categoria='Relatório de execução', ativo=True)],
                 notas=[])

    def consulta(sql, params):
        if 'FROM fc_medicoes m' in sql:
            if 'WHERE m.id=%s' in sql:
                return [m for m in state['medicoes'] if m['id'] == params[0]]
            rows = [m for m in state['medicoes'] if (params[7] is None or m['contrato_id'] == params[7])
                    and (params[11] is None or m['competencia'] == params[11])]
        elif 'FROM fc_atestes a' in sql:
            if 'WHERE a.id=%s' in sql:
                return [a for a in state['atestes'] if a['id'] == params[0]]
            rows = [a for a in state['atestes'] if (params[10] is None or a['contrato_id'] == params[10])
                    and (params[14] is None or a['competencia'] == params[14])]
        elif 'FROM fc_documentos d' in sql:
            if 'WHERE d.id = %s' in sql:
                return [d for d in state['documentos'] if d['id'] == params[0]]
            rows = [d for d in state['documentos'] if params[8] is None or d['contrato_id'] == params[8]]
        elif 'FROM fc_medicao_itens' in sql:
            return [i for i in state['itens'] if i['medicao_id'] == params[0]]
        elif 'FROM fc_medicao_ajustes' in sql:
            return [a for a in state['ajustes'] if a['medicao_id'] == params[0]]
        elif 'FROM fc_medicao_documentos' in sql:
            return [d for d in state['medicao_documentos'] if d['medicao_id'] == params[0]]
        elif 'FROM fc_ateste_documentos' in sql:
            return [d for d in state['ateste_documentos'] if d['ateste_id'] == params[0]]
        elif 'FROM fc_ateste_notas_fiscais n ' in sql:
            return [n for n in state['notas'] if n['ateste_id'] == params[0]]
        elif 'FROM fc_medicao_eventos' in sql or 'FROM fc_ateste_eventos' in sql:
            return []
        elif 'FROM fc_medicoes WHERE contrato_id=' in sql:
            return [m for m in state['medicoes'] if m['contrato_id'] == params[0] and m['numero_medicao'] == params[1]]
        else:
            return NotImplemented
        busca = str(params[0]).strip('%').lower()
        return [r for r in rows if busca in (r.get('numero_contrato', '') + r.get('empresa_nome', '')
                                             + r.get('titulo', '') + str(r.get('numero_medicao', ''))).lower()]
    state['consulta_execucao'] = consulta
    return app, auth, state


class ExecucaoTests(unittest.TestCase):
    def setUp(self):
        def forbidden(*args, **kwargs): raise AssertionError('Rede ou banco real proibido')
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
        self.url = '/admin/portal/contratos/execucao?periodo=2026-12'
        self.paths = ['/admin/portal/contratos/' + p for p in
                      ('execucao', 'medicoes', 'atestes', 'documentos', 'medicoes/51', 'atestes/61', 'documentos/71')]

    def test_disabled_default_all_flags_no_queries(self):
        for flag in ('ADMIN_PORTAL_ENABLED', 'ADMIN_CONTRATOS_ENABLED', 'ADMIN_EXECUCAO_ENABLED'):
            self.app.config[flag] = False
            for path in self.paths:
                self.assertEqual(self.client.get(path).status_code, 404)
            self.app.config[flag] = True
        self.assertEqual(self.state['calls'], [])
        text = (ROOT / 'app.py').read_text(encoding='utf-8')
        self.assertIn("admin_portal_habilitado(os.getenv('ADMIN_EXECUCAO_ENABLED'))", text)

    def test_authentication_admin_gate_and_revocation(self):
        for path in self.paths:
            self.assertEqual(self.app.test_client().get(path).status_code, 302)
            self.auth['role'] = 'uvr'
            self.assertEqual(self.client.get(path).status_code, 403)
            self.auth.update(role='admin', db_role='auditor')
            self.assertEqual(self.client.get(path).status_code, 403)
            self.auth.update(db_role='admin', username='uvr01')
            self.assertEqual(self.client.get(path).status_code, 403)
            self.auth.update(username='gestor', fail={'usuarios'})
            self.assertEqual(self.client.get(path).status_code, 403)
            self.auth['fail'] = set()
        self.assertEqual(self.state['calls'], [])

    def test_real_list_queries_competence_and_readonly(self):
        response = self.client.get(self.url + '&contrato_id=1&uvr=qualquer')
        self.assertEqual(response.status_code, 200)
        self.assertIn('no-store', response.headers['Cache-Control'])
        for sql, params in self.state['calls']:
            self.assertTrue(sql.lstrip().startswith('SELECT '))
            self.assertNotIn('uvr', sql.lower())
            if 'FROM fc_medicoes m' in sql:
                self.assertEqual(params[7], 1)
                self.assertEqual(params[11], date(2026, 12, 1))
                self.assertEqual(params[21], 'todas')
            elif 'FROM fc_atestes a' in sql:
                self.assertEqual(params[10], 1)
                self.assertEqual(params[14], date(2026, 12, 1))
            elif 'FROM fc_documentos d' in sql:
                self.assertEqual(params[8], 1)
                self.assertNotIn(date(2026, 12, 1), params)
        self.assertEqual(self.state['closed'], 3)
        self.assertEqual(self.state['rollback'], 3)
        self.assertTrue(all(s == dict(readonly=True, autocommit=False) for s in self.state['sessions']))

    def test_medicao_detail_units_zero_and_explicit_relations(self):
        response = self.client.get('/admin/portal/contratos/medicoes/51?periodo=2026-12')
        self.assertEqual(response.status_code, 200)
        html = response.get_data(as_text=True)
        for text in ('>0.000<', '>t<', '>h<', 'Fiscalização vinculada #31', 'Ocorrência vinculada #41',
                     '/documentos/71?', '/atestes/61?', 'Ajuste documentado'):
            self.assertIn(text, html)
        self.assertNotIn('/atestes/62?', html)  # Mesmos contrato/mês, medição diferente.
        self.assertEqual(self.state['closed'], 2)

    def test_ateste_notes_zero_and_not_payment(self):
        response = self.client.get('/admin/portal/contratos/atestes/61')
        self.assertEqual(response.status_code, 200)
        html = response.get_data(as_text=True)
        self.assertIn('Valor atestado: 0', html)
        self.assertIn('Total das notas ativas: 0.00', html)
        self.assertIn('não comprovam pagamento', html)
        self.assertIn('/medicoes/51?', html)
        self.assertIn('/documentos/71?', html)
        self.assertEqual(self.state['closed'], 1)

    def test_document_metadata_no_storage_key_or_file_access(self):
        response = self.client.get('/admin/portal/contratos/documentos/71')
        self.assertEqual(response.status_code, 200)
        html = response.get_data(as_text=True)
        self.assertIn('Tamanho em bytes: 0', html)
        self.assertIn('application/pdf', html)
        self.assertIn('download do arquivo indisponíveis', html)
        self.assertNotIn('CHAVE_PRIVADA_NAO_EXIBIR', html)
        self.assertEqual(self.client.get('/admin/portal/contratos/documentos/71/arquivo').status_code, 404)

    def test_partial_failure_differs_from_zero(self):
        self.state.update(atestes=[], fail={'fc_medicoes'})
        html = self.client.get(self.url).get_data(as_text=True)
        self.assertIn('Medições indisponíveis', html)
        self.assertIn('Nenhum ateste encontrado', html)
        self.assertIn('>0</div>', html)
        self.assertIn('Relatório comprobatório', html)
        self.assertNotIn('detalhe interno sintético', html)
        self.assertEqual(self.client.get('/admin/portal/contratos/').status_code, 200)

    def test_missing_dependency_is_local_to_source(self):
        from modulos.admin_consultas_contratuais.consulta import consultar_execucao
        def mixed(conectar, fonte, metodo, *args, **kwargs):
            if fonte == 'documentos': raise ImportError('dependência sintética ausente')
            return consultar_execucao(conectar, fonte, metodo, *args, **kwargs)
        with patch('modulos.admin_consultas_contratuais.execucao.consultar_execucao', side_effect=mixed):
            html = self.client.get(self.url).get_data(as_text=True)
        self.assertIn('Documentos indisponíveis', html)
        self.assertIn('Medição 1', html)
        self.assertIn('Ateste 1', html)

    def test_detail_not_found_invalid_id_and_source_unavailable(self):
        for tipo in ('medicoes', 'atestes', 'documentos'):
            self.assertEqual(self.client.get('/admin/portal/contratos/' + tipo + '/999').status_code, 404)
            self.assertEqual(self.client.get('/admin/portal/contratos/' + tipo + '/0').status_code, 404)
        self.state['fail'] = {'fc_medicoes'}
        response = self.client.get('/admin/portal/contratos/medicoes/51')
        self.assertEqual(response.status_code, 200)
        self.assertIn('Detalhe indisponível', response.get_data(as_text=True))

    def test_invalid_inputs_and_parameterized_search(self):
        for query in ('periodo=0000-01', 'periodo=2026-13', 'contrato_id=-1', 'contrato_id=0',
                      'contrato_id=abc', 'contrato_id=9223372036854775808', 'busca=' + 'a' * 201):
            self.assertEqual(self.client.get('/admin/portal/contratos/execucao?' + query).status_code, 400)
        self.assertEqual(self.client.get(self.url + '&busca=%27%3BDELETE+FROM+usuarios').status_code, 200)
        self.assertTrue(any(';DELETE' in str(params) for _, params in self.state['calls']))
        self.assertTrue(all(';DELETE' not in sql for sql, _ in self.state['calls']))

    def test_html_numeric_missing_values_and_real_competence(self):
        self.state['itens'][0].update(descricao='<script>proibido</script>', quantidade_medida='NaN')
        html = self.client.get('/admin/portal/contratos/medicoes/51').get_data(as_text=True)
        self.assertIn('&lt;script&gt;', html)
        self.assertNotIn('<script>', html)
        self.assertIn('Indisponível', html)
        html = self.client.get('/admin/portal/contratos/medicoes/52?periodo=2026-12').get_data(as_text=True)
        self.assertIn('Competência: 01/11/2026', html)
        self.assertIn('Valor líquido contratual: Indisponível', html)

    def test_navigation_and_weighing_remains_unavailable(self):
        html = self.client.get('/admin/portal/').get_data(as_text=True)
        self.assertIn('Consultar execução contratual', html)
        html = self.client.get('/admin/portal/contratos/contratos/1?periodo=2026-12').get_data(as_text=True)
        self.assertIn('/execucao?periodo=2026-12&amp;contrato_id=1', html)
        self.assertIn('sem restrição por UVR', html)
        html = self.client.get(self.url).get_data(as_text=True)
        self.assertIn('pesagens reais pendente de etapa específica', html)
        self.app.config['ADMIN_EXECUCAO_ENABLED'] = False
        html = self.client.get('/admin/portal/').get_data(as_text=True)
        self.assertNotIn('Consultar execução contratual', html)

    def test_no_write_routes_or_candidates_and_provenance(self):
        for rule in self.app.url_map.iter_rules():
            if rule.endpoint.startswith('admin_contratos.'):
                self.assertLessEqual(rule.methods, {'GET', 'HEAD', 'OPTIONS'})
                self.assertEqual(self.client.post(re.sub(r'<int:[^>]+>', '1', rule.rule)).status_code, 405)



if __name__ == '__main__':
    if '--preview' in sys.argv or '--export' in sys.argv:
        app, _, _ = harness()
        import psycopg2
        def no_database(*args, **kwargs): raise AssertionError('Banco real proibido na prévia')
        psycopg2.connect = no_database
        from flask import session
        @app.before_request
        def sessao_sintetica():
            session['_user_id'] = '7'
            session['_fresh'] = True
        @app.context_processor
        def banner(): return dict(previa_f03=True)
        if '--export' in sys.argv:
            dest = ROOT / '.local/f03_preview'
            dest.mkdir(parents=True, exist_ok=True)
            client = app.test_client()
            for name, path in (('portal', '/admin/portal/'), ('contratos', '/admin/portal/contratos/'),
                               ('execucao', '/admin/portal/contratos/execucao'), ('medicao', '/admin/portal/contratos/medicoes/51'),
                               ('ateste', '/admin/portal/contratos/atestes/61'), ('documento', '/admin/portal/contratos/documentos/71')):
                response = client.get(path + '?periodo=2026-12')
                assert response.status_code == 200, path
                (dest / (name + '.html')).write_text(response.get_data(as_text=True), encoding='utf-8')
            print('6 HTMLs sintéticos exportados para .local/f03_preview.')
        else:
            print('PRÉVIA F03 SINTÉTICA: http://127.0.0.1:5053/admin/portal/ — sem banco.')
            app.run(host='127.0.0.1', port=5053, debug=False)
    else:
        unittest.main()
