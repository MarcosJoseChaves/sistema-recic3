"""Regressões da composição real; SQL e integrações externas são simulados."""
from contextlib import ExitStack
import re
import unittest
from unittest.mock import patch

from f05_2_support import ROOT, authenticated, build, guards


class IntegracaoTests(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        guards(self.stack)
        self.app, self.auth, self.state = build()
        self.client = authenticated(self.app)

    def test_existing_login_session_and_home_card(self):
        self.assertEqual(self.app.test_client().get('/admin/portal/').status_code, 302)
        self.assertIn('/login', self.app.test_client().get('/admin/portal/').location)
        html = self.client.get('/').get_data(as_text=True)
        for name in ('Coleta Seletiva', 'Ouvidoria', 'Auditoria', 'Entrega de documentos', 'ADMIN integrado'):
            self.assertIn(name, html)
        self.assertIn('/admin/portal/', html)
        self.assertNotIn('maz_candidate', html)

    def test_actual_legacy_pages_preserved(self):
        for path in ('/modulos/coleta-seletiva', '/modulos/ouvidoria',
                     '/modulos/auditoria', '/modulos/entrega-documentos', '/documentos'):
            with self.subTest(path=path):
                response = self.client.get(path)
                self.assertEqual(response.status_code, 200)
                self.assertIn('<html', response.get_data(as_text=True).lower())

    def test_new_defaults_off_and_native_not_registered(self):
        app, _, _ = build(enabled=False, native=False)
        c = authenticated(app)
        self.assertEqual(c.get('/').status_code, 200)
        self.assertNotIn('ADMIN integrado', c.get('/').get_data(as_text=True))
        for path in ('/admin/portal/', '/admin/portal/contratos/', '/admin/portal/esg-maz/', '/fiscalizacao-contratos'):
            self.assertEqual(c.get(path).status_code, 404)
        self.assertFalse(any(r.endpoint.startswith('fiscalizacao_contratos.') for r in app.url_map.iter_rules()))

    def test_two_namespaces_real_services_and_related_records(self):
        for path, expected in (
            ('/admin/portal/contratos/?periodo=2026-12', 'CT-001'),
            ('/admin/portal/contratos/contratos/1?periodo=2026-12', 'TA-001'),
            ('/admin/portal/contratos/medicoes/51?periodo=2026-12', 'Horas contratuais'),
            ('/admin/portal/contratos/atestes/61?periodo=2026-12', 'Atestador sintético'),
            ('/fiscalizacao-contratos', 'Fiscalização de Contratos'),
            ('/fiscalizacao-contratos/contratos', 'CT-001'),
            ('/fiscalizacao-contratos/empresas', 'Associação sintética A')):
            with self.subTest(path=path):
                response = self.client.get(path)
                self.assertEqual(response.status_code, 200)
                self.assertIn(expected, response.get_data(as_text=True))
        self.assertTrue(self.state['sessions'])
        self.assertTrue(all(s.get('readonly') is True for s in self.state['sessions']))

    def test_roles_and_revocation_cover_both_namespaces(self):
        paths = ('/admin/portal/', '/admin/portal/contratos/', '/admin/portal/esg-maz/', '/fiscalizacao-contratos')
        for role in ('uvr', 'auditor', 'visitante'):
            self.auth.update(role=role, db_role=role)
            for path in paths:
                self.assertEqual(self.client.get(path).status_code, 403)
        self.auth.update(role='admin', db_role='auditor')
        for path in paths:
            self.assertEqual(self.client.get(path).status_code, 403)
        self.auth.update(role='admin', db_role='admin', username='uvr01')
        for path in paths:
            self.assertEqual(self.client.get(path).status_code, 403)

    def test_legacy_auditor_permission_unchanged(self):
        self.auth.update(role='auditor', db_role='auditor')
        self.assertEqual(self.client.get('/modulos/auditoria').status_code, 200)
        self.assertEqual(self.client.get('/fiscalizacao-contratos').status_code, 403)

    def test_native_write_flag_csrf_and_synthetic_create(self):
        path = '/fiscalizacao-contratos/empresas/nova'
        self.assertEqual(self.client.post(path).status_code, 404)
        self.app.config['FISCALIZACAO_CONTRATOS_WRITE_ENABLED'] = True
        self.assertEqual(self.client.post(path).status_code, 400)
        form = self.client.get(path).get_data(as_text=True)
        token = re.search(r'name="csrf_token" value="([a-f0-9]{64})"', form).group(1)
        data = dict(cnpj='11222333000181', razao_social='Empresa sintética', cep='85960000')
        self.assertEqual(self.client.post(path, data={**data, 'csrf_token': 'invalido'}).status_code, 400)
        with patch('modulos.fiscalizacao_contratos.services.empresas_service.EmpresaService.criar', return_value=17) as create:
            response = self.client.post(path, data={**data, 'csrf_token': token})
            self.assertEqual(response.status_code, 302)
            self.assertIn('/empresas/17', response.location)
            self.assertEqual(create.call_args.args[1], 7)
        self.app.config['FISCALIZACAO_CONTRATOS_ENABLED'] = False
        self.assertEqual(self.client.get(path).status_code, 404)

    def test_maz_gates_and_no_official_results(self):
        response = self.client.get('/admin/portal/esg-maz/')
        self.assertEqual(response.status_code, 200)
        self.assertIn('Resultado homologado: indisponível', response.get_data(as_text=True))
        self.auth['maz_ativo'] = False
        self.assertEqual(self.client.get('/admin/portal/esg-maz/').status_code, 403)
        self.assertEqual(self.client.get('/esg/maz/').status_code, 403)
        self.assertEqual(self.client.get('/admin/portal/').status_code, 200)

    def test_all_admin_consultations_are_get_only(self):
        rules = [r for r in self.app.url_map.iter_rules() if r.endpoint.startswith(('admin_portal.', 'admin_contratos.', 'admin_maz.'))]
        self.assertEqual(len(rules), 13)
        for r in rules:
            self.assertLessEqual(r.methods, {'GET', 'HEAD', 'OPTIONS'})
        self.assertEqual(self.client.post('/admin/portal/contratos/execucao').status_code, 405)


if __name__ == '__main__':
    unittest.main()
