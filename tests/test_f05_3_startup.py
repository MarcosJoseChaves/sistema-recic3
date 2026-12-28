"""Regressões operacionais: importação real sem SQL e ativação independente."""
from contextlib import ExitStack, redirect_stdout, redirect_stderr
import importlib.util
import io
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from f05_2_support import guards, build, authenticated


def importar_app(env=None):
    spec = importlib.util.spec_from_file_location('recic3_f05_3_real_app', ROOT / 'app.py')
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    with patch.dict(os.environ, {'SECRET_KEY': 'somente-teste-f05-3', **(env or {})}, clear=True), patch('dotenv.load_dotenv'):
        spec.loader.exec_module(module)
    module.app.config['TESTING'] = True
    return module


class StartupTests(unittest.TestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        guards(self.stack)

    def test_real_import_health_first_request_and_setup_have_no_database(self):
        module = importar_app()
        c = module.app.test_client()
        self.assertEqual(c.get('/health').json, {'status': 'ok', 'servico': 'recic3'})
        self.assertEqual(c.get('/login').status_code, 200)
        self.assertEqual(c.get('/setup_banco').status_code, 410)
        self.assertEqual(c.get('/admin/portal/').status_code, 404)
        self.assertEqual(module.app.before_request_funcs.get(None, []), [])

    def test_configuration_error_never_logs_secret_or_its_prefix(self):
        sentinel = 'CREDENCIAL_FICTICIA_NUNCA_LOGAR'
        output = io.StringIO()
        with redirect_stdout(output), redirect_stderr(output), patch('cloudinary.config', side_effect=ValueError(sentinel)):
            with self.assertLogs(level='ERROR') as log:
                module = importar_app({'CLOUDINARY_URL': 'cloudinary://abc:' + sentinel + '@exemplo'})
        self.assertNotIn(sentinel, output.getvalue() + str(log.output) + str(module.cloudinary_setup_error))
        self.assertNotIn('abc', output.getvalue() + str(log.output))

    def test_ouvidoria_get_no_longer_seeds_or_reconciles(self):
        app, _, state = build()
        ns = state['namespace']
        with patch.dict(ns, {'garantir_tipologias_ouvidoria_iniciais': lambda: self.fail('Seed por GET')}):
            self.assertEqual(authenticated(app).get('/modulos/ouvidoria').status_code, 200)

    def test_portal_and_native_management_do_not_require_contract_consultations(self):
        app, _, _ = build(enabled=False, native=True)
        c = authenticated(app)
        self.assertEqual(c.get('/fiscalizacao-contratos').status_code, 200)
        self.assertEqual(c.get('/admin/portal/contratos/').status_code, 404)
        app.config['ADMIN_PORTAL_ENABLED'] = True
        self.assertEqual(c.get('/admin/portal/').status_code, 200)
        self.assertEqual(c.get('/admin/portal/esg-maz/').status_code, 404)

    def test_maz_without_contractual_schema_or_contract_modules(self):
        app, _, state = build(enabled=False, native=False)
        app.config.update(ADMIN_PORTAL_ENABLED=True, ADMIN_MAZ_ENABLED=True)
        state['fail'].update({'fc_contratos', 'fc_medicoes', 'fc_atestes', 'fc_documentos'})
        self.assertEqual(authenticated(app).get('/admin/portal/esg-maz/').status_code, 200)
        self.assertEqual(state['calls'], [])


if __name__ == '__main__':
    unittest.main()
