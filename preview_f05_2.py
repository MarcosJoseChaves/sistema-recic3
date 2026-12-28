"""Prévia local integrada com telas reais e registros exclusivamente sintéticos."""
from contextlib import ExitStack
from pathlib import Path
import socket
import sys
from urllib.parse import urlsplit
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / 'tests'))
from f05_2_support import authenticated, build, forbidden, guards

PAGES = (
    ('modulos', '/'), ('portal', '/admin/portal/?periodo=2026-12'),
    ('contratos', '/admin/portal/contratos/?periodo=2026-12'),
    ('contrato_1', '/admin/portal/contratos/contratos/1?periodo=2026-12'),
    ('execucao', '/admin/portal/contratos/execucao?periodo=2026-12'),
    ('medicao_51', '/admin/portal/contratos/medicoes/51?periodo=2026-12'),
    ('ateste_61', '/admin/portal/contratos/atestes/61?periodo=2026-12'),
    ('maz', '/admin/portal/esg-maz/'), ('materialidade', '/admin/portal/esg-maz/materialidade'),
    ('gestao', '/fiscalizacao-contratos'), ('empresas', '/fiscalizacao-contratos/empresas'),
    ('gestao_contratos', '/fiscalizacao-contratos/contratos'),
    ('coleta', '/modulos/coleta-seletiva'), ('ouvidoria', '/modulos/ouvidoria'),
    ('auditoria', '/modulos/auditoria'), ('entrega', '/modulos/entrega-documentos'),
    ('documentos', '/documentos'),
)


if __name__ == '__main__':
    from flask import abort, request, session
    with ExitStack() as stack:
        guards(stack, network=False)
        # O servidor aceita navegação local; nenhuma conexão de saída é permitida.
        for target, name in ((socket.socket, 'connect'), (socket.socket, 'connect_ex'), (socket, 'create_connection')):
            stack.enter_context(patch.object(target, name, forbidden))
        app, _, _ = build()
        adapter = app.url_map.bind('localhost')
        allowed = {adapter.match(urlsplit(path).path, method='GET')[0] for _, path in PAGES}

        def sessao_sintetica():
            if request.method not in {'GET', 'HEAD', 'OPTIONS'}:
                abort(405, 'A prévia é somente leitura.')
            if request.endpoint in {'static', 'fiscalizacao_contratos.static', 'maz.static'}:
                if not request.view_args.get('filename', '').startswith(('css/', 'js/')):
                    abort(404)
            elif request.endpoint not in allowed:
                abort(404, 'Fora do recorte sintético desta prévia.')
            session['_user_id'] = '7'
            session['_fresh'] = True
        app.before_request_funcs.setdefault(None, []).insert(0, sessao_sintetica)

        if '--export' in sys.argv:
            destination = ROOT / '.local/f05_2_preview'
            destination.mkdir(parents=True, exist_ok=True)
            client = authenticated(app)
            for name, path in PAGES:
                response = client.get(path)
                assert response.status_code == 200, (path, response.status_code)
                (destination / (name + '.html')).write_text(response.get_data(as_text=True), encoding='utf8')
            print(f'{len(PAGES)} telas reais com dados sintéticos exportadas para {destination}')
        else:
            print('PRÉVIA INTEGRADA SINTÉTICA — http://127.0.0.1:5055/ — sem banco ou escrita.')
            app.run(host='127.0.0.1', port=5055, debug=False, use_reloader=False)
