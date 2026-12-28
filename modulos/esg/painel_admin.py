"""F04: composição consultiva do catálogo existente. Sem SQL, cálculo ou promoção."""
from functools import wraps

from flask import Blueprint, abort, current_app, render_template, request, url_for
from flask_login import login_required

from .contratos import DimensaoESG, SituacaoIndicador
from .identidade import pode_consultar_maz, admin_consultivo_required
from .maz.catalogo import criar_catalogo_maz
from .nativo_consultivo import TEMAS


# Candidaturas de avaliação contextual, não novos vínculos metodológicos aprovados.
# Os requisitos oficiais continuam sendo os do catálogo; não se lêem dados aqui.
FONTES_CANDIDATAS = (
    ('associados', 'Cadastros de associados', ('K09a', 'K09b', 'K09c', 'K09d'),
     'coleta_seletiva', (),
     'Cadastro atual pode apoiar contexto social. Renda, horas, SST e participação não foram validadas; correspondência dos subcódigos K09 continua pendente.',
     'Cadastros → Gerenciar Associados'),
    ('financeiro', 'Financeiro', ('K04c', 'K08'), 'coleta_seletiva', (),
     'Registros financeiros exigem atribuição por natureza, pagador e competência. Faltam validação das fontes e massas aceitas para os indicadores que as exigem.',
     'Financeiro → Pesquisar Transações'),
    ('documentos', 'Documentos do RECIC3', ('K05', 'K06'), 'documentos', (),
     'Metadados podem apoiar rastreabilidade. Não constituem inventário de exigíveis nem comprovam prazo ou validação de cada obrigação.',
     'Consultar documentos'),
    ('contratos', 'Contratos e fiscalização', ('K05', 'K06'), 'admin_contratos.painel',
     ('ADMIN_CONTRATOS_ENABLED',),
     'Vínculos contratuais e fiscalizações são contexto candidato; exigibilidade, prazos e critérios ESG não estão integrados.',
     'Consultar contratos e fiscalização'),
    ('execucao', 'Medições e atestes', ('K05', 'K06', 'K08'), 'admin_contratos.execucao',
     ('ADMIN_CONTRATOS_ENABLED', 'ADMIN_EXECUCAO_ENABLED'),
     'Valores e evidências da execução são candidatos parciais. Medição não é pesagem, ateste não é pagamento e valores contratuais não são custos atribuídos validados.',
     'Consultar execução contratual'),
    ('documentos_contratuais', 'Documentos contratuais', ('K05', 'K06'),
     'admin_contratos.documentos_lista', ('ADMIN_CONTRATOS_ENABLED', 'ADMIN_EXECUCAO_ENABLED'),
     'Vínculos e metadados estão consultáveis quando habilitados. Conteúdo documental, completude dos exigíveis e prazos não foram validados para o MAZ.',
     'Consultar documentos contratuais'),
)

ETAPAS = (
    ('definido', 'Indicador definido'), ('motor_implementado', 'Motor implementado'),
    ('motor_pendente', 'Motor pendente'), ('fonte_candidata', 'Fonte candidata à avaliação'),
    ('fonte_integrada', 'Fonte integrada ao indicador'), ('calculo_disponivel', 'Cálculo disponível'),
    ('resultado_homologado', 'Resultado homologado'),
)


def painel_maz_disponivel(app):
    return (all(app.config.get(flag) is True for flag in
                ('ADMIN_PORTAL_ENABLED', 'ADMIN_MAZ_ENABLED', 'ESG_MAZ_NATIVE_ENABLED'))
            and 'admin_maz.painel' in app.view_functions and pode_consultar_maz())


def construir_painel(app):
    catalogo = criar_catalogo_maz()
    fontes = []
    for codigo, nome, indicadores, endpoint, flags, limite, acesso in FONTES_CANDIDATAS:
        registrado = endpoint in app.view_functions
        navegacao = registrado and all(app.config.get(flag) is True for flag in flags)
        fontes.append(dict(codigo=codigo, nome=nome, indicadores=indicadores,
                           componente_registrado=registrado, navegacao=navegacao,
                           link=url_for(endpoint) if navegacao else None,
                           acesso=acesso, limite=limite, dados='Não verificados nesta entrega',
                           integrada=False))
    indicadores = []
    for definicao in catalogo.definicoes:
        candidatas = tuple(f for f in fontes if definicao.codigo in f['indicadores'] and f['componente_registrado'])
        motor = definicao.codigo == 'K01'  # Mesmo recorte declarado pelo catálogo consultivo existente.
        indicadores.append(dict(definicao=definicao, candidatas=candidatas,
                                definido=True, motor_implementado=motor, motor_pendente=not motor,
                                fonte_candidata=bool(candidatas), fonte_integrada=False,
                                calculo_disponivel=False, resultado_homologado=False))
    return catalogo, tuple(indicadores), tuple(fontes)


def configurar_painel_admin_maz(app, exigir_admin):
    app.config.setdefault('ADMIN_MAZ_ENABLED', False)
    app.jinja_env.globals['painel_maz_disponivel'] = lambda: painel_maz_disponivel(app)
    bp = Blueprint('admin_maz', __name__)

    @bp.before_request
    def verificar_flags():
        if not all(current_app.config.get(flag) is True for flag in
                   ('ADMIN_PORTAL_ENABLED', 'ADMIN_MAZ_ENABLED', 'ESG_MAZ_NATIVE_ENABLED')):
            abort(404)

    @bp.after_request
    def nao_armazenar(response):
        response.headers['Cache-Control'] = 'no-store'
        return response

    def proteger(view):
        @login_required
        @admin_consultivo_required
        @wraps(view)
        def wrapped(*args, **kwargs):
            try:
                bloqueio = exigir_admin()
            except Exception:
                current_app.logger.warning('F04: conferência administrativa indisponível.')
                abort(403)
            return bloqueio if bloqueio is not None else view(*args, **kwargs)
        return wrapped

    def renderizar(materialidade=False):
        dimensao = request.args.get('dimensao', '')
        situacao = request.args.get('situacao', '')
        etapa = request.args.get('etapa', '')
        if (dimensao not in ('', *(d.value for d in DimensaoESG))
                or situacao not in ('', *(s.value for s in SituacaoIndicador))
                or etapa not in ('', *(e[0] for e in ETAPAS))):
            abort(400, 'Filtro ESG-MAZ inválido.')
        catalogo, todos, fontes = construir_painel(app)
        selecionados = tuple(i for i in todos
                             if (not dimensao or i['definicao'].dimensao.value == dimensao)
                             and (not situacao or i['definicao'].situacao.value == situacao)
                             and (not etapa or i[etapa]))
        return render_template('admin_maz.html', catalogo=catalogo, indicadores=selecionados,
                               todos=todos, fontes=fontes, temas=TEMAS, dimensao=dimensao,
                               situacao=situacao, etapa=etapa, etapas=ETAPAS,
                               dimensoes=DimensaoESG, situacoes=SituacaoIndicador,
                               materialidade=materialidade)

    @bp.get('/', strict_slashes=False)
    @proteger
    def painel():
        return renderizar()

    @bp.get('/materialidade')
    @proteger
    def materialidade():
        return renderizar(materialidade=True)

    app.register_blueprint(bp, url_prefix='/admin/portal/esg-maz')
