"""Adaptação de leitura; os SELECTs pertencem aos serviços reaproveitados."""


class ConexaoLeitura:
    """Fecha também conexões dos serviços que usam apenas o contexto psycopg2."""
    def __init__(self, conexao):
        self.conexao = conexao
        self.fechada = False
        try:
            conexao.set_session(readonly=True, autocommit=False)
        except Exception:
            conexao.close()
            raise

    def cursor(self, *args, **kwargs):
        return self.conexao.cursor(*args, **kwargs)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    def close(self):
        if not self.fechada:
            self.fechada = True
            try:
                self.conexao.rollback()
            finally:
                self.conexao.close()


class ServicoLeitura:
    """Expõe só consultas; nunca entrega métodos de escrita às telas ADMIN."""
    def __init__(self, servico):
        self._servico = servico

    def listar(self, *args, **kwargs):
        return self._servico.listar(*args, **kwargs)

    def obter(self, *args, **kwargs):
        return self._servico.obter(*args, **kwargs)


def criar_servicos(conectar):
    # Importação tardia: flag desligada não carrega driver nem serviços completos.
    from modulos.fiscalizacao_contratos.services.contratos_service import ContratoService
    from modulos.fiscalizacao_contratos.services.aditivos_service import AditivoService
    from modulos.fiscalizacao_contratos.services.fiscalizacoes_service import FiscalizacaoService
    from modulos.fiscalizacao_contratos.services.ocorrencias_service import OcorrenciaService

    def leitura():
        return ConexaoLeitura(conectar())

    return dict(contratos=ServicoLeitura(ContratoService(leitura)),
                aditivos=ServicoLeitura(AditivoService(leitura)),
                fiscalizacoes=ServicoLeitura(FiscalizacaoService(leitura)),
                ocorrencias=ServicoLeitura(OcorrenciaService(leitura)))


class ItemExecucaoNaoEncontrado(Exception):
    pass


def consultar_execucao(conectar, fonte, metodo, *args, **kwargs):
    """Carrega cada fonte separadamente; nenhuma dependência de upload ou escrita."""
    from importlib import import_module
    fontes = {
        'medicoes': ('medicoes_service', 'MedicaoService', 'MedicaoNaoEncontradaError'),
        'atestes': ('atestes_service', 'AtesteService', 'AtesteNaoEncontradoError'),
        'documentos': ('documentos_service', 'DocumentoService', 'DocumentoNaoEncontradoError'),
    }
    modulo, classe, nao_encontrado = fontes[fonte]
    if metodo not in {'listar', 'obter'}:
        raise ValueError('Método fora do recorte de consulta.')
    module = import_module('modulos.fiscalizacao_contratos.services.' + modulo)
    service = getattr(module, classe)(lambda: ConexaoLeitura(conectar()))
    try:
        return getattr(service, metodo)(*args, **kwargs)
    except getattr(module, nao_encontrado) as exc:
        raise ItemExecucaoNaoEncontrado() from exc
