"""Composição consultiva: nenhuma fábrica de persistência, demo ou SQL."""


def ler_flag_maz(value):
    """Somente opt-in explícito; vazio/falso desliga, erro de configuração falha."""
    normalized = str(value or "").strip().lower()
    if normalized in ("", "0", "false", "off", "no"):
        return False
    if normalized in ("1", "true", "on", "yes"):
        return True
    raise ValueError("ESG_MAZ_NATIVE_ENABLED inválida; use true ou false.")


def configurar_maz_nativo(app):
    enabled = app.config.get("ESG_MAZ_NATIVE_ENABLED", False)
    if type(enabled) is not bool:
        raise RuntimeError("ESG_MAZ_NATIVE_ENABLED deve ser booleano validado.")
    if not enabled:
        return False
    from flask import Blueprint, abort, current_app, request
    from .identidade import admin_consultivo_required
    from .nativo_consultivo import pagina_inicial, catalogo, materialidade

    bp = Blueprint("maz", __name__, template_folder="templates",
                   static_folder="static", static_url_path="assets")

    @bp.before_request
    def verificar_flag():
        if current_app.config.get("ESG_MAZ_NATIVE_ENABLED") is not True:
            abort(404)

    @bp.before_request
    @admin_consultivo_required
    def proteger_superficie():
        if request.endpoint == "maz.static" and request.view_args.get("filename") != "css/maz_native.css":
            abort(404)

    bp.add_url_rule("/", "executive", pagina_inicial, methods=["GET"])
    bp.add_url_rule("/catalogo", "catalog", catalogo, methods=["GET"])
    bp.add_url_rule("/materialidade", "materiality", materialidade, methods=["GET"])
    app.register_blueprint(bp, url_prefix="/esg/maz")
    return True


def adicionar_cartao_maz(app, modulos):
    from .identidade import pode_consultar_maz
    if (app.config.get("ESG_MAZ_NATIVE_ENABLED") is True
            and "maz.executive" in app.view_functions and pode_consultar_maz()):
        modulos.append({
            "nome": "Marechal Aterro Zero — ESG",
            "descricao": "Catálogo metodológico e dupla materialidade do Marechal Aterro Zero.",
            "icone": "fa-leaf", "rota": "maz.executive", "cor": "success",
            "disponivel": True, "badge": "Consulta metodológica",
        })
