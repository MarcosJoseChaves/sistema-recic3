"""Ponte consultiva para a sessão Flask-Login institucional. Sem I/O."""
from functools import wraps
from flask import abort
from flask_login import current_user


def pode_consultar_maz(user=None):
    user = current_user if user is None else user
    return (
        user.is_authenticated is True
        and user.is_active is True
        and type(getattr(user, "id", None)) is int
        and user.id > 0
        and getattr(user, "maz_ativo", None) is True
        and getattr(user, "maz_inativado_em", "__MAZ_AUSENTE__") is None
        and getattr(user, "role", None) == "admin"
        and isinstance(getattr(user, "username", None), str)
        and bool(user.username.strip())
        and not user.username.strip().lower().startswith("uvr")
    )


def admin_consultivo_required(view):
    @wraps(view)
    def protected(*args, **kwargs):
        if not pode_consultar_maz():
            abort(403)
        return view(*args, **kwargs)
    return protected
