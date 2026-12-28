# Matriz de implantação — F05.3

Preparação em 28/12/2026; **nenhum valor real ou Dashboard foi consultado**. Reutilizar o serviço `sistema-recic3`, banco e conta Cloudinary existentes. Não criar infraestrutura paralela por efeito desta missão.

| Configuração | Tratamento antes da implantação autorizada |
|---|---|
| Repositório/branch/commit | Serviço atual usa master `a08248c...`, conforme evidência anterior. O checkpoint integrado é apenas local; conferir a referência exata aprovada antes de publicar. Não alterar conexão/auto-deploy nesta missão. |
| Runtime Python | Conferir o Python atual no Render e sua compatibilidade com os pins existentes. Testes locais em Python 3.12/PostgreSQL 17. Não adotar silenciosamente o runtime de outra branch. |
| Build | `pip install -r requirements.txt`, preservado. Nenhum SQL, migration ou seed no build ou pre-deploy. |
| Start | Recomendado explicitamente `gunicorn --bind 0.0.0.0:$PORT app:app`. Conferir o comando efetivo do serviço; ele pode prevalecer sobre Procfile. |
| Health check | `/health`, liveness sem banco. HTTP 200 não comprova schema, storage, autenticação ou disponibilidade de fontes. |
| `SECRET_KEY` | Reutilizar a chave forte atual, sem registrá-la; não rotacionar inadvertidamente, pois afeta sessões existentes. |
| `DATABASE_URL` | Reutilizar a conexão atual, via secrets do serviço. Não incluída em JSON, Git ou comandos de diagnóstico desta missão. Compatibilidade de schema exige etapa própria autorizada. |
| `APP_ENV` | Usar `production` na gestão contratual real, `homologation` em ambiente apropriado. O storage contratual exige prefixo nesses ambientes. |
| Cloudinary legado | Preservar `CLOUDINARY_URL` ou os nomes individuais atuais. Não registrar URL, chave, segredo ou prefixos de credenciais. |
| Cloudinary contratual | Exige `CLOUDINARY_CLOUD_NAME`, `CLOUDINARY_API_KEY`, `CLOUDINARY_API_SECRET` e `CLOUDINARY_FOLDER_PREFIX`; não presume que `CLOUDINARY_URL` baste. Usar a mesma conta e pasta própria, sem sobrescrever acervo existente. |
| Objetos contratuais | Uploads `raw/authenticated`, chaves únicas; URLs assinadas temporárias de 300 segundos no código. O ensaio usa storage sintético, sem upload/download externo. Validar ACL e leitura/gravação real somente em etapa autorizada, com arquivo descartável. |
| `APP_BASE_URL`, SMTP e demais integrações | Preservar configuração efetiva vigente. F05.3 não depende de alteração dessas integrações. |
| Inicialização legada | Nenhum SQL na importação/primeira requisição; Ouvidoria não semeia por GET; `/setup_banco` retorna 410. Helpers preservados para manutenção explícita fora do ciclo HTTP. Não ativar rotinas legadas no deploy. |

## Ativação gradual independente

Todas as seis flags novas continuam `false` por padrão. A flag preexistente `ESG_MAZ_NATIVE_ENABLED` continua opt-in; preservar o valor atual inicialmente.

| Grupo | Flags/requisitos | Precisa de `fc_*`? |
|---|---|---|
| Coleta, Ouvidoria, Auditoria, Entrega e Documentos legados | Sessão, permissões e schema legado já existente | Não |
| MAZ nativo consultivo | `ESG_MAZ_NATIVE_ENABLED=true`, ADMIN com identidade MAZ ativa e sem inativação | Não |
| Portal ADMIN F01 | `ADMIN_PORTAL_ENABLED=true`; fontes legadas. Falhas de fonte são apresentadas como indisponibilidade | Não |
| Painel MAZ F04 | Portal + `ADMIN_MAZ_ENABLED=true` + MAZ nativo/identidade. Não calcula indicadores ou consulta tabelas contratuais para construir o catálogo | Não |
| Consulta de contratos F02 | Portal + `ADMIN_CONTRATOS_ENABLED=true`; dependências do plano contratual aprovadas | Sim |
| Execução F03 | Anteriores + `ADMIN_EXECUCAO_ENABLED=true`; schema de medições/documentos/atestes | Sim |
| Gestão completa | `FISCALIZACAO_CONTRATOS_ENABLED=true`; independente das consultas/portal, exige ADMIN reconferido | Sim |
| Escrita contratual | Gestão + `FISCALIZACAO_CONTRATOS_WRITE_ENABLED=true`, CSRF e schema/storage aprovados | Sim |

Ativação do blueprint completo e do MAZ nativo é avaliada na inicialização: uma mudança de variável requer reinicialização controlada. Desligar as flags já registradas também é conferido por requisição. Ausência de `fc_*` impede liberar os grupos contratuais, mas não impede os grupos independentes, desde que o legado já esteja compatível.

Referências oficiais consultadas para preparar, sem operar serviços: [Flask no Render](https://render.com/docs/deploy-flask), [Python](https://render.com/docs/python-version), [bind/PORT](https://render.com/docs/troubleshooting-deploys), [rollback](https://render.com/docs/rollbacks), [acesso autenticado Cloudinary](https://cloudinary.com/documentation/control_access_to_media). Requisitos de módulos/flags são os do código local, não leitura do estado real dessas plataformas.
