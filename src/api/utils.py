
import jwt
import datetime
import secrets
from collections.abc import Callable
from functools import wraps
from typing import Any, ParamSpec, TypeVar
from fastapi import HTTPException, status

P = ParamSpec("P")
R = TypeVar("R")
TokenPayload = dict[str, Any]

# ============================================================
# CHAVE SECRETA
# ============================================================

# IMPORTANTE:
# Esta chave precisa permanecer a mesma enquanto os tokens
# estiverem sendo utilizados.
#
# Em produção, utilize uma variável de ambiente.
SECRET_KEY = secrets.token_hex(32)
ALGORITHM = "HS256"

# ============================================================
# WRAPPER COMPLETO
# ============================================================

def gerenciar_token(func: Callable[..., Any]) -> Callable[..., Any]:
    """Decora uma função para validar ou criar um token de acesso.

    Args:
        func: Função que será chamada com usuário, token e payload validados.

    Returns:
        Função que reutiliza tokens válidos ou cria um token novo antes de
        chamar a função original.
    """

    @wraps(func)
    def wrapper(
        user_id: int | str,
        username: str,
        token: str | None = None,
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        """Valida o token fornecido ou cria um novo antes da chamada.

        Args:
            user_id: Identificador do usuário incluído no token.
            username: Nome do usuário incluído no token.
            token: Token existente a validar, se fornecido.
            *args: Argumentos posicionais adicionais da função decorada.
            **kwargs: Argumentos nomeados adicionais da função decorada.

        Returns:
            Resultado produzido pela função decorada.
        """

        # ----------------------------------------------------
        # 1. VERIFICA SE EXISTE TOKEN
        # ----------------------------------------------------

        if token:

            try:

                # ------------------------------------------------
                # 2. DECODIFICA E VALIDA O TOKEN
                #
                # jwt.decode verifica automaticamente:
                #
                # - assinatura
                # - estrutura
                # - expiração através do campo "exp"
                # ------------------------------------------------

                payload = jwt.decode(
                    token,
                    SECRET_KEY,
                    algorithms=[ALGORITHM]
                )

                # Se chegou aqui, o token existe e é válido.
                print("Token válido encontrado.")

                # Executa a função original reutilizando
                # o token existente.
                return func(
                    user_id=user_id,
                    username=username,
                    token=token,
                    payload=payload,
                    *args,
                    **kwargs
                )


            # ----------------------------------------------------
            # 3. TOKEN EXPIRADO
            # ----------------------------------------------------

            except jwt.ExpiredSignatureError:

                print("Token expirado. Gerando um novo token.")


            # ----------------------------------------------------
            # 4. TOKEN INVÁLIDO
            # ----------------------------------------------------

            except jwt.InvalidTokenError:

                print("Token inválido. Gerando um novo token.")


        else:

            # Não existe token.
            print("Nenhum token encontrado. Gerando novo token.")


        # ----------------------------------------------------
        # 5. CRIA UM NOVO TOKEN
        # ----------------------------------------------------

        exp = (
            datetime.datetime.now(datetime.timezone.utc)
            + datetime.timedelta(minutes=15)
        )

        # Dados que serão armazenados no JWT.
        payload = {
            "user_id": user_id,
            "username": username,
            "exp": exp
        }

        # Cria um novo token.
        novo_token = jwt.encode(
            payload,
            SECRET_KEY,
            algorithm=ALGORITHM
        )

        print("Novo token criado.")

        # ----------------------------------------------------
        # 6. EXECUTA A FUNÇÃO ORIGINAL
        # ----------------------------------------------------

        return func(
            user_id=user_id,
            username=username,
            token=novo_token,
            payload=payload,
            *args,
            **kwargs
        )

    return wrapper


# ============================================================
# FUNÇÃO PRINCIPAL
# ============================================================

@gerenciar_token
def gerar_ou_validar_token(
    user_id: int | str,
    username: str,
    token: str | None = None,
    payload: TokenPayload | None = None,
) -> dict[str, Any]:
    """Retorna os dados do usuário junto ao token e seu payload.

    Args:
        user_id: Identificador do usuário a associar ao token.
        username: Nome do usuário a associar ao token.
        token: Token validado ou recém-criado pelo decorador.
        payload: Claims decodificadas ou recém-criadas do token.

    Returns:
        Dicionário com user_id, username, token e payload.
    """

    return {
        "user_id": user_id,
        "username": username,
        "token": token,
        "payload": payload
    }

def validar_token(token: str) -> TokenPayload:
    """Decodifica e valida um token JWT de acesso.

    Args:
        token: Token JWT recebido do cliente.

    Returns:
        Claims do token quando a assinatura e a validade são aceitas.

    Raises:
        HTTPException: Resposta 401 quando o token expirou ou é inválido.
    """
    try:
        payload = jwt.decode(
            token,
            SECRET_KEY,
            algorithms=[ALGORITHM]
        )
        return payload
    except jwt.ExpiredSignatureError:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Token expirado.")
    except jwt.InvalidTokenError:
        raise HTTPException(status_code=status.HTTP_401_UNAUTHORIZED, detail="Token inválido.")



from functools import wraps
from time import perf_counter


def medir_tempo(func: Callable[P, R]) -> Callable[P, R]:
    """Decora uma função para registrar sua duração de execução.

    Args:
        func: Função cuja duração será medida.

    Returns:
        Função decorada que retorna o resultado original após registrar o tempo.
    """

    @wraps(func)
    def wrapper(*args: P.args, **kwargs: P.kwargs) -> R:
        """Executa a função e imprime o tempo decorrido.

        Args:
            *args: Argumentos posicionais encaminhados à função.
            **kwargs: Argumentos nomeados encaminhados à função.

        Returns:
            Resultado produzido pela função decorada.
        """
        inicio = perf_counter()
        resultado = func(*args, **kwargs)
        fim = perf_counter()
        print(f"Tempo de execução de {func.__name__}: {fim - inicio:.4f} segundos")
        return resultado
    return wrapper

# ============================================================
# EXECUÇÃO
# ============================================================

# resultado = gerar_ou_validar_token(
#     user_id=1,
#     username="edmar"
# )

# print("\nRESULTADO:")
# print(resultado)


# # Guarda o token retornado.
# token_existente = resultado["token"]


# ============================================================
# SEGUNDA EXECUÇÃO
#
# Agora enviamos o token já existente.
# O wrapper irá validar e reutilizar o token.
# ============================================================

# resultado = gerar_ou_validar_token(
#     user_id=1,
#     username="edmar",
#     token="eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJ1c2VyX2lkIjoxLCJ1c2VybmFtZSI6ImVkbWFyIiwiZXhwIjoxNzg5MTAxMjQ4fQ.5k30o8IafWk-J8OGp27XIGl1BDeFWeR0cSjhvw5ugdo"
# )

# print("\nRESULTADO COM TOKEN EXISTENTE:")
# print(resultado)
