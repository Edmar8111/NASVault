import os
from collections.abc import Callable, Sequence
from functools import lru_cache, wraps
from typing import Any, ParamSpec

import pymysql
from pymysql.cursors import DictCursor

P = ParamSpec("P")


class Database:
    def __init__(self) -> None:
        """Abre uma conexão MySQL usando as variáveis de ambiente DB_*."""
        self.connection = pymysql.connect(
            host=os.environ.get("DB_HOST", "0.0.0.0"),
            port=int(os.environ.get("DB_PORT", "3306")),
            user=os.environ.get("DB_USER", "app_user"),
            password=os.environ.get("DB_PASSWORD", "app_pass"),
            database=os.environ.get("DB_NAME", "database"),
            charset="utf8mb4",
            autocommit=False,
            cursorclass=DictCursor,
            # connect_timeout=10,
            # read_timeout=30,
            # write_timeout=30,
        )

    @lru_cache(maxsize=1)
    def execute(self, query: str, params: Sequence[Any] = ()) -> int:
        """Executa uma instrução SQL e confirma a transação.

        Args:
            query: Instrução SQL a executar.
            params: Valores associados aos placeholders da instrução.

        Returns:
            Quantidade de linhas afetadas pela instrução.
        """
        try:
            with self.connection.cursor() as cursor:
                affected = cursor.execute(query, params)
            self.connection.commit()
            return affected
        except Exception:
            self.connection.rollback()
            raise

    @lru_cache(maxsize=1)
    def fetch_one(self, query: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
        """Busca a primeira linha retornada por uma consulta.

        Args:
            query: Consulta SQL a executar.
            params: Valores associados aos placeholders da consulta.

        Returns:
            Primeira linha como dicionário ou None quando não houver resultado.
        """
        with self.connection.cursor() as cursor:
            cursor.execute(query, params)
            return cursor.fetchone()

    @lru_cache(maxsize=1)
    def fetch_all(self, query: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        """Busca todas as linhas retornadas por uma consulta.

        Args:
            query: Consulta SQL a executar.
            params: Valores associados aos placeholders da consulta.

        Returns:
            Lista de linhas, cada uma representada por um dicionário.
        """
        with self.connection.cursor() as cursor:
            cursor.execute(query, params)
            return list(cursor.fetchall())

    def close(self) -> None:
        """Fecha a conexão com o banco de dados."""
        self.connection.close()


def query_one(query: str, params: Sequence[Any] = ()) -> dict[str, Any] | None:
    """Executa uma consulta e fecha a conexão após buscar uma linha.

    Args:
        query: Consulta SQL a executar.
        params: Valores associados aos placeholders da consulta.

    Returns:
        Primeira linha como dicionário ou None quando não houver resultado.
    """
    database = Database()
    try:
        return database.fetch_one(query, params)
    finally:
        database.close()
        


def _query_all(query: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
    """Executa uma consulta e fecha a conexão após buscar todas as linhas.

    Args:
        query: Consulta SQL a executar.
        params: Valores associados aos placeholders da consulta.

    Returns:
        Lista de linhas, cada uma representada por um dicionário.
    """
    database = Database()
    try:
        return database.fetch_all(query, params)
    finally:
        database.close()

def query_all(function: Callable[P, str]) -> Callable[P, list[dict[str, Any]]]:
    """Decora uma função que produz SQL para retornar suas linhas.

    Args:
        function: Função que recebe argumentos e retorna a consulta SQL.

    Returns:
        Função decorada que executa a consulta produzida e retorna as linhas.
    """
    @wraps(function)
    def wrapper(*args: P.args, **kwargs: P.kwargs) -> list[dict[str, Any]]:
        """Gera e executa SQL com os argumentos recebidos.

        Args:
            *args: Argumentos posicionais da função de consulta.
            **kwargs: Argumentos nomeados da função de consulta.

        Returns:
            Linhas retornadas pela consulta gerada.
        """
        print(f"Executando query_all com função: {function.__name__} e argumentos: {args}, {kwargs}")
        query = function(*args, **kwargs)
        print(f"Query SQL: {query}")
        data = _query_all(query)
        print(f"Resultado: {data}")
        return data

    return wrapper


def execute(query: str, params: Sequence[Any] = ()) -> int:
    """Executa uma instrução SQL usando uma conexão de curta duração.

    Args:
        query: Instrução SQL a executar.
        params: Valores associados aos placeholders da instrução.

    Returns:
        Quantidade de linhas afetadas pela instrução.
    """
    database = Database()
    try:
        return database.execute(query, params)
    finally:
        database.close()