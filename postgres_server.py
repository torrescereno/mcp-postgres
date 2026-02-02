from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

import psycopg2
import psycopg2.extensions
from mcp.server.fastmcp import Context, FastMCP
from psycopg2.extras import DictCursor as dict_row


@dataclass
class Database:
    conn: Optional[psycopg2.extensions.connection] = field(default=None)

    @classmethod
    def connect_with_params(
        cls,
        host: str,
        database: str,
        user: str,
        password: str,
        port: str = "5432",
    ) -> "Database":
        """Conecta a la base de datos usando parámetros explícitos."""
        conn = psycopg2.connect(
            host=host, database=database, user=user, password=password, port=port
        )
        return cls(conn)

    def is_connected(self) -> bool:
        """Verifica si hay una conexión activa."""
        return self.conn is not None and not self.conn.closed

    async def disconnect(self) -> None:
        if self.conn and not self.conn.closed:
            self.conn.close()

    def execute_query(self, query_str: str) -> Dict[str, Any]:
        if not self.is_connected():
            return {
                "error": "No hay conexión a la base de datos. Usa connect_database primero."
            }

        with self.conn.cursor(cursor_factory=dict_row) as cur:
            cur.execute(query_str)

            if cur.description is None:
                return {"error": "La consulta no devolvió resultados (no es SELECT)"}

            columns = [desc.name for desc in cur.description]
            rows = cur.fetchall()
            rows_dict = [dict(row) for row in rows]

            return {
                "columns": columns,
                "rows": rows_dict[:50],
            }

    def execute_non_query(self, query_str: str) -> Dict[str, Any]:
        if not self.is_connected():
            return {
                "error": "No hay conexión a la base de datos. Usa connect_database primero."
            }

        try:
            with self.conn.cursor() as cur:
                cur.execute(query_str)

                self.conn.commit()

                return {"success": True, "message": "Consulta ejecutada correctamente"}

        except Exception as e:
            self.conn.rollback()
            return {"success": False, "error": str(e)}

    def list_tables(self) -> List[str] | Dict[str, Any]:
        if not self.is_connected():
            return {
                "error": "No hay conexión a la base de datos. Usa connect_database primero."
            }

        query = """
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = 'public'
        ORDER BY table_name
        """

        result = self.execute_query(query_str=str(query))

        if "error" in result:
            return result

        return [row["table_name"] for row in result["rows"]]

    def get_table_info(self, table_name: str) -> List[Dict[str, Any]]:
        query = f"""
        SELECT column_name, data_type, is_nullable, column_default
        FROM information_schema.columns


        WHERE table_name = '{table_name}'
        """

        return self.execute_query(query)

    def create_table(self, table_name: str, columns: str) -> Dict[str, Any]:
        query = f"CREATE TABLE {table_name} ({columns})"

        return self.execute_non_query(query)

    def insert_record(
        self, table_name: str, columns: str, values: str
    ) -> Dict[str, Any]:
        query = f"INSERT INTO {table_name} ({columns}) VALUES ({values})"

        return self.execute_non_query(query)

    def delete_record(self, table_name: str, condition: str) -> Dict[str, Any]:
        query = f"DELETE FROM {table_name} WHERE {condition}"

        return self.execute_non_query(query)

    def drop_table(self, table_name: str) -> Dict[str, Any]:
        query = f"DROP TABLE IF EXISTS {table_name}"

        return self.execute_non_query(query)


@dataclass
class AppContext:
    db: Database


@asynccontextmanager
async def app_lifespan(_: FastMCP) -> AsyncIterator[AppContext]:
    """Inicia el servidor sin conexión. El usuario debe llamar a connect_database."""
    db = Database()

    try:
        yield AppContext(db=db)
    finally:
        await db.disconnect()


mcp = FastMCP("server db", lifespan=app_lifespan)


@mcp.tool(
    name="connect_database",
    description="Conectar a una base de datos PostgreSQL. Debes llamar esta herramienta antes de ejecutar cualquier otra consulta.",
)
async def connect_database(
    host: str,
    database: str,
    user: str,
    password: str,
    ctx: Context,
    port: str = "5432",
) -> Dict[str, Any]:
    """
    Establece una conexión a una base de datos PostgreSQL.

    Esta herramienta debe ser llamada antes de usar cualquier otra herramienta
    de base de datos. Permite conectarse a diferentes bases de datos sin
    necesidad de reiniciar el servidor MCP.

    Args:
        host (str): Dirección del servidor PostgreSQL (ej: 'localhost', '192.168.1.100')
        database (str): Nombre de la base de datos a la que conectarse
        user (str): Nombre de usuario para la autenticación
        password (str): Contraseña del usuario
        port (str): Puerto del servidor PostgreSQL (default: '5432')

    Returns:
        Dict[str, Any]: Diccionario con el resultado de la conexión:
                       - 'success': True si la conexión fue exitosa
                       - 'message': Mensaje descriptivo
                       - 'error': Descripción del error (si falló)
    """
    try:
        context_app: AppContext = ctx.request_context.lifespan_context

        if context_app.db.is_connected():
            await context_app.db.disconnect()

        context_app.db = Database.connect_with_params(
            host=host,
            database=database,
            user=user,
            password=password,
            port=port,
        )

        return {
            "success": True,
            "message": f"Conectado exitosamente a '{database}' en {host}:{port}",
        }

    except Exception as e:
        return {
            "success": False,
            "error": f"Error conectando a la base de datos: {str(e)}",
        }


@mcp.tool(name="list_tables", description="Listar todas las tablas en la base de datos")
async def list_tables(ctx: Context) -> List[str]:
    """
    Obtiene una lista de todas las tablas disponibles en la base de datos PostgreSQL.

    Esta función consulta el esquema 'public' de la base de datos para obtener
    los nombres de todas las tablas existentes, ordenadas alfabéticamente.

    Returns:
        List[str]: Lista con los nombres de las tablas en la base de datos.
                  Si no hay tablas, retorna una lista con un mensaje indicativo.
                  En caso de error, retorna una lista con el mensaje de error.

    """
    try:
        context_app: AppContext = ctx.request_context.lifespan_context

        tables = context_app.db.list_tables()

        if not tables:
            return ["No hay tablas en la base de datos."]

        return tables

    except Exception as e:
        print(f"❌ Error al listar tablas: {e}")
        return [f"Error: {str(e)}"]


@mcp.tool(name="execute_query", description="Ejecuta una consulta SELECT a PostgreSQL")
async def execute_query(query: str, ctx: Context) -> dict:
    """
    Ejecuta una consulta SELECT en la base de datos PostgreSQL.


    Esta función permite ejecutar consultas de lectura (SELECT) de forma segura,
    limitando los resultados a 50 filas para evitar sobrecarga de memoria.


    Args:
        query (str): Consulta SQL SELECT a ejecutar. Debe comenzar con 'SELECT'
                    (no distingue mayúsculas/minúsculas).

    Returns:
        dict: Diccionario con la estructura:
              - 'columns': Lista con los nombres de las columnas
              - 'rows': Lista de diccionarios, cada uno representa una fila
              - 'error': Mensaje de error si ocurre algún problema


    Raises:
        Retorna un diccionario con 'error' si:
        - La consulta no es un SELECT
        - Ocurre un error durante la ejecución

    """
    try:
        context_app: AppContext = ctx.request_context.lifespan_context

        if not query.strip().lower().startswith("select"):
            return {"error": "Solo se permiten consultas SELECT por seguridad."}

        return context_app.db.execute_query(query)

    except Exception as e:
        return {"error": str(e)}


@mcp.tool(
    name="get_table_info",
    description="Obtener información de la estructura de una tabla",
)
async def get_table_info(table_name: str, ctx: Context) -> List[Dict[str, Any]]:
    """
    Obtiene información detallada sobre la estructura de una tabla específica.

    Esta función consulta el esquema de información de PostgreSQL para obtener
    detalles sobre las columnas de una tabla, incluyendo tipos de datos,
    restricciones de nulidad y valores por defecto.

    Args:
        table_name (str): Nombre de la tabla de la cual obtener información.

    Returns:
        List[Dict[str, Any]]: Lista de diccionarios, cada uno representa una columna con:
                             - 'column_name': Nombre de la columna
                             - 'data_type': Tipo de dato PostgreSQL
                             - 'is_nullable': Si permite valores nulos ('YES'/'NO')
                             - 'column_default': Valor por defecto de la columna
                             En caso de error, retorna una lista con un diccionario de error.
    """
    try:
        context_app: AppContext = ctx.request_context.lifespan_context

        return context_app.db.get_table_info(table_name)

    except Exception as e:
        return [{"error": f"Error obteniendo información de tabla: {str(e)}"}]


@mcp.tool(
    name="create_table",
    description="Crear una nueva tabla en la base de datos",
)
async def create_table(table_name: str, columns: str, ctx: Context) -> Dict[str, Any]:
    """
    Crea una nueva tabla en la base de datos PostgreSQL.

    Esta función ejecuta una sentencia CREATE TABLE con las especificaciones
    de columnas proporcionadas. La operación se realiza dentro de una transacción
    que se revierte automáticamente en caso de error.

    Args:
        table_name (str): Nombre de la nueva tabla a crear.
        columns (str): Definición de las columnas en formato SQL estándar.

                      Ejemplo: "id SERIAL PRIMARY KEY, nombre VARCHAR(100) NOT NULL, edad INTEGER"


    Returns:

        Dict[str, Any]: Diccionario con el resultado de la operación:
                       - 'success': True si la operación fue exitosa, False en caso contrario

                       - 'message': Mensaje descriptivo del resultado (si exitoso)
                       - 'error': Descripción del error (si falló)

    Note:
        - La tabla se crea en el esquema 'public' por defecto
        - Si la tabla ya existe, retornará un error
        - Todas las restricciones y tipos de datos deben ser válidos en PostgreSQL
    """
    try:
        context_app: AppContext = ctx.request_context.lifespan_context

        result = context_app.db.create_table(table_name, columns)

        if result["success"]:
            return {
                "success": True,
                "message": f"Tabla '{table_name}' creada correctamente",
            }
        else:
            return {"success": False, "error": result["error"]}
    except Exception as e:
        return {"success": False, "error": f"Error creando tabla: {str(e)}"}


@mcp.tool(
    name="insert_record",
    description="Insertar un registro en una tabla",
)
async def insert_record(
    table_name: str, columns: str, values: str, ctx: Context
) -> Dict[str, Any]:
    """
    Inserta un nuevo registro en una tabla existente de la base de datos.

    Esta función ejecuta una sentencia INSERT INTO con los valores especificados.
    La operación se realiza dentro de una transacción que se revierte automáticamente
    en caso de error, manteniendo la integridad de los datos.

    Args:
        table_name (str): Nombre de la tabla donde insertar el registro.
        columns (str): Nombres de las columnas separadas por comas.
                      Ejemplo: "nombre, edad, email"
        values (str): Valores a insertar en el mismo orden que las columnas.
                     Los strings deben estar entre comillas simples.
                     Ejemplo: "'Nombre', 30, 'nombre@email.com'"

    Returns:
        Dict[str, Any]: Diccionario con el resultado de la operación:
                       - 'success': True si la inserción fue exitosa, False en caso contrario
                       - 'message': Mensaje descriptivo del resultado (si exitoso)
                       - 'error': Descripción del error (si falló)

    Note:
        - La tabla debe existir previamente
        - Los tipos de datos deben coincidir con la definición de la tabla
        - Las restricciones de la tabla (NOT NULL, UNIQUE, etc.) se aplicarán
        - Los valores de texto deben estar entre comillas simples
        - Para valores nulos, usar la palabra NULL sin comillas
    """
    try:
        context_app: AppContext = ctx.request_context.lifespan_context
        result = context_app.db.insert_record(table_name, columns, values)

        if result["success"]:
            return {
                "success": True,
                "message": f"Registro insertado correctamente en '{table_name}'",
            }
        else:
            return {"success": False, "error": result["error"]}

    except Exception as e:
        return {"success": False, "error": f"Error insertando registro: {str(e)}"}


@mcp.tool(
    name="delete_record",
    description="Eliminar un registro de una tabla",
)
async def delete_record(table_name: str, condition: str, ctx: Context):
    """Elimina un registro de una tabla existente en la base de datos.

    Esta función ejecuta una sentencia DELETE con la condición especificada.
    La operación se realiza dentro de una transacción que se revierte automáticamente
    en caso de error, manteniendo la integridad de los datos.

    Args:
        table_name (str): Nombre de la tabla de donde eliminar el registro.
        condition (str): Condición para identificar el registro a eliminar.
                        Ejemplo: "id = 1" o "email = 'test@email.com'"

    Returns:
        Dict[str, Any]: Diccionario con el resultado de la operación:
                       - 'success': True si la eliminación fue exitosa, False en caso contrario
                       - 'message': Mensaje descriptivo del resultado (si exitoso)
                       - 'error': Descripción del error (si falló)

    Note:
        - La tabla debe existir previamente
        - La condición debe ser válida para identificar un registro único
        - Si no se encuentra ningún registro que coincida, no se realizará ninguna acción
    """
    try:
        context_app: AppContext = ctx.request_context.lifespan_context
        result = context_app.db.delete_record(table_name, condition)

        if result["success"]:
            return {
                "success": True,
                "message": f"Registro eliminado correctamente de '{table_name}'",
            }
        else:
            return {"success": False, "error": result["error"]}
    except Exception as e:
        return {"success": False, "error": f"Error eliminando registro: {str(e)}"}


@mcp.tool(
    name="drop_table",
    description="Eliminar una tabla de la base de datos",
)
async def drop_table(table_name: str, ctx: Context) -> Dict[str, Any]:
    """
    Elimina una tabla de la base de datos PostgreSQL.

    Esta función ejecuta una sentencia DROP TABLE para eliminar la tabla especificada.
    La operación se realiza dentro de una transacción que se revierte automáticamente
    en caso de error, manteniendo la integridad de los datos.

    Args:
        table_name (str): Nombre de la tabla a eliminar.

    Returns:
        Dict[str, Any]: Diccionario con el resultado de la operación:
                       - 'success': True si la eliminación fue exitosa, False en caso contrario
                       - 'message': Mensaje descriptivo del resultado (si exitoso)
                       - 'error': Descripción del error (si falló)

    Note:
        - La tabla debe existir previamente
        - Esta operación eliminará permanentemente todos los datos de la tabla
    """
    try:
        context_app: AppContext = ctx.request_context.lifespan_context
        return context_app.db.drop_table(table_name)

    except Exception as e:
        return {"success": False, "error": f"Error eliminando tabla: {str(e)}"}


if __name__ == "__main__":
    mcp.run(transport="stdio")
