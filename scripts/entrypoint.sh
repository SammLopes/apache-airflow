#!/bin/bash
set -e

SQLCMD="/opt/mssql-tools18/bin/sqlcmd"
DB_NAME="AdventureWorks2025"

/opt/mssql/bin/sqlservr &
SQL_PID=$!

echo "⏳ Aguardando o SQL Server iniciar..."

for i in {1..60}; do
    if $SQLCMD -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -C -Q "SELECT 1" &> /dev/null; then
        echo "✅ SQL Server pronto!"
        break
    fi
    echo "Tentativa $i/60..."
    sleep 2
done

DB_EXISTS=$($SQLCMD -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -C -h -1 -Q \
    "SET NOCOUNT ON; SELECT COUNT(*) FROM sys.databases WHERE name='$DB_NAME'" \
    | tr -d ' \n\r')

if [ "$DB_EXISTS" = "0" ]; then
    echo "📦 Restaurando $DB_NAME..."
    
    if $SQLCMD -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -C -b -i /usr/src/scripts/restore.sql; then
        echo "✅ Restore concluído com sucesso!"
    else
        echo "❌ ERRO no restore! Veja a saída acima."
    fi
else
    echo "ℹ️ Banco $DB_NAME já existe. Pulando restore."
fi

wait $SQL_PID
