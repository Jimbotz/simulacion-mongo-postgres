#!/bin/bash
set -e

KEY_PATH="/etc/mongodb.key"

echo "🔑 Configurando keyfile de MongoDB..."
if [ -f "$KEY_PATH" ]; then
    cp "$KEY_PATH" /data/mongodb.key
else
    openssl rand -base64 756 > /data/mongodb.key
fi
chown 999:999 /data/mongodb.key
chmod 400 /data/mongodb.key
echo "✅ Keyfile listo en /data/mongodb.key"

# Arrancar MongoDB en background para poder inicializar el RS
echo "🚀 Arrancando MongoDB temporalmente para inicializar Replica Set..."
docker-entrypoint.sh mongod \
    --replSet rs0 \
    --bind_ip_all \
    --port 27017 \
    --keyFile /data/mongodb.key \
    --auth &

MONGO_PID=$!

# Esperar a que MongoDB acepte conexiones
echo "⏳ Esperando a que MongoDB esté listo..."
until mongosh --quiet --eval "db.runCommand('ping').ok" > /dev/null 2>&1; do
    sleep 2
done
echo "✅ MongoDB responde."

# Inicializar el Replica Set si no está inicializado
echo "🔄 Verificando estado del Replica Set..."
RS_STATUS=$(mongosh -u admin -p testing --authenticationDatabase admin --quiet \
    --eval "try { rs.status().ok } catch(e) { 0 }" 2>/dev/null || echo "0")

if [ "$RS_STATUS" != "1" ]; then
    echo "⚙️  Inicializando Replica Set rs0..."
    mongosh -u admin -p testing --authenticationDatabase admin --eval "
        rs.initiate({
            _id: 'rs0',
            members: [{ _id: 0, host: 'mongodb_container:27017' }]
        })
    "
    echo "✅ Replica Set inicializado."
else
    echo "✅ Replica Set ya estaba inicializado."
fi

# Detener el MongoDB temporal y dejar que el CMD principal lo arranque limpiamente
echo "🔄 Reiniciando MongoDB en modo definitivo..."
kill $MONGO_PID
wait $MONGO_PID 2>/dev/null || true
sleep 2

# Arrancar MongoDB definitivamente (reemplaza este proceso)
exec docker-entrypoint.sh "$@"