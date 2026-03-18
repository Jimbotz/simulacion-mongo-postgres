# SS — Stack de Simulación de Carga

## ¿Qué es este proyecto?

SS es un stack completo de simulación de carga para una base de datos MongoDB con arquitectura de Replica Set. Simula el comportamiento real de una empresa que opera sobre millones de registros de usuarios, ejecutando operaciones de lectura, escritura, actualización y borrado lógico con distribución de tráfico realista.

El stack está compuesto por tres servicios orquestados con Docker Compose:

- **MongoDB** — base de datos principal con Replica Set rs0 y autenticación
- **PostgreSQL** — Data Warehouse disponible para integraciones futuras (CDC, ETL)
- **Simulador** — aplicación Rust que genera carga sintética sobre MongoDB

---

## Estructura del proyecto

```
ss/
├── docker-compose.yml              ← Orquestador principal de los 3 servicios
├── .env                            ← Credenciales (nunca subir a git)
├── .gitignore                      ← Excluye .env, mongodb.key y el CSV
├── security/
│   └── mongodb.key                 ← Clave compartida del Replica Set (nunca subir a git)
├── scripts/
│   ├── mongo-entrypoint.sh         ← Configura permisos del keyfile e inicializa rs0
│   └── init-rs.sh                  ← Script de referencia para inicialización manual
└── simulador/
    ├── Dockerfile                  ← Build multi-etapa: compila Rust y genera imagen mínima
    ├── Cargo.toml                  ← Dependencias del proyecto Rust
    ├── Cargo.lock                  ← Versiones fijas de dependencias (reproducibilidad)
    ├── data/
    │   └── usuarios_sinteticos.csv ← Dataset de usuarios (colocar antes del primer arranque)
    └── src/
        └── main.rs                 ← Lógica completa del simulador
```

---

## Arquitectura y funcionamiento

### MongoDB (Replica Set rs0)

MongoDB corre en modo Replica Set de un solo nodo. Esto es necesario porque:

- Habilita las operaciones de oplog (requeridas para CDC hacia PostgreSQL en el futuro)
- Permite transacciones multi-documento
- Refleja una arquitectura de producción real

El arranque de MongoDB sigue este flujo al ejecutar `docker compose up`:

1. `mongo-entrypoint.sh` copia el `mongodb.key` del host y aplica `chown 999 + chmod 400` dentro del contenedor, resolviendo el problema de permisos de Docker Desktop en Mac y Windows
2. MongoDB arranca temporalmente en background para ejecutar `rs.initiate()`
3. Se reinicia como proceso principal ya con el Replica Set activo
4. El healthcheck valida que responde con `ping.ok = 1` antes de permitir que el simulador arranque

MongoDB queda expuesto en el puerto `46100` del host, mapeado al `27017` interno.

### PostgreSQL

PostgreSQL corre como Data Warehouse vacío listo para recibir datos transformados. Está disponible en el puerto `46101` del host. En esta fase del proyecto no recibe datos del simulador, pero la red `cdc_network` compartida permite conectar un pipeline CDC (Change Data Capture) sin cambios de infraestructura.

### Simulador de carga (Rust)

El simulador está escrito en Rust usando Tokio (runtime async) y el driver oficial de MongoDB. Simula el tráfico de una empresa real con esta distribución de operaciones:

| Operación | Peso | Descripción |
|-----------|------|-------------|
| READ      | 70%  | Busca un usuario por `_id` |
| CREATE    | 20%  | Inserta un nuevo usuario con email único |
| UPDATE    | 8%   | Actualiza edad y estatus de un usuario existente |
| DELETE    | 2%   | Borrado lógico: marca `estatus = "eliminado"` y registra `deleted_at` |

El simulador tiene estas protecciones de producción:

- **Fase de calentamiento**: si la BD está vacía al arrancar, inserta 5,000 registros base para que los workers tengan IDs disponibles desde el primer ciclo
- **Sliding window de IDs**: cada worker mantiene hasta 100,000 IDs en memoria; cuando se supera el límite descarta los más viejos para evitar memory leaks
- **Candado anti-condición de carrera**: los UPDATE y DELETE verifican `estatus != "eliminado"` antes de operar, evitando modificar registros ya borrados
- **Conteo de errores separado**: los errores E11000 (duplicate key) se cuentan por separado de otros errores para diagnóstico
- **`$sample` para distribución real**: al cargar IDs existentes usa agregación `$sample` para muestrear aleatoriamente toda la colección, no solo los primeros registros
- **Parada limpia**: un `AtomicBool` compartido señala a todos los workers que deben detenerse al cumplirse los 5 minutos; el contenedor queda vivo para inspección

El simulador imprime métricas cada segundo:

```
[  1s] 🔥   4821 ops/s | Avg   2.14ms | P95   8.32ms | P99  18.67ms | R:3374 W:965 U:387 D:95 Err:0
```

Al finalizar imprime un resumen total de operaciones realizadas.

---

## Requisitos previos

- Docker Desktop (Mac/Windows) o Docker Engine + Compose v2 (Linux)
- Rust instalado localmente solo si vas a desarrollar sin Docker (`rustup.rs`)
- El archivo `simulador/data/usuarios_sinteticos.csv` con columnas: `nombre, apellido_paterno, apellido_materno, curp, rfc, email, telefono, edad`

---

## Primer arranque paso a paso

### 1. Colocar el CSV

```bash
cp /ruta/a/usuarios_sinteticos.csv simulador/data/
```

### 2. Ajustar permisos del keyfile (obligatorio en Linux/Mac)

```bash
chmod 400 security/mongodb.key
```

En Linux puede requerir también:

```bash
sudo chown 999:999 security/mongodb.key
```

### 3. Levantar la infraestructura base primero

Se recomienda levantar MongoDB y PostgreSQL primero y esperar a que estén healthy antes de arrancar el simulador. Esto evita que el simulador falle por timeout en la primera conexión.

```bash
# Levantar solo MongoDB y PostgreSQL
docker compose up -d mongodb postgres

# Esperar a que MongoDB esté healthy (puede tardar 30-45 segundos)
watch docker ps
# Espera hasta ver: mongodb_container   Up X seconds (healthy)
```

### 4. Verificar que el Replica Set está activo

```bash
docker exec -it mongodb_container mongosh \
  -u admin -p testing --authenticationDatabase admin \
  --eval "rs.status().myState"
# Debe retornar: 1  (1 = PRIMARY)
```

### 5. Arrancar el simulador

```bash
docker compose up -d simulador
```

### 6. Ver los logs en tiempo real

```bash
docker logs -f simulador_carga
```

---

## Comandos de operación

### Ver estado de todos los contenedores

```bash
docker ps
```

### Ver logs de cada servicio

```bash
docker logs -f mongodb_container     # logs de MongoDB
docker logs -f postgres_dw           # logs de PostgreSQL
docker logs -f simulador_carga       # métricas del simulador
```

### Detener solo el simulador (sin tocar la BD)

```bash
docker compose stop simulador
```

### Reiniciar el simulador (nueva simulación de 5 minutos)

```bash
docker compose restart simulador
docker logs -f simulador_carga
```

### Detener todo sin borrar datos

```bash
docker compose down
# Los volúmenes mongo_data y pg_data se conservan
```

### Reset total (borra todos los datos)

```bash
docker compose down -v
# Elimina volúmenes: mongo_data y pg_data
# El siguiente `up` arrancará con BD vacía
```

---

## Comandos para explorar MongoDB desde el contenedor

### Entrar a la shell de MongoDB

```bash
docker exec -it mongodb_container mongosh \
  -u admin -p testing --authenticationDatabase admin
```

### Comandos útiles dentro de mongosh

```javascript
// Cambiar a la base de datos del simulador
use SyntheticDB

// Ver colecciones disponibles
show collections

// Contar total de usuarios
db.Users.countDocuments()

// Contar por estatus
db.Users.countDocuments({ estatus: "activo" })
db.Users.countDocuments({ estatus: "actualizado" })
db.Users.countDocuments({ estatus: "eliminado" })

// Ver un usuario de ejemplo
db.Users.findOne()

// Ver los 5 usuarios más recientes
db.Users.find().sort({ _id: -1 }).limit(5).pretty()

// Ver índices de la colección
db.Users.getIndexes()

// Estadísticas de la colección
db.Users.stats()

// Ver estado del Replica Set
rs.status()

// Ver métricas del servidor
db.serverStatus().opcounters
```

### Salir de mongosh

```javascript
exit
```

---

## Desarrollo local sin Docker

Si quieres correr el simulador directamente en tu máquina (útil para desarrollo y debugging):

```bash
cd simulador

# Generar Cargo.lock si no existe
cargo generate-lockfile

# Compilar y ejecutar
cargo run --release
```

La URI por defecto apunta a `localhost:46100`, que es el puerto expuesto por `docker-compose.yml`, por lo que MongoDB puede estar corriendo en Docker mientras el simulador corre local.

---

## Variables de entorno

| Variable | Valor en contenedor | Valor local (fallback) | Descripción |
|----------|--------------------|-----------------------|-------------|
| `MONGO_URI` | `mongodb://admin:testing@mongodb:27017/?authSource=admin&directConnection=true` | `mongodb://admin:testing@localhost:46100/?authSource=admin&directConnection=true` | URI de conexión a MongoDB |
| `MONGO_INITDB_ROOT_USERNAME` | `admin` | — | Usuario root de MongoDB |
| `MONGO_INITDB_ROOT_PASSWORD` | `testing` | — | Contraseña root de MongoDB |
| `POSTGRES_USER` | `admin` | — | Usuario de PostgreSQL |
| `POSTGRES_PASSWORD` | `testing` | — | Contraseña de PostgreSQL |
| `POSTGRES_DB` | `datawarehouse` | — | Base de datos de PostgreSQL |

---

## Solución de problemas frecuentes

**MongoDB queda `unhealthy`**
Verifica permisos del keyfile: `chmod 400 security/mongodb.key`. En Linux también `sudo chown 999:999 security/mongodb.key`.

**El simulador termina inmediatamente con error de conexión**
Asegúrate de que MongoDB esté `healthy` antes de arrancar el simulador. Usa `watch docker ps` y espera la etiqueta `(healthy)`.

**`docker compose build` tarda mucho**
La primera compilación de Rust descarga todas las dependencias (~200 crates). Las siguientes son rápidas gracias al caché de capas de Docker. Asegúrate de tener un `Cargo.lock` generado localmente con `cargo generate-lockfile` antes de hacer el build.

**El simulador reporta muchos errores E11000**
Es normal si el CSV tiene registros con `curp/rfc` duplicados. El simulador los cuenta y reporta pero no falla. Si el número es muy alto, verifica que el CSV tenga datos suficientemente variados.