# DATA ENGINEERING - CAPSTONE REALTIME
# Imagen Flink del laboratorio local: imagen oficial + driver JDBC de PostgreSQL.
#
# Por que: el catalogo Iceberg JDBC usa java.sql.DriverManager. Si el driver viaja
# dentro del JAR del job, en un cluster de sesion queda registrado con el classloader
# del primer job y los jobs siguientes pueden fallar con "No suitable driver found".
# Flink recomienda ubicar los drivers JDBC en /opt/flink/lib (classloader padre):
# https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/ops/debugging/debugging_classloading/
#
# Contexto de construccion: este directorio contiene solo el Dockerfile.
# No se modifican el usuario, el entrypoint ni el resto de la imagen base
# (el entrypoint oficial cambia al usuario flink al arrancar).

# Misma imagen base del proyecto, fijada por digest.
FROM flink:1.20.5-scala_2.12-java11@sha256:1cfcfb1a2c13efb81321358f97eea97e962a8654e3a9376d7e21dfab4d3a7695

# Version exacta declarada en flink-app/pom.xml (postgresql.version).
# SHA256 comprobado contra el artefacto de Maven Central (coincide su SHA1 publicado)
# y contra la copia del repositorio Maven local. --chmod deja el archivo legible
# para el usuario flink (ADD desde una URL usaria permisos 600).
ADD --checksum=sha256:2a32a9dcbc42d67a50ad3a0de5efd102c8d2be46720045f2cbd6689f160ab7c7 \
    --chmod=0644 \
    https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.8/postgresql-42.7.8.jar \
    /opt/flink/lib/postgresql-42.7.8.jar
