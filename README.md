# Taller de Programacion {Mani Manito}

## Integrantes
- Lisandro Bachur
- Ignacio Cabaleiro
- Lucas Nahuel Vilas
- Rodolfo Albornoz

## Como usar con Docker

A continuacion se detallan los pasos para compilar y ejecutar el programa utilizando Docker.

Previo a cada ejecución:

- Se deberan vaciar los siguientes archivos .txt: node/queries.txt, node/log.txt, files/estadoVuelos.txt, files/seguimientoVuelos.txt.
- Se deben eliminar todas las carpetas correspondientes a los nodos dentro de la carpeta node/tablas. NO eliminar la carpeta metadata.
- En el archivo node/config.txt setear la cantidad de nodos que se quieren en la ejecución.

Para el docker compose:

- Una vez seteado la cantidad de nodos que se quieren en el archivo config.txt, ejecutar el script de python app_script.py.

Para los nodos y cliente1:

- Como primera instancias, dentro de la carpeta raiz, realizar el build del proyecto con el siguiente comando
- Posteriormente se procede a levantar el docker con docker-compose up -d.
- Para matar nodos utiliza el comando docker kill node{id}
- Para cortar la ejecución ejecuta docker-compose down
- En el caso de haber agregado nodos que no estan en el docker compose, hacer un docker kill node{id} y posteriormente ejecutar docker remove node{id} para poder hacer una corrida nueva.
- Para agregar nuevos nodos (por ejemplo el nodo 9) a la corrida se deberia ejecutar lo siguiente en el directorio del proyecto: 
 docker run -d `  --name node9 `  --network node_network `  -p 8089:8000 `  -v ${PWD}/node/accounts.txt:/app/node/accounts.txt `  -v ${PWD}/node/config.txt:/app/node/config.txt `  -v ${PWD}/node/tablas/nodo9:/app/node/tablas/nodo9 `  -v ${PWD}/files:/app/files `  -v ${PWD}/node/queries.txt:/app/node/queries.txt `  24c2-mani-manito-node2:latest `  /app/target/release/node -- node_id=9 accounts_file=/app/node/accounts.txt config=/app/node/config.txt

 Si se quiere agregar un decimo nodo (nodo 10): 
 docker run -d `  --name node10 `  --network node_network `  -p 8090:8000 `  -v ${PWD}/node/accounts.txt:/app/node/accounts.txt `  -v ${PWD}/node/config.txt:/app/node/config.txt `  -v ${PWD}/node/tablas/nodo10:/app/node/tablas/nodo10 `  -v ${PWD}/files:/app/files `  -v ${PWD}/node/queries.txt:/app/node/queries.txt `  24c2-mani-manito-node2:latest `  /app/target/release/node -- node_id=10 accounts_file=/app/node/accounts.txt config=/app/node/config.txt

  Si se quiere agregar un decimo nodo (nodo 11): 
 docker run -d `  --name node11 `  --network node_network `  -p 8091:8000 `  -v ${PWD}/node/accounts.txt:/app/node/accounts.txt `  -v ${PWD}/node/config.txt:/app/node/config.txt `  -v ${PWD}/node/tablas/nodo11:/app/node/tablas/nodo11 `  -v ${PWD}/files:/app/files `  -v ${PWD}/node/queries.txt:/app/node/queries.txt `  24c2-mani-manito-node2:latest `  /app/target/release/node -- node_id=11 accounts_file=/app/node/accounts.txt config=/app/node/config.txt


Para la UI:

- Parado en la carpeta ui ejecutar cargo run. 
- Antes de ingresar las credenciales levantar el cliente2.

Para el cliente2:

- Esto debe ser ejecutado una vez compilado la ui pero antes de escribir el usuario y la clave en la misma.
- Parado en la carpeta client ejecutar lo siguiente: cargo run localhost 808{id} admin admin1234, por ejemplo si te queres conectar al nodo 2 haces cargo run localhost 8082 admin admin1234 o cargo run localhost 8090 admin admin1234 si te queres conectar al nodo 10.
- Si se quiere inicializar la aplicacion con datos correr con la linea cargo run localhost 808{id} admin admin1234 initial_data.txt.

## Como usar en terminal (SIN DOCKER)

A continuacion se detallan los pasos para compilar y ejecutar el programa.

### Compilacion

### Como correr
Para el cliente:

- Sin autenticación: Desde la carpeta del cliente (client), correr cargo run direccion_ip puerto
- Con autenticación: Desde la carpeta del cliente (client), correr cargo run direccion_ip puerto usuario contraseña

En ambos casos, el último digito del puerto debe corresponderse con el id del nodo al que se conecta

Para el nodo:

- Sin autenticación: Desde la carpeta del nodo (node), correr cargo run node_id=numero_id
- Con autenticación: Desde la carpeta del nodo (node), correr cargo run node_id=numero_id accounts_file=accounts.txt

El id del nodo debe ser un numero entre 1 y 8.

## Como testear
Para el cliente:

- Desde la carpeta del proyecto (24C2-Mani-Manito) correr 'cargo test -- --test-threads=1'

- Desde la carpeta del cliente (client), correr 'cargo test -- --test-threads=1'

Para el nodo:

- Desde la carpeta del proyecto (24C2-Mani-Manito) correr 'cargo test -- --test-threads=1'

- Desde la carpeta del nodo (node), correr 'cargo test -- --test-threads=1'

Para el lib, desde la carpeta de lib, correr 'cargo test -- --test-threads=1
s'